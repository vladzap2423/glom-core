// Package mediacache stores bounded, authenticated copies of downloaded attachments.
package mediacache

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

const (
	maxObject  = 24 << 20
	maxBytes   = 256 << 20
	maxEntries = 512
	lifetime   = 7 * 24 * time.Hour
)

type Cache struct {
	mu        sync.Mutex
	dir       string
	nameKey   []byte
	streamKey []byte
	aead      cipher.AEAD
}

func New(dir, slot, source string, key []byte) *Cache {
	derive := func(purpose string) []byte {
		m := hmac.New(sha256.New, key)
		m.Write([]byte("pingvela/mobile/media/v1/" + source + "/" + slot + "/" + purpose))
		return m.Sum(nil)
	}
	block, err := aes.NewCipher(derive("encryption"))
	if err != nil {
		return nil
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil
	}
	return &Cache{dir: filepath.Join(dir, "media"), nameKey: derive("filename"), streamKey: derive("stream"), aead: aead}
}

func (c *Cache) identity(parts []string) (string, []byte) {
	aad, _ := json.Marshal(parts)
	m := hmac.New(sha256.New, c.nameKey)
	m.Write(aad)
	return filepath.Join(c.dir, hex.EncodeToString(m.Sum(nil))), aad
}

func (c *Cache) Purge() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return os.RemoveAll(c.dir)
}

func (c *Cache) Read(archived bool, parts ...string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	dir, err := os.Lstat(c.dir)
	if err != nil || !dir.IsDir() {
		return nil, false
	}
	path, aad := c.identity(parts)
	info, err := os.Lstat(path)
	nonceSize := c.aead.NonceSize()
	limit := int64(maxObject + 8 + nonceSize + c.aead.Overhead())
	if err != nil || !info.Mode().IsRegular() {
		return nil, false
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(data)) > limit || len(data) < nonceSize {
		return nil, false
	}
	clear, err := c.aead.Open(data[nonceSize:nonceSize], data[:nonceSize], data[nonceSize:], aad)
	if err != nil || len(clear) < 8 {
		return nil, false
	}
	written := time.Unix(int64(binary.BigEndian.Uint64(clear[:8])), 0)
	age := time.Since(written)
	if !archived && (age < 0 || age > lifetime) {
		_ = os.Remove(path)
		return nil, false
	}
	return clear[8:], true
}

func (c *Cache) Write(data []byte, parts ...string) {
	if len(data) > maxObject {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if os.Mkdir(c.dir, 0700) != nil {
		info, err := os.Lstat(c.dir)
		if err != nil || !info.IsDir() {
			return
		}
	}
	path, aad := c.identity(parts)
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return
	}
	clear := binary.BigEndian.AppendUint64(make([]byte, 0, len(data)+8), uint64(time.Now().Unix()))
	clear = append(clear, data...)
	sealed := c.aead.Seal(nonce, nonce, clear, aad)
	root, err := os.OpenRoot(c.dir)
	if err != nil {
		return
	}
	defer root.Close()
	if !makeRoom(root, filepath.Base(path), "", int64(len(sealed))) {
		return
	}
	f, err := os.CreateTemp(c.dir, ".media-")
	if err != nil {
		return
	}
	defer os.Remove(f.Name())
	_, writeErr := f.Write(sealed)
	closeErr := f.Close()
	if writeErr == nil && closeErr == nil {
		_ = os.Rename(f.Name(), path)
	}
}

func makeRoom(root *os.Root, replacement, staging string, incoming int64) bool {
	dir, err := root.Open(".")
	if err != nil {
		return false
	}
	defer dir.Close()
	entries, err := dir.ReadDir(-1)
	if err != nil {
		return false
	}
	var files []os.FileInfo
	total := incoming
	for _, entry := range entries {
		if entry.Name() == replacement || entry.Name() == staging {
			continue
		}
		info, err := root.Lstat(entry.Name())
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		files = append(files, info)
		total += info.Size()
	}
	sort.Slice(files, func(i, j int) bool { return files[i].ModTime().Before(files[j].ModTime()) })
	// A full-size stream may consume the entire budget plus its AEAD framing.
	for len(files) >= maxEntries || total > max(int64(maxBytes), incoming) {
		oldest := files[0]
		if root.Remove(oldest.Name()) != nil {
			return false
		}
		total -= oldest.Size()
		files = files[1:]
	}
	return true
}
