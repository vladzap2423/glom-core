package mediacache

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
)

var (
	errStorage = errors.New("MEDIA_CACHE_STORAGE")
	errInvalid = errors.New("MEDIA_CACHE_INVALID")
)

// Pin the profile directory and reject symlinks at the cache boundary.
func (c *Cache) openMedia(create bool) (*os.Root, error) {
	parent, err := os.OpenRoot(filepath.Dir(c.dir))
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	if create {
		if err := parent.Mkdir("media", 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, errStorage
		}
	}
	info, err := parent.Lstat("media")
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, errStorage
	}
	root, err := parent.OpenRoot("media")
	if err != nil {
		return nil, errStorage
	}
	if actual, err := root.Stat("."); err != nil || !os.SameFile(info, actual) {
		root.Close()
		return nil, errStorage
	}
	return root, nil
}

// StreamName lets a closed-profile backup select only cache files whose
// originating messages are still present in the authenticated history.
func (c *Cache) StreamName(parts ...string) string { return c.streamName(parts) }

func (c *Cache) streamName(parts []string) string {
	path, _ := c.identity(append([]string{"stream-v1"}, parts...))
	return filepath.Base(path)
}

// Each replacement gets its own random salt and therefore an independent
// AES-GCM key. Record 0 authenticates the creation time and exact object size.
// The remaining nonces bind chunks to their positions, including the last
// (possibly short) chunk. A different object or generation cannot supply it.
func (c *Cache) streamCipher(name string, salt []byte) (cipher.AEAD, error) {
	m := hmac.New(sha256.New, c.streamKey)
	m.Write([]byte(name))
	m.Write(salt)
	block, err := aes.NewCipher(m.Sum(nil))
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

const (
	saltSize   = 32
	headerSize = 16
)

func recordNonce(index int64) []byte {
	var nonce [12]byte
	binary.BigEndian.PutUint64(nonce[4:], uint64(index))
	return nonce[:]
}

func streamBytes(size int64, aead cipher.AEAD) int64 {
	chunks := (size + core.ChunkSize - 1) / core.ChunkSize
	return saltSize + headerSize + size + (chunks+1)*int64(aead.Overhead())
}

// WriteStream commits only a fully encrypted object. ReadAt preserves the
// caller's position and avoids allocating a second copy of a large transfer.
func (c *Cache) WriteStream(ctx context.Context, src io.ReaderAt, size int64, parts ...string) error {
	if size > core.StreamLimit {
		return core.ErrMediaTooLarge
	}
	if size < 0 || src == nil {
		return errInvalid
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := c.openMedia(true)
	if err != nil {
		return errStorage
	}
	defer root.Close()
	name := c.streamName(parts)
	if info, err := root.Lstat(name); !errors.Is(err, os.ErrNotExist) && (err != nil || !info.Mode().IsRegular()) {
		return errStorage
	}
	salt := make([]byte, saltSize)
	rand.Read(salt)
	aead, err := c.streamCipher(name, salt)
	if err != nil {
		return err
	}
	tmp := ".media-" + hex.EncodeToString(salt[:16])
	f, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return errStorage
	}
	defer root.Remove(tmp)
	defer f.Close()
	header := binary.BigEndian.AppendUint64(nil, uint64(time.Now().Unix()))
	header = binary.BigEndian.AppendUint64(header, uint64(size))
	if _, err := f.Write(aead.Seal(salt, recordNonce(0), header, nil)); err != nil {
		return errStorage
	}
	buf := make([]byte, core.ChunkSize+aead.Overhead())
	defer clear(buf)
	for off := int64(0); off < size; off += core.ChunkSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunk := buf[:min(size-off, core.ChunkSize)]
		n, err := src.ReadAt(chunk, off)
		if err != nil && err != io.EOF {
			return err
		}
		if n != len(chunk) {
			return io.ErrUnexpectedEOF
		}
		if _, err := f.Write(aead.Seal(buf[:0], recordNonce(1+off/core.ChunkSize), chunk, nil)); err != nil {
			return errStorage
		}
	}
	if err := f.Close(); err != nil {
		return errStorage
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !makeRoom(root, name, tmp, streamBytes(size, aead)) || root.Rename(tmp, name) != nil {
		return errStorage
	}
	return nil
}

func reset(dst core.StreamFile) error {
	if err := dst.Truncate(0); err != nil {
		return err
	}
	_, err := dst.Seek(0, io.SeekStart)
	return err
}

// ReadStream rewinds a verified hit and clears the scratch object on any
// miss, interruption or authentication failure.
func (c *Cache) ReadStream(ctx context.Context, archived bool, dst core.StreamFile, parts ...string) (hit bool, err error) {
	if dst == nil {
		return false, errInvalid
	}
	if err := reset(dst); err != nil {
		return false, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	root, err := c.openMedia(false)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, errStorage
	}
	defer root.Close()
	name := c.streamName(parts)
	info, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil || !info.Mode().IsRegular() {
		return false, errStorage
	}
	f, err := root.Open(name)
	if err != nil {
		return false, errStorage
	}
	defer f.Close()
	if actual, err := f.Stat(); err != nil || !os.SameFile(info, actual) {
		return false, errStorage
	}
	var salt [saltSize]byte
	if _, err := io.ReadFull(f, salt[:]); err != nil {
		return false, errInvalid
	}
	aead, err := c.streamCipher(name, salt[:])
	if err != nil {
		return false, err
	}
	buf := make([]byte, core.ChunkSize+aead.Overhead())
	defer clear(buf)
	record := func(index, n int64) ([]byte, error) {
		sealed := buf[:n+int64(aead.Overhead())]
		if _, err := io.ReadFull(f, sealed); err != nil {
			return nil, errInvalid
		}
		data, err := aead.Open(buf[:0], recordNonce(index), sealed, nil)
		if err != nil {
			return nil, errInvalid
		}
		return data, nil
	}
	header, err := record(0, headerSize)
	if err != nil {
		return false, err
	}
	age := time.Since(time.Unix(int64(binary.BigEndian.Uint64(header)), 0))
	size := int64(binary.BigEndian.Uint64(header[8:]))
	if size < 0 || size > core.StreamLimit || info.Size() != streamBytes(size, aead) {
		return false, errInvalid
	}
	if !archived && (age < 0 || age > lifetime) {
		_ = root.Remove(name)
		return false, nil
	}
	defer func() {
		if !hit {
			err = errors.Join(err, reset(dst))
		}
	}()
	for off := int64(0); off < size; off += core.ChunkSize {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		chunk, err := record(1+off/core.ChunkSize, min(size-off, core.ChunkSize))
		if err != nil {
			return false, err
		}
		n, err := dst.Write(chunk)
		if err != nil {
			return false, err
		}
		if n != len(chunk) {
			return false, io.ErrShortWrite
		}
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	_, err = dst.Seek(0, io.SeekStart)
	return err == nil, err
}

func (c *Cache) Remove(parts ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	root, err := c.openMedia(false)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return errStorage
	}
	defer root.Close()
	if err := root.Remove(c.streamName(parts)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return errStorage
	}
	return nil
}
