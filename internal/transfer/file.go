// Package transfer implements private, bounded streaming for Direct providers.
package transfer

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
)

const pageSize = 64 << 10
const prefix = ".pv-stream-"
const maxScratch = core.StreamLimit + 1024

var storage = errors.New("TRANSFER_STORAGE")
var invalid = errors.New("INVALID_INPUT")

// A private scratch file is seekable for adapters which validate and decrypt in
// place. It is never a durable cache. Each file has an independent random key
// held only by the process. One dirty page is retained across tiny writes.
type scratch struct {
	mu                                 sync.Mutex
	ctx                                context.Context
	dir                                string
	f                                  *os.File
	aead                               cipher.AEAD
	limit, size, pos, index, readUntil int64
	dirty                              bool
	page, sealed                       []byte
	versions                           []uint64
	nextVersion                        uint64 // Never reuse a page version after truncate + append.
}

// Only run under the exclusive profile lock. Do not follow links or recurse.
func clean(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return storage
	}
	for _, entry := range entries {
		suffix, ok := strings.CutPrefix(entry.Name(), prefix)
		if ok && len(suffix) > 0 && len(suffix) <= 10 && strings.Trim(suffix, "0123456789") == "" && entry.Type().IsRegular() {
			if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil {
				return storage
			}
		}
	}
	return nil
}

func newScratch(ctx context.Context, dir string, limit int64) (*scratch, error) {
	if limit <= 0 || limit > maxScratch {
		return nil, invalid
	}
	var key [32]byte
	rand.Read(key[:])
	block, err := aes.NewCipher(key[:])
	clear(key[:])
	if err != nil {
		return nil, storage
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, storage
	}
	file, err := os.CreateTemp(dir, prefix)
	if err != nil {
		return nil, storage
	}
	return &scratch{ctx: ctx, dir: dir, f: file, aead: aead, limit: limit, index: -1,
		page: make([]byte, pageSize), sealed: make([]byte, pageSize+aead.Overhead()),
		versions: make([]uint64, (limit+pageSize-1)/pageSize)}, nil
}
func (s *scratch) NewTemp(limit int64) (core.StreamFile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(); err != nil {
		return nil, err
	}
	t, err := newScratch(s.ctx, s.dir, limit)
	if err != nil {
		return nil, err
	}
	return t, nil
}
func (s *scratch) check() error {
	if s.f == nil {
		return os.ErrClosed
	}
	return s.ctx.Err()
}
func aad(index int64, version uint64) []byte {
	b := make([]byte, 16)
	binary.LittleEndian.PutUint64(b, uint64(index))
	binary.LittleEndian.PutUint64(b[8:], version)
	return b
}

func (s *scratch) load(i int64) error {
	if i == s.index {
		return nil
	}
	stride := int64(len(s.sealed))
	if s.dirty {
		s.nextVersion++
		v := s.nextVersion
		enc := s.aead.Seal(s.sealed[:0], nil, s.page, aad(s.index, v))
		if _, err := s.f.WriteAt(enc, s.index*stride); err != nil {
			return storage
		}
		s.versions[s.index] = v
		s.dirty = false
	}
	s.index = -1
	if v := s.versions[i]; v != 0 {
		if _, err := s.f.ReadAt(s.sealed, i*stride); err != nil {
			return storage
		}
		if _, err := s.aead.Open(s.page[:0], nil, s.sealed, aad(i, v)); err != nil {
			return storage
		}
	} else {
		clear(s.page)
	}
	s.index = i
	return nil
}

func (s *scratch) move(p []byte, off int64, write bool) (int, error) {
	if err := s.check(); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, invalid
	}
	if write && (off > s.size || int64(len(p)) > s.limit-off) {
		return 0, core.ErrMediaTooLarge
	}
	n := 0
	for n < len(p) {
		if err := s.ctx.Err(); err != nil {
			return n, err
		}
		if !write && off >= s.size {
			return n, io.EOF
		}
		if err := s.load(off / pageSize); err != nil {
			return n, err
		}
		page := s.page[off%pageSize:]
		var copied int
		if write {
			copied = copy(page, p[n:])
			s.dirty = true
			s.size = max(s.size, off+int64(copied))
		} else {
			copied = copy(p[n:], page[:min(int64(len(page)), s.size-off)])
			s.readUntil = max(s.readUntil, off+int64(copied))
		}
		off += int64(copied)
		n += copied
	}
	return n, nil
}
func (s *scratch) Read(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, e := s.move(p, s.pos, false)
	s.pos += int64(n)
	return n, e
}
func (s *scratch) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, e := s.move(p, s.pos, true)
	s.pos += int64(n)
	return n, e
}
func (s *scratch) ReadAt(p []byte, off int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.move(p, off, false)
}
func (s *scratch) WriteAt(p []byte, off int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.move(p, off, true)
}
func (s *scratch) Seek(off int64, whence int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(); err != nil {
		return 0, err
	}
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		off += s.pos
	case io.SeekEnd:
		off += s.size
	default:
		return 0, invalid
	}
	if off < 0 || off > s.limit {
		return 0, invalid
	}
	s.pos = off
	return off, nil
}
func (s *scratch) Truncate(n int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(); err != nil {
		return err
	}
	if n < 0 || n > s.size {
		return invalid
	}
	if n == s.size {
		return nil
	}
	keep := (n + pageSize - 1) / pageSize
	if s.index >= keep {
		clear(s.page)
		s.index = -1
		s.dirty = false
	}
	clear(s.versions[keep:])
	if n%pageSize != 0 {
		if err := s.load(n / pageSize); err != nil {
			return err
		}
		clear(s.page[n%pageSize:])
		s.dirty = true
	}
	if err := s.f.Truncate(keep * int64(len(s.sealed))); err != nil {
		return storage
	}
	s.size = n
	return nil
}

type fileInfo int64

func (f fileInfo) Name() string       { return "attachment" }
func (f fileInfo) Size() int64        { return int64(f) }
func (f fileInfo) Mode() os.FileMode  { return 0600 }
func (f fileInfo) ModTime() time.Time { return time.Time{} }
func (f fileInfo) IsDir() bool        { return false }
func (f fileInfo) Sys() any           { return nil }
func (s *scratch) Stat() (os.FileInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(); err != nil {
		return nil, err
	}
	return fileInfo(s.size), nil
}
func (s *scratch) progress() (int64, int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readUntil, s.size
}
func (s *scratch) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.f == nil {
		return nil
	}
	clear(s.page)
	clear(s.sealed)
	s.aead = nil
	name := s.f.Name()
	err := s.f.Close()
	s.f = nil
	if removeErr := os.Remove(name); removeErr != nil || err != nil {
		return storage
	}
	return nil
}

// NewTemp creates a private encrypted intermediate file for a provider.
// The owner must close it before releasing the profile lock.
func NewTemp(ctx context.Context, dir string, limit int64) (core.StreamFile, error) {
	f, err := newScratch(ctx, dir, limit)
	if err != nil {
		return nil, err
	}
	return f, nil
}
