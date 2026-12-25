package mediacache

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestAuthenticatedMediaCache(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{1}, 32)
	cache := New(dir, "slot", "MAX", key)
	plain := []byte("private downloaded attachment")
	cache.Write(plain, "chat", "message", "attachment")
	parts := []string{"chat", "message", "attachment"}
	path, aad := cache.identity(parts)
	stored, err := os.ReadFile(path)
	if err != nil || bytes.Contains(stored, plain) || len(filepath.Base(path)) != 64 {
		t.Fatalf("expected opaque ciphertext, read error %v", err)
	}
	if data, ok := New(dir, "slot", "MAX", key).Read(false, parts...); !ok || !bytes.Equal(data, plain) {
		t.Fatal("cache should reopen")
	}
	other := []string{"chat", "other-message", "attachment"}
	otherPath, _ := cache.identity(other)
	if err := os.WriteFile(otherPath, stored, 0600); err != nil {
		t.Fatal(err)
	}
	if _, ok := cache.Read(false, other...); ok {
		t.Fatal("cache accepted ciphertext copied from another attachment")
	}
	// Filesystem timestamps cannot extend the encrypted age limit.
	nonce := make([]byte, cache.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		t.Fatal(err)
	}
	old := binary.BigEndian.AppendUint64(nil, uint64(time.Now().Add(-lifetime-time.Hour).Unix()))
	expired := cache.aead.Seal(append([]byte(nil), nonce...), nonce, append(old, plain...), aad)
	if err := os.WriteFile(path, expired, 0600); err != nil {
		t.Fatal(err)
	}
	if data, ok := cache.Read(true, parts...); !ok || !bytes.Equal(data, plain) {
		t.Fatal("archived ciphertext should remain readable")
	}
	if _, ok := cache.Read(false, parts...); ok {
		t.Fatal("cache accepted expired ciphertext")
	}
	if err := cache.Purge(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(cache.dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cache directory after purge: %v", err)
	}
}
