package mediacache

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
)

type testFile struct {
	*os.File
	cancel context.CancelFunc
}

func (f testFile) NewTemp(int64) (core.StreamFile, error) { return nil, os.ErrInvalid }
func (f testFile) Write(p []byte) (int, error) {
	n, err := f.File.Write(p)
	if f.cancel != nil {
		f.cancel()
	}
	return n, err
}

func streamFixture(t *testing.T) (*Cache, testFile) {
	t.Helper()
	c := New(t.TempDir(), "one", "Telegram", bytes.Repeat([]byte{7}, 32))
	f, err := os.CreateTemp(t.TempDir(), "dst")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	return c, testFile{File: f}
}

func assertEmpty(t *testing.T, dst testFile) {
	t.Helper()
	info, err := dst.Stat()
	pos, seekErr := dst.Seek(0, io.SeekCurrent)
	if err != nil || seekErr != nil || info.Size() != 0 || pos != 0 {
		t.Fatal("partial output retained")
	}
}

func TestStreamRoundTrip(t *testing.T) {
	c, dst := streamFixture(t)
	ctx := t.Context()
	part := "private Telegram attachment"
	payload := bytes.Repeat([]byte(part), maxObject/len(part)+123)
	src := bytes.NewReader(payload)
	src.Seek(9, io.SeekStart)
	if err := c.WriteStream(ctx, src, int64(len(payload)), part); err != nil {
		t.Fatal(err)
	}
	if pos, _ := src.Seek(0, io.SeekCurrent); pos != 9 {
		t.Fatal("moved source offset")
	}
	files, err := os.ReadDir(c.dir)
	if err != nil || len(files) != 1 || !regexp.MustCompile("^[0-9a-f]{64}$").MatchString(files[0].Name()) {
		t.Fatal("unexpected persistent entries")
	}
	path := filepath.Join(c.dir, files[0].Name())
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, core.ChunkSize)
	if _, err := io.ReadFull(f, buf); err != nil || bytes.Contains(buf, []byte(part)) {
		t.Fatal("expected encrypted stream")
	}
	f.Close()
	reopen := New(filepath.Dir(c.dir), "one", "Telegram", bytes.Repeat([]byte{7}, 32))
	if hit, err := reopen.ReadStream(ctx, false, dst, part); !hit || err != nil {
		t.Fatalf("reopen: %v", err)
	}
	for len(payload) > 0 {
		n := min(len(payload), len(buf))
		if _, err := io.ReadFull(dst, buf[:n]); err != nil || !bytes.Equal(buf[:n], payload[:n]) {
			t.Fatal("round trip mismatch")
		}
		payload = payload[n:]
	}
	for _, other := range []*Cache{
		New(filepath.Dir(c.dir), "two", "Telegram", bytes.Repeat([]byte{7}, 32)),
		New(filepath.Dir(c.dir), "one", "MAX", bytes.Repeat([]byte{7}, 32)),
	} {
		if hit, err := other.ReadStream(ctx, false, dst, part); hit || err != nil {
			t.Fatal("wrong scope")
		}
		assertEmpty(t, dst)
	}
	if err := c.Remove(part); err != nil {
		t.Fatal(err)
	}
	if err := c.Remove(part); err != nil {
		t.Fatal(err)
	}
	if hit, err := c.ReadStream(ctx, true, dst, part); hit || err != nil {
		t.Fatal("not removed")
	}
}

func TestStreamCorruption(t *testing.T) {
	c, dst := streamFixture(t)
	ctx := t.Context()
	payload := bytes.Repeat([]byte("X"), 2*core.ChunkSize+3)
	path := filepath.Join(c.dir, c.streamName([]string{"file"}))
	store := func() []byte {
		t.Helper()
		if err := c.WriteStream(ctx, bytes.NewReader(payload), int64(len(payload)), "file"); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	old := store()
	good := store()
	check := func(data []byte, name string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(c.dir, c.streamName([]string{name})), data, 0600); err != nil {
			t.Fatal(err)
		}
		if hit, err := c.ReadStream(ctx, true, dst, name); hit || err == nil {
			t.Fatal("accepted corrupt stream")
		}
		assertEmpty(t, dst)
	}
	check(good, "another")
	check(good[:len(good)-1], "file")
	check(append(bytes.Clone(good), 0), "file")
	for _, index := range []int{0, saltSize, len(good) - 1} {
		b := bytes.Clone(good)
		b[index] ^= 1
		check(b, "file")
	}
	start := saltSize + headerSize + 16
	end := start + core.ChunkSize + 16
	mixed := bytes.Clone(good)
	copy(mixed[start:end], old[start:end])
	check(mixed, "file")
	copy(mixed[start:end], good[end:end+end-start])
	check(mixed, "file")
}

type cancelledReader struct {
	io.ReaderAt
	cancel context.CancelFunc
}

func (r cancelledReader) ReadAt(buf []byte, off int64) (int, error) {
	r.cancel()
	return r.ReaderAt.ReadAt(buf, off)
}

func TestStreamCancellationAndBounds(t *testing.T) {
	c, dst := streamFixture(t)
	ctx := t.Context()
	data := make([]byte, core.ChunkSize+1)
	size := int64(len(data))
	src := bytes.NewReader(data)
	if err := c.WriteStream(ctx, src, size, "id"); err != nil {
		t.Fatal(err)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	if err := c.WriteStream(cancelCtx, cancelledReader{src, cancel}, size, "id"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := c.WriteStream(ctx, src, core.StreamLimit+1, "id"); !errors.Is(err, core.ErrMediaTooLarge) {
		t.Fatal(err)
	}
	if err := c.WriteStream(ctx, src, size+1, "id"); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	cancelCtx, cancel = context.WithCancel(ctx)
	dst.cancel = cancel
	if ok, err := c.ReadStream(cancelCtx, false, dst, "id"); ok || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	assertEmpty(t, dst)
	dst.cancel = nil
	if ok, err := c.ReadStream(ctx, false, dst, "id"); !ok || err != nil {
		t.Fatal("failed replacement lost original")
	}
	files, err := os.ReadDir(c.dir)
	if err != nil || len(files) != 1 {
		t.Fatal("orphan temporary")
	}
}

func TestStreamLifetime(t *testing.T) {
	c, dst := streamFixture(t)
	name := c.streamName([]string{"id"})
	ctx := t.Context()
	if err := c.WriteStream(ctx, bytes.NewReader(nil), 0, "id"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(c.dir, name)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	aead, err := c.streamCipher(name, b[:saltSize])
	if err != nil {
		t.Fatal(err)
	}
	header := binary.BigEndian.AppendUint64(nil, uint64(time.Now().Add(-lifetime-time.Hour).Unix()))
	header = binary.BigEndian.AppendUint64(header, 0)
	if err := os.WriteFile(path, aead.Seal(b[:saltSize], recordNonce(0), header, nil), 0600); err != nil {
		t.Fatal(err)
	}
	if hit, err := c.ReadStream(ctx, true, dst, "id"); !hit || err != nil {
		t.Fatal("archive miss")
	}
	if hit, err := c.ReadStream(ctx, false, dst, "id"); hit || err != nil {
		t.Fatal("expired hit")
	}
}

func TestStreamRejectsSymlinks(t *testing.T) {
	c, dst := streamFixture(t)
	outside := t.TempDir()
	path := filepath.Join(outside, c.streamName([]string{"id"}))
	if err := os.WriteFile(path, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		if err := c.WriteStream(t.Context(), bytes.NewReader(nil), 0, "id"); err == nil {
			t.Fatal("unsafe write")
		}
		if hit, err := c.ReadStream(t.Context(), true, dst, "id"); hit || err == nil {
			t.Fatal("unsafe read")
		}
		if data, err := os.ReadFile(path); err != nil || string(data) != "original" {
			t.Fatal("modified external file")
		}
	}
	if err := os.Symlink(outside, c.dir); err != nil {
		t.Skip(err)
	}
	check()
	if err := os.Remove(c.dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(c.dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(path, filepath.Join(c.dir, filepath.Base(path))); err != nil {
		t.Fatal(err)
	}
	check()
	if err := c.Remove("id"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
}

func TestStreamBudget(t *testing.T) {
	c, dst := streamFixture(t)
	c.Write([]byte("retained"), "small")
	evict := filepath.Join(c.dir, c.streamName([]string{"old"}))
	f, err := os.Create(evict)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(maxBytes); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(evict, old, old); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteStream(t.Context(), bytes.NewReader([]byte("large")), 5, "new"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(evict); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("old entry exceeded shared cache budget")
	}
	if data, ok := c.Read(false, "small"); !ok || string(data) != "retained" {
		t.Fatal("legacy object lost")
	}
	if hit, err := c.ReadStream(t.Context(), false, dst, "new"); !hit || err != nil {
		t.Fatal("new object lost")
	}
}
