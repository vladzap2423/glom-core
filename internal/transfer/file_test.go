package transfer

import (
	"bytes"
	"context"
	"io"
	"os"
	"testing"

	"github.com/vladzap2423/pingvela-core/core"
)

func TestScratchReadWriteSeekTruncate(t *testing.T) {
	dir := t.TempDir()
	s, err := newScratch(context.Background(), dir, 3*pageSize+17)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// Cross page boundaries with small writes, exercising dirty-page sealing.
	want := bytes.Repeat([]byte("abcdefgh"), pageSize/8+20)
	for i := 0; i < len(want); i += 997 {
		end := min(i+997, len(want))
		if _, err := s.Write(want[i:end]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(s)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("readback mismatch")
	}
	if _, err := s.Seek(11, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write([]byte("XYZ")); err != nil {
		t.Fatal(err)
	}
	want = append([]byte(nil), want...)
	copy(want[11:], "XYZ")
	if err := s.Truncate(int64(len(want) - 31)); err != nil {
		t.Fatal(err)
	}
	want = want[:len(want)-31]
	if _, err := s.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	got, err = io.ReadAll(s)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("truncate/overwrite mismatch")
	}
	if _, err := s.Seek(-1, io.SeekStart); err == nil {
		t.Fatal("negative seek accepted")
	}
	if _, err := s.Seek(3*pageSize+17, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write([]byte("x")); err == nil {
		t.Fatal("write beyond limit accepted")
	}
}

func TestScratchTamperAndScope(t *testing.T) {
	s, err := newScratch(context.Background(), t.TempDir(), pageSize*2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(bytes.Repeat([]byte{0x42}, pageSize+4)); err != nil {
		t.Fatal(err)
	}
	// Force first page to disk, then corrupt its authenticated ciphertext.
	if _, err := s.Seek(pageSize+1, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write([]byte("z")); err != nil {
		t.Fatal(err)
	}
	if err := s.f.Sync(); err != nil {
		t.Fatal(err)
	}
	name := s.f.Name()
	raw, err := os.ReadFile(name)
	if err != nil || len(raw) < pageSize || bytes.Contains(raw, bytes.Repeat([]byte{0x42}, 64)) {
		t.Fatal("invalid encrypted page")
	}
	if _, err := s.f.WriteAt([]byte{raw[0] ^ 0xff}, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReadAt(make([]byte, 1), 0); err == nil {
		t.Fatal("tampered page was accepted")
	}
	_ = s.Close()
	if _, err := os.Stat(name); !os.IsNotExist(err) {
		t.Fatalf("scratch file not removed: %v", err)
	}

	scope := core.Scope{Source: "max", Slot: "account-1"}
	key := scope.Key("chat-7")
	if id, err := scope.ChatID(key); err != nil || id != "chat-7" {
		t.Fatalf("valid scoped key: %q %v", id, err)
	}
	if _, err := (core.Scope{Source: "max", Slot: "account-2"}).ChatID(key); err == nil {
		t.Fatal("cross-account key accepted")
	}
}

func BenchmarkEncryptedScratchRoundTrip(b *testing.B) {
	const size = 32 << 20
	dir := b.TempDir()
	block := make([]byte, core.ChunkSize)
	b.SetBytes(size * 2)
	b.ReportAllocs()
	for b.Loop() {
		s, err := newScratch(b.Context(), dir, size)
		if err != nil {
			b.Fatal(err)
		}
		for off := 0; off < size; off += len(block) {
			if _, err = s.Write(block); err != nil {
				b.Fatal(err)
			}
		}
		for off := 0; off < size; off += len(block) {
			if _, err = s.ReadAt(block, int64(off)); err != nil {
				b.Fatal(err)
			}
		}
		if err = s.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
