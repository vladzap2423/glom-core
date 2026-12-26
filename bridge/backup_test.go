package bridge

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/vladzap2423/pingvela-core/history"
)

func TestEncryptedBackup(t *testing.T) {
	const slot = "1b7c786b-1e97-4f16-8fd5-8465c23726b7"
	const source = "MAX"
	dir := t.TempDir()
	path := filepath.Join(dir, slot)
	key := bytes.Repeat([]byte{1}, 32)
	backupKey := bytes.Repeat([]byte{2}, 32)
	wrongKey := bytes.Repeat([]byte{3}, 32)
	profileKey := historyKey(key, "pingvela/mobile/v1/", source, slot)
	h, err := history.Open(path, slot, source, profileKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Chat("chat", "test", 0); err != nil {
		t.Fatal(err)
	}
	if err := h.Put("chat", map[string]any{"id": "message", "body": "confidential history", "time": 1.0}); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}

	mediaName := filepath.Join("media", strings.Repeat("a", 64))
	media := bytes.Repeat([]byte("test media ciphertext"), backupChunk/4)
	if err := os.Mkdir(filepath.Join(path, "media"), 0700); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{mediaName: media, "session.db": []byte("session"), "media/.partial": []byte("partial")} {
		if err := os.WriteFile(filepath.Join(path, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	archive := filepath.Join(dir, "backup")
	canonical, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatal(err)
	}
	openSlots.Store(canonical, true)
	busy := ExportBackup(source, dir, slot, archive, key, backupKey)
	openSlots.Delete(canonical)
	if busy == nil || busy.Error() != "BUSY" {
		t.Fatalf("busy export = %v", busy)
	}
	if err := ExportBackup(source, dir, slot, archive, wrongKey, backupKey); !errors.Is(err, invalidBackup) {
		t.Fatalf("wrong profile export = %v", err)
	}
	if err := ExportBackup(source, dir, slot, archive, key, backupKey); err != nil {
		t.Fatal(err)
	}
	if err := ExportBackup(source, dir, slot, archive, key, backupKey); !errors.Is(err, backupExists) {
		t.Fatalf("overwrite export = %v", err)
	}
	info, err := os.Stat(archive)
	// FileMode on Windows represents the read-only attribute, not the NTFS ACL.
	want := os.FileMode(0600)
	if runtime.GOOS == "windows" {
		want = 0666
	}
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != want {
		t.Fatalf("archive stat = %v, %v", info, err)
	}

	got, err := BackupProfileKey(source, slot, archive, backupKey)
	if err != nil || !bytes.Equal(got, key) {
		t.Fatalf("recover key = %v", err)
	}
	for _, attempt := range []struct {
		source, slot string
		decryptKey   []byte
	}{
		{source, slot, wrongKey},
		{"WhatsApp", slot, backupKey},
		{source, "a70ed36f-b333-4865-84bf-b182f14cfeba", backupKey},
	} {
		if _, err := BackupProfileKey(attempt.source, attempt.slot, archive, attempt.decryptKey); !errors.Is(err, invalidBackup) {
			t.Fatalf("wrong archive identity/key = %v", err)
		}
	}
	dest := t.TempDir()
	if err := RestoreBackup(source, dest, slot, archive, wrongKey, backupKey); !errors.Is(err, invalidBackup) {
		t.Fatalf("wrong profile restore = %v", err)
	}
	raw, err := os.ReadFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	broken := filepath.Join(dir, "damaged")
	tampered := bytes.Clone(raw)
	tampered[len(tampered)/2] ^= 1
	for _, data := range [][]byte{raw[:len(raw)-1], tampered, append(bytes.Clone(raw), 0)} {
		if err := os.WriteFile(broken, data, 0600); err != nil {
			t.Fatal(err)
		}
		if err := RestoreBackup(source, dest, slot, broken, key, backupKey); !errors.Is(err, invalidBackup) {
			t.Fatalf("damaged archive restore = %v", err)
		}
		if _, err := BackupProfileKey(source, slot, broken, backupKey); !errors.Is(err, invalidBackup) {
			t.Fatalf("damaged archive key recovery = %v", err)
		}
	}
	if entries, err := os.ReadDir(dest); err != nil || len(entries) != 0 {
		t.Fatalf("failed restore left files = %v, %v", entries, err)
	}
	if err := RestoreBackup(source, dest, slot, archive, key, backupKey); err != nil {
		t.Fatal(err)
	}
	if err := RestoreBackup(source, dest, slot, archive, key, backupKey); !errors.Is(err, backupExists) {
		t.Fatalf("restore over existing = %v", err)
	}
	restored := filepath.Join(dest, slot)
	for _, name := range []string{"session.db", "media/.partial"} {
		if _, err := os.Stat(filepath.Join(restored, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected restored %q: %v", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(restored, ".restored")); err != nil {
		t.Fatal(err)
	}
	if gotMedia, err := os.ReadFile(filepath.Join(restored, mediaName)); err != nil || !bytes.Equal(gotMedia, media) {
		t.Fatalf("media mismatch: %v", err)
	}
	h, err = history.Open(restored, slot, source, profileKey)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	message, err := h.Get("chat", "message")
	if err != nil || message["body"] != "confidential history" {
		t.Fatalf("history mismatch: %v, %v", message, err)
	}
}

func TestBackupPreservesWAL(t *testing.T) {
	const slot = "1b7c786b-1e97-4f16-8fd5-8465c23726b7"
	const source = "WhatsApp"
	key := bytes.Repeat([]byte{1}, 32)
	backupKey := bytes.Repeat([]byte{2}, 32)
	profileKey := historyKey(key, "pingvela/mobile/v1/", source, slot)
	live := t.TempDir()
	h, err := history.Open(live, slot, source, profileKey)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if err := h.Chat("chat", "test", 0); err != nil {
		t.Fatal(err)
	}
	if err := h.Put("chat", map[string]any{"id": "message", "body": "only in WAL", "time": 1.0}); err != nil {
		t.Fatal(err)
	}

	// Copy the database before the writer closes and checkpoints the WAL.
	snapshot := t.TempDir()
	path := filepath.Join(snapshot, slot)
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"messages.db", "messages.db-wal"} {
		data, err := os.ReadFile(filepath.Join(live, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(path, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}

	file := filepath.Join(snapshot, "backup")
	if err := ExportBackup(source, snapshot, slot, file, key, backupKey); err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()
	if err := RestoreBackup(source, dest, slot, file, key, backupKey); err != nil {
		t.Fatal(err)
	}
	restored, err := history.Open(filepath.Join(dest, slot), slot, source, profileKey)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	message, err := restored.Get("chat", "message")
	if err != nil || message["body"] != "only in WAL" {
		t.Fatalf("WAL message mismatch: %v, %v", message, err)
	}
}
