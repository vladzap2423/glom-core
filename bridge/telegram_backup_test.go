package bridge

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vladzap2423/pingvela-core/history"
	"github.com/vladzap2423/pingvela-core/internal/mediacache"
)

func TestTelegramBackupOffline(t *testing.T) {
	const source = "Telegram"
	const slot = "aa77de32-1001-48fe-956b-7a660392556b"
	const other = "aa77de32-1001-48fe-956b-7a660392556c"
	const mediaID = "fixture-private-cache-id"
	dir, dest := t.TempDir(), t.TempDir()
	path := filepath.Join(dir, slot)
	key := bytes.Repeat([]byte{1}, 32)
	backupKey := bytes.Repeat([]byte{2}, 32)
	wrong := bytes.Repeat([]byte{3}, 32)
	h, err := history.Open(path, slot, source, key)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	chat := h.Key("-501")
	if err = h.Chat("-501", "Fixture", 1); err != nil {
		t.Fatal(err)
	}
	msg := map[string]any{"id": "20", "time": 7, "body": "history fixture", "files": []any{map[string]any{"kind": "voice", "index": 0}}, "_tgMedia": mediaID}
	if err = h.Put("-501", msg); err != nil {
		t.Fatal(err)
	}
	if err = h.Close(); err != nil {
		t.Fatal(err)
	}
	audio := bytes.Repeat([]byte("fixture voice content"), 17000)
	cache := mediacache.New(path, slot, source, key)
	if err = cache.WriteStream(t.Context(), bytes.NewReader(audio), int64(len(audio)), "-501", "20", mediaID); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"database/td.binlog", "files/voice.ogg", "session.db", "transfers/upload", "media/.partial"} {
		file := filepath.Join(path, name)
		if err = os.MkdirAll(filepath.Dir(file), 0700); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(file, []byte("private fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err = cache.WriteStream(t.Context(), bytes.NewReader(audio), int64(len(audio)), "-501", "removed", mediaID); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(path, "transfers.db"), []byte("private resume data"), 0600); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "archive")
	if err = ExportBackup(source, dir, slot, file, wrong, backupKey); !errors.Is(err, invalidBackup) {
		t.Fatal("wrong history key", err)
	}
	if err = ExportBackup(source, dir, slot, file, key, backupKey); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(file)
	if err != nil || !bytes.HasPrefix(data, []byte(backupMagic)) || bytes.Contains(data, []byte(mediaID)) || bytes.Contains(data, audio[:80]) {
		t.Fatal("unexpected archive encoding", err)
	}
	for _, test := range []struct {
		src, slot string
		key       []byte
	}{{source, other, backupKey}, {"MAX", slot, backupKey}, {source, slot, wrong}} {
		if _, err = BackupProfileKey(test.src, test.slot, file, test.key); !errors.Is(err, invalidBackup) {
			t.Fatal("archive identity accepted", err)
		}
	}
	bad := filepath.Join(dir, "corrupt")
	data[len(data)-1] ^= 1
	if err = os.WriteFile(bad, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err = RestoreBackup(source, dest, slot, bad, key, backupKey); !errors.Is(err, invalidBackup) {
		t.Fatal("corrupt backup", err)
	}
	if err = RestoreBackup(source, dest, slot, file, wrong, backupKey); !errors.Is(err, invalidBackup) {
		t.Fatal("wrong profile", err)
	}
	if list, err := os.ReadDir(dest); err != nil || len(list) != 0 {
		t.Fatal("restore debris", err)
	}
	original, err := BackupProfileKey(source, slot, file, backupKey)
	if err != nil || !bytes.Equal(original, key) {
		t.Fatal("key recovery", err)
	}
	if err = RestoreBackup(source, dest, slot, file, original, backupKey); err != nil {
		t.Fatal(err)
	}
	restored := filepath.Join(dest, slot)
	if files, e := os.ReadDir(filepath.Join(restored, "media")); e != nil || len(files) != 1 {
		t.Fatal("unreferenced media included", e)
	}
	err = filepath.WalkDir(restored, func(path string, d os.DirEntry, e error) error {
		if e != nil {
			return e
		}
		name, e := filepath.Rel(restored, path)
		if e != nil {
			return e
		}
		if name == "." || name == "media" || name == ".restored" || validBackupName(filepath.ToSlash(name)) {
			return nil
		}
		return errors.New("unexpected file in snapshot")
	})
	if err != nil {
		t.Fatal(err)
	}
	c, err := Open(source, dest, slot, original)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	request, _ := json.Marshal(map[string]any{"key": chat, "id": "20", "index": 0})
	rows, err := c.Call("messages", string(request))
	if err != nil || !strings.Contains(rows, "history fixture") || strings.Contains(rows, mediaID) {
		t.Fatal("history projection", err)
	}
	response, err := c.Call("download", string(request))
	if err != nil {
		t.Fatal(err)
	}
	var result struct{ Base64 string }
	if err = json.Unmarshal([]byte(response), &result); err != nil || result.Base64 != base64.StdEncoding.EncodeToString(audio) {
		t.Fatal("archived voice mismatch", err)
	}
	if _, err = c.Call("markRead", string(request)); err == nil || err.Error() != "RESTORED_READ_ONLY" {
		t.Fatal("read mutation", err)
	}
}
