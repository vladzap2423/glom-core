package telegram

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/vladzap2423/pingvela-core/core"
	"github.com/vladzap2423/pingvela-core/history"
)

func TestArchiveOfflineReadOnly(t *testing.T) {
	dir := t.TempDir()
	const slot = "archive-a"
	key := bytes.Repeat([]byte{9}, 32)
	store, err := history.Open(dir, slot, source, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err = store.Chat("-10", "Local test chat", 3); err != nil {
		t.Fatal(err)
	}
	chat := store.Key("-10")
	in := obj{"key": chat}
	if _, err = store.Call("saveDraft", obj{"key": chat, "text": "fixture draft"}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if err = store.Put("-10", obj{"id": dec(int64(i)), "time": 123, "body": "Привет", "author": "Fixture", "outgoing": true, "delivery": "read", "_tgMedia": "private-cache-id", "_hidden": "private"}); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	if p, err := NewRestored(dir, slot, bytes.Repeat([]byte{1}, 32)); err == nil {
		p.Close()
		t.Fatal("wrong key accepted")
	}
	p, err := NewRestored(dir, slot, key)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	for op, params := range map[string]obj{"chats": {}, "draft": in, "status": {}, "search": {"query": "при"}, "outbox": {}, "capabilities": {}} {
		value, err := p.Call(op, params)
		if err != nil {
			t.Fatal(op, err)
		}
		switch op {
		case "chats":
			rows := value.([]obj)
			if len(rows) != 1 || rows[0]["key"] != chat || rows[0]["unread"] != 3 {
				t.Fatal("missing chat")
			}
		case "draft":
			if object(value)["text"] != "fixture draft" {
				t.Fatal("missing draft")
			}
		case "search":
			if len(value.([]obj)) != 3 {
				t.Fatal("missing search matches")
			}
		case "status":
			if value.([]obj)[0]["connected"] != false {
				t.Fatal("archive appears online")
			}
		}
	}
	page, err := p.Call("messages", obj{"key": chat, "take": 2})
	if err != nil {
		t.Fatal(err)
	}
	rows := page.([]obj)
	if len(rows) != 2 || rows[0]["id"] != "3" || rows[0]["outgoing"] != true || rows[0]["delivery"] != "read" {
		t.Fatal("incorrect archived message")
	}
	raw, err := json.Marshal(page)
	if err != nil || bytes.Contains(raw, []byte("private")) || bytes.Contains(raw, []byte("_tgMedia")) {
		t.Fatal("internal fields escaped")
	}
	page, err = p.Call("messages", obj{"key": chat, "before": rows[1]["cursor"]})
	if err != nil || len(page.([]obj)) != 1 || page.([]obj)[0]["id"] != "1" {
		t.Fatal("missing older row", err)
	}
	foreign := core.Scope{Source: source, Slot: "archive-b"}.Key("-10")
	if _, err = p.Call("messages", obj{"key": foreign}); err == nil {
		t.Fatal("foreign key accepted")
	}
	for _, op := range []string{"saveDraft", "send", "markRead", "auth", "enqueue", "upload", "setLocalName", "command", "deleteMessage"} {
		if _, err = p.Call(op, in); !errors.Is(err, archiveReadOnly) {
			t.Fatal(op, err)
		}
	}
	if _, err = p.(core.StreamProvider).UploadStream(t.Context(), nil, nil, 0); !errors.Is(err, archiveReadOnly) {
		t.Fatal(err)
	}
	if _, err = p.Call("download", obj{"key": chat, "id": "3"}); !errors.Is(err, notFound) {
		t.Fatal("missing cache", err)
	}
	for _, name := range []string{"database", "files"} {
		if _, err := os.Lstat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Fatal("TDLib storage created", name)
		}
	}
}
