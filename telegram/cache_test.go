package telegram

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestCacheRestartAndInvalidation(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{22}, 32)
	data := bytes.Repeat([]byte("private-telegram-data/"), 17000)
	count := 0
	file := obj{"id": 9, "size": len(data), "remote": obj{"unique_id": "persistent-private-fixture-id"}}
	msg := obj{"id": 23, "chat_id": -123, "date": 1, "is_outgoing": true, "content": obj{"@type": "messageVoiceNote", "voice_note": obj{"duration": 4, "voice": file}}}
	room := obj{"id": -123, "type": obj{"@type": "chatTypePrivate"}, "title": "fixture-chat-secret", "last_message": msg}
	open := func() *Client {
		c, err := newClient(dir, "one", key)
		if err != nil {
			t.Fatal(err)
		}
		if e := c.prepareCache(key); e != nil {
			t.Fatal(e)
		}
		c.authState = "authorizationStateReady"
		c.td = mediaTransport(func(_ context.Context, op string, _ obj) (obj, error) {
			switch op {
			case "getMe":
				return obj{"id": 77}, nil
			case "getChat":
				return room, nil
			case "getMessage":
				return msg, nil
			case "downloadFile":
				count++
				path := filepath.Join(c.files, "download")
				if err := os.WriteFile(path, data, 0600); err != nil {
					return nil, err
				}
				return obj{"id": file["id"], "size": len(data), "local": obj{"path": path, "is_downloading_completed": true}}, nil
			case "deleteFile":
				return obj{}, nil
			}
			t.Fatalf("unexpected method %s", op)
			return nil, nil
		})
		return c
	}
	c := open()
	in := obj{"key": c.scope.Key("-123"), "id": "23"}
	download := func() {
		t.Helper()
		r, e := c.Call("download", in)
		if e != nil || object(r)["base64"] != base64.StdEncoding.EncodeToString(data) {
			t.Fatal("download", e)
		}
		if _, err := os.Stat(filepath.Join(c.files, "download")); !os.IsNotExist(err) {
			t.Fatal("native data remained")
		}
	}
	download()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(c.files); !os.IsNotExist(err) {
		t.Fatal("workspace remained")
	}
	if err := filepath.WalkDir(dir, func(path string, d os.DirEntry, e error) error {
		if e != nil || d.IsDir() {
			return e
		}
		raw, e := os.ReadFile(path)
		for _, marker := range []string{"private-telegram-data", "persistent-private-fixture", "fixture-chat-secret"} {
			if bytes.Contains(raw, []byte(marker)) {
				t.Fatal("plaintext in profile")
			}
		}
		return e
	}); err != nil {
		t.Fatal(err)
	}
	c = open()
	defer c.Close()
	file["id"] = 19
	download()
	if count != 1 {
		t.Fatal("refetched after restart")
	}
	page, err := c.store.Call("messages", in)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(page)
	if bytes.Contains(b, []byte("_tgMedia")) || bytes.Contains(b, []byte("persistent-private-fixture")) {
		t.Fatal("metadata leak")
	}
	msg["can_be_saved"] = false
	if _, e := c.Call("download", in); e == nil {
		t.Fatal("access to protected cache")
	}
	delete(msg, "can_be_saved")
	c.update(obj{"@type": "updateDeleteMessages", "chat_id": -123, "message_ids": []any{23}, "is_permanent": false, "from_cache": true})
	download()
	if count != 1 {
		t.Fatal("TDLib cache eviction lost SDK cache")
	}
	c.update(obj{"@type": "updateMessageContent", "chat_id": -123, "message_id": 23})
	if _, e := c.store.Get("-123", "23"); e == nil {
		t.Fatal("stale edit")
	}
	download()
	if count != 2 {
		t.Fatal("old edit reused")
	}
	c.update(obj{"@type": "updateChatHasProtectedContent", "chat_id": -123, "has_protected_content": true})
	if _, e := c.store.Get("-123", "23"); e == nil {
		t.Fatal("protected chat retained")
	}
	download()
	if count != 3 {
		t.Fatal("protected media retained")
	}
	msg["auto_delete_in"] = 0.5
	if revision, err := c.StreamRevision(t.Context(), in); err != nil || revision != "" {
		t.Fatal("expiring media entered journal", err)
	}
	download()
	if _, err := c.store.Get("-123", "23"); err == nil {
		t.Fatal("expiring media retained")
	}
	delete(msg, "auto_delete_in")
	c.update(obj{"@type": "updateDeleteMessages", "chat_id": -123, "message_ids": []any{23}, "is_permanent": true})
	if _, e := c.Call("download", in); e == nil {
		t.Fatal("stale deletion replayed")
	}
	if _, e := c.store.Get("-123", "23"); e == nil {
		t.Fatal("tombstone ignored")
	}
}

func TestTemporaryWorkspaceIsScoped(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{2}, 32)
	c, err := newClient(dir, "one", key)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err = os.Mkdir(filepath.Join(dir, workDir), 0700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, workDir, "user")
	if err = os.WriteFile(file, []byte("untouched"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = c.prepareCache(key); err == nil {
		t.Fatal("unmarked directory accepted")
	}
	if _, err = os.Stat(file); err != nil {
		t.Fatal("deleted unrelated data")
	}
	if err = os.WriteFile(filepath.Join(dir, workDir, ownerMarker), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err = c.prepareCache(key); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(file); !os.IsNotExist(err) {
		t.Fatal("stale temporary files")
	}
}
func TestArchiveVisibility(t *testing.T) {
	for _, field := range []string{"self_destruct_type", "self_destruct_in", "auto_delete_in", "is_content_protected", "can_be_saved", "sending_state"} {
		m := obj{"id": 123, "content": obj{}}
		m[field] = true
		if field == "can_be_saved" {
			m[field] = false
		}
		if field == "self_destruct_in" || field == "auto_delete_in" {
			m[field] = 0.5
		}
		if canArchive(obj{}, m) {
			t.Fatal("archiving forbidden message", field)
		}
	}
}
