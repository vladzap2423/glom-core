package history

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

type M = map[string]any

func TestEncryptedHistory(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{7}, 32)
	open := func() *Store {
		s, e := Open(dir, "slot", "MAX", key)
		if e != nil {
			t.Fatal(e)
		}
		return s
	}
	s := open()
	defer func() { s.Close() }()
	check := func(e error) {
		if e != nil {
			t.Fatal(e)
		}
	}
	call := func(op string, in M) any { v, e := s.Call(op, in); check(e); return v }
	secret := "Тайна🌱"
	chat := s.Key("1")
	check(s.Chat("1", "Ирина", 3))
	if len(call("chats", M{"query": "ирИНа"}).([]M)) != 1 {
		t.Fatal("Cyrillic contact lookup")
	}
	cur := call("changes", M{}).(M)["cursor"]
	for _, id := range []string{"a", "b", "b"} {
		check(s.Put("1", M{"id": id, "time": int64(100), "author": "Ирина", "body": secret, "_proto": "opaque-reference"}))
	}
	if call("changes", M{"since": cur}).(M)["changed"] != true {
		t.Fatal("no change")
	}
	page := call("messages", M{"key": chat, "take": 1}).([]M)
	if page[0]["id"] != "b" || page[0]["_proto"] != nil {
		t.Fatal(page)
	}
	older := call("messages", M{"key": chat, "before": page[0]["cursor"]}).([]M)
	if len(older) != 1 || older[0]["id"] != "a" {
		t.Fatal(older)
	}
	if _, e := s.Call("markRead", M{"key": chat, "lastId": "a"}); e == nil {
		t.Fatal("stale mark")
	}
	call("markRead", M{"key": chat, "lastId": "b"})
	call("saveDraft", M{"key": chat, "text": secret})
	if _, e := s.ChatID(`["MAX","other","1"]`); e == nil {
		t.Fatal("wrong slot")
	}
	checkFiles := func() {
		paths, _ := filepath.Glob(dir + "/*")
		for _, p := range paths {
			b, e := os.ReadFile(p)
			check(e)
			for _, needle := range []string{secret, "opaque-reference", "SQLite format 3"} {
				if bytes.Contains(b, []byte(needle)) {
					t.Fatal("plaintext", p)
				}
			}
		}
	}
	checkFiles()
	check(s.Close())
	checkFiles()
	if bad, e := Open(dir, "slot", "MAX", make([]byte, 32)); e == nil {
		bad.Close()
		t.Fatal("wrong key accepted")
	}
	s = open()
	if len(call("search", M{"query": "ТАЙНА"}).([]M)) != 2 {
		t.Fatal("search")
	}
	if call("draft", M{"key": chat}).(M)["text"] != secret {
		t.Fatal("draft")
	}
	check(s.Delete("1", "b"))
	check(s.Put("1", M{"id": "b", "time": 100, "body": "replay"}))
	if _, e := s.Get("1", "b"); e == nil {
		t.Fatal("replayed revoked message")
	}
	raw, _ := json.Marshal(call("chats", M{}))
	if !bytes.Contains(raw, []byte(`"unread":0`)) {
		t.Fatal(string(raw))
	}
	check(s.Clear())
	if len(call("chats", M{}).([]M)) != 0 {
		t.Fatal("clear")
	}
}

func TestWhatsAppMessagesShowOwnAuthor(t *testing.T) {
	s, err := Open(t.TempDir(), "slot", "WhatsApp", bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	const chat = "test-chat"
	if err := s.Chat(chat, "Test chat", 0); err != nil {
		t.Fatal(err)
	}
	messages := []M{
		{"id": "outgoing", "time": 1, "author": "Local account", "_own": true},
		{"id": "incoming", "time": 2, "author": "Contact", "_own": false},
		{"id": "legacy", "time": 3, "author": "Older contact"},
	}
	for _, message := range messages {
		if err := s.Put(chat, message); err != nil {
			t.Fatal(err)
		}
	}

	result, err := s.Call("messages", M{"key": s.Key(chat)})
	if err != nil {
		t.Fatal(err)
	}
	page := result.([]M)
	if len(page) != len(messages) {
		t.Fatalf("got %d messages, want %d", len(page), len(messages))
	}
	wantAuthors := map[string]string{"outgoing": "Вы", "incoming": "Contact", "legacy": "Older contact"}
	for _, message := range page {
		id := message["id"].(string)
		if message["author"] != wantAuthors[id] {
			t.Errorf("%s author = %q, want %q", id, message["author"], wantAuthors[id])
		}
		if _, ok := message["_own"]; ok {
			t.Errorf("%s exposed its private ownership flag", id)
		}
	}
	stored, err := s.Get(chat, "outgoing")
	if err != nil {
		t.Fatal(err)
	}
	if stored["author"] != "Local account" || stored["_own"] != true {
		t.Fatalf("unexpected stored author or ownership flag: %v", stored)
	}
}

func TestLocalName(t *testing.T) {
	dir := t.TempDir()
	open := func() *Store {
		s, e := Open(dir, "slot", "WhatsApp", bytes.Repeat([]byte{9}, 32))
		if e != nil {
			t.Fatal(e)
		}
		return s
	}
	s := open()
	if e := s.Chat("a@lid", "original", 4); e != nil {
		t.Fatal(e)
	}
	set := func(name string) {
		if _, e := s.Call("setLocalName", M{"key": s.Key("a@lid"), "name": name}); e != nil {
			t.Fatal(e)
		}
	}
	check := func(name string) {
		v, e := s.Call("chats", M{"query": name})
		if e != nil {
			t.Fatal(e)
		}
		rows := v.([]M)
		if len(rows) != 1 || rows[0]["title"] != name || rows[0]["unread"] != 4 {
			t.Fatal("wrong name or unread")
		}
	}
	set("Анна")
	s.Close()
	s = open()
	defer s.Close()
	if e := s.Chat("a@lid", "updated", -1); e != nil {
		t.Fatal(e)
	}
	check("Анна")
	set("")
	check("updated")
	set("Имя")
	if e := s.Clear(); e != nil {
		t.Fatal(e)
	}
	if e := s.Chat("a@lid", "new", 4); e != nil {
		t.Fatal(e)
	}
	check("new")
}

func TestMAXGroupAuthors(t *testing.T) {
	s, err := Open(t.TempDir(), "slot", "MAX", bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Chat("42", "Поездка", 0); err != nil {
		t.Fatal(err)
	}
	for _, m := range []M{
		{"id": "a", "author": "42", "body": "test", "time": 1},
		{"id": "b", "author": "Старое имя", "_sender": "42", "body": "test", "time": 1},
		{"id": "c", "author": "Вы", "_sender": "17", "body": "test", "time": 1},
	} {
		if err := s.Put("42", m); err != nil {
			t.Fatal(err)
		}
	}
	for _, op := range []string{"chats", "messages", "search"} {
		input := M{"key": s.Key("42")}
		if op == "search" {
			input = M{"query": "test"}
		}
		out, err := s.CallWithNames(op, input, func(id, fallback string) string {
			if id == "42" {
				return "Ирина"
			}
			return "Unexpected"
		})
		if err != nil {
			t.Fatal(err)
		}
		rows := out.([]M)
		if op == "chats" {
			if len(rows) != 1 || rows[0]["title"] != "Поездка" {
				t.Fatal(rows)
			}
			continue
		}
		if len(rows) != 3 {
			t.Fatal(rows)
		}
		for _, row := range rows {
			want := "Ирина"
			if row["id"] == "c" {
				want = "Вы"
			}
			if row["author"] != want || row["_sender"] != nil || (op == "search" && row["title"] != "Поездка") {
				t.Fatal(row)
			}
		}
	}
}

func TestPendingNamePreservesLabelAndUpdatesUnread(t *testing.T) {
	s, err := Open(t.TempDir(), "slot", "MAX", bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.Chat("3", "Марина", 0); err != nil {
		t.Fatal(err)
	}
	if err = s.ChatPlaceholder("3", "Участник · 1234", 5); err != nil {
		t.Fatal(err)
	}
	result, err := s.Call("chats", M{})
	if err != nil {
		t.Fatal(err)
	}
	row := result.([]M)[0]
	if row["title"] != "Марина" || row["unread"] != 5 {
		t.Fatal(row)
	}
}

func TestForwardLocalMessages(t *testing.T) {
	s, err := Open(t.TempDir(), "slot", "MAX", bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, chat := range []string{"a", "b"} {
		if err := s.Chat(chat, chat, 2); err != nil {
			t.Fatal(err)
		}
		for i, id := range []string{"first", "tie", "after"} {
			if err := s.Put(chat, M{"id": id, "time": int64(10 + i/2), "author": "A", "body": chat}); err != nil {
				t.Fatal(err)
			}
		}
	}
	in := M{"key": s.Key("a"), "localOnly": true, "take": 1, "after": M{"t": 0, "row": 0}}
	for _, want := range []string{"first", "tie", "after"} {
		result, err := s.Call("messages", in)
		if err != nil {
			t.Fatal(err)
		}
		rows := result.([]M)
		if len(rows) != 1 || rows[0]["id"] != want || rows[0]["body"] != "a" {
			t.Fatal(rows)
		}
		in["after"] = rows[0]["cursor"]
	}
	if result, err := s.Call("messages", in); err != nil || len(result.([]M)) != 0 {
		t.Fatal(result, err)
	}
	in["before"] = in["after"]
	if _, err := s.Call("messages", in); err == nil {
		t.Fatal("mixed cursors accepted")
	}
}

func TestMediaChatPreviews(t *testing.T) {
	s, err := Open(t.TempDir(), "slot", "WhatsApp", bytes.Repeat([]byte{9}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i, tc := range []struct{ body, kind, want string }{
		{"", "voice", "voice"}, {"", "audio", "audio"}, {" ", "video", "video"}, {"［Фото］", "photo", "photo"},
		{"Подпись", "photo", ""}, {"Текст", "", ""},
	} {
		id := string(rune('a' + i))
		if err := s.Put(id, M{"id": "last", "time": int64(100), "body": tc.body, "files": []M{{"kind": tc.kind}}, "_proto": "private"}); err != nil {
			t.Fatal(err)
		}
		result, err := s.Call("chats", M{"keys": []any{s.Key(id)}})
		if err != nil {
			t.Fatal(err)
		}
		row := result.([]M)[0]
		if str(row["previewKind"]) != tc.want || row["preview"] != tc.body || row["_proto"] != nil {
			t.Fatalf("bad preview for %s", tc.kind)
		}
	}
}
