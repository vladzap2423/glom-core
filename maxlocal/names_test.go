package maxlocal

import "testing"

func TestNamesAfterHistory(t *testing.T) {
	c, err := newClient(t.TempDir(), "names", make([]byte, 32), "ws://localhost")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.session.Account = "99"
	c.putChat(fields{"id": 99 ^ 88, "type": "DIALOG", "newMessages": 3})
	c.putChat(fields{"id": -5, "type": "CHAT", "title": "Команда", "participants": fields{"88": 0}})
	if err := c.history.Put("-5", fields{"id": "7", "time": 1, "author": "88", "body": "тест"}); err != nil {
		t.Fatal(err)
	}
	if len(c.missingNames) != 1 {
		t.Fatal("missing dialog lookup")
	}
	c.ingestContacts(fields{"contactInfos": []any{fields{"contact": fields{"id": 88, "names": []any{
		fields{"type": "ONEME", "name": "Профиль"}, fields{"type": "LOCAL", "firstName": "Анна", "lastName": "К."},
	}}}}})
	c.event(frame{opcode: 131, body: fields{"contact": fields{"id": 88, "baseUrl": "photo"}}})
	if len(c.missingNames) != 0 || c.resolveAuthor("99", "") != "Вы" {
		t.Fatal("lookup state")
	}
	rows, err := c.history.Call("chats", fields{})
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]string{}
	for _, row := range rows.([]fields) {
		names[text(row["id"])] = text(row["title"])
	}
	if names["-5"] != "Команда" || names[identifier(99^88)] != "Анна К." {
		t.Fatal(names)
	}
	results, err := c.history.CallWithNames("messages", fields{"key": c.history.Key("-5")}, c.resolveAuthor)
	if err != nil || results.([]fields)[0]["author"] != "Анна К." {
		t.Fatal(results, err)
	}
}

func TestAvatarReflectsContactChangeAndKeepsGroupSeparate(t *testing.T) {
	c := &Client{session: session{Account: "99"}, contacts: map[string]fields{}}
	dialog := fields{"id": 99 ^ 88, "type": "DIALOG", "baseIconUrl": "olderSnapshot"}
	group := fields{"id": -5, "type": "CHAT", "participants": fields{"88": 0}}
	c.putContact(fields{"id": 88, "baseUrl": "first"})
	if c.avatarSource(dialog) != "first" {
		t.Fatal("missing dialog photo")
	}
	c.event(frame{opcode: 131, body: fields{"contact": fields{"id": 88, "baseUrl": "second"}}})
	if c.avatarSource(dialog) != "second" {
		t.Fatal("contact photo did not update")
	}
	if c.avatarSource(group) != "" {
		t.Fatal("unexpected member photo")
	}
	group["baseIconUrl"] = "team"
	if c.avatarSource(group) != "team" {
		t.Fatal("group photo lost")
	}
}
