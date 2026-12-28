package walocal

import (
	"bytes"
	"context"
	"testing"

	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
	"strings"
)

func TestOfflineContactNamesForOldHistory(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	key := bytes.Repeat([]byte{27}, 32)
	container, err := openSession(ctx, dir, "slot", key)
	if err != nil {
		t.Fatal(err)
	}
	device := container.NewDevice()
	own := types.NewJID("18005550000", types.DefaultUserServer)
	own.Device = 7
	device.ID = &own
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{10, 0}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err = device.Save(ctx); err != nil {
		t.Fatal(err)
	}
	if err = container.Close(); err != nil {
		t.Fatal(err)
	}
	client, err := New(dir, "slot", key)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	lid := types.NewJID("800000000001", types.HiddenUserServer)
	pn := types.NewJID("18005550001", types.DefaultUserServer)
	mapped := types.NewJID("800000000002", types.HiddenUserServer)
	mappedPN := types.NewJID("18005550002", types.DefaultUserServer)
	unknown := types.NewJID("800000000003", types.HiddenUserServer)
	group := types.NewJID("123-456", types.GroupServer)
	for _, pair := range [][2]types.JID{{lid, pn}, {mapped, mappedPN}} {
		if err = client.wa.Store.LIDs.PutLIDMapping(ctx, pair[0], pair[1]); err != nil {
			t.Fatal(err)
		}
	}
	if err = client.wa.Store.Contacts.PutContactName(ctx, pn, "Alice", "Alice Saved"); err != nil {
		t.Fatal(err)
	}
	if _, _, err = client.wa.Store.Contacts.PutPushName(ctx, pn, "Alice Push"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		jid   types.JID
		title string
	}{
		{lid, lid.User}, {mapped, mapped.User}, {unknown, unknown.User}, {group, "Study group"},
	} {
		if err = client.history.Chat(tc.jid.String(), tc.title, -1); err != nil {
			t.Fatal(err)
		}
		item := map[string]any{"id": "old", "time": int64(100), "author": tc.jid.User, "body": "needle",
			"files": []any{}, "reactions": []any{}, "_sender": tc.jid.String(), "_own": false}
		if err = client.history.Put(tc.jid.String(), item); err != nil {
			t.Fatal(err)
		}
	}
	if err = client.history.Put(lid.String(), map[string]any{"id": "own", "time": int64(101), "author": "old self",
		"body": "needle own", "files": []any{}, "reactions": []any{}, "_sender": own.ToNonAD().String(), "_own": true}); err != nil {
		t.Fatal(err)
	}

	call := func(op string, input map[string]any) []map[string]any {
		t.Helper()
		value, err := client.Call(op, input)
		if err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		rows, ok := value.([]map[string]any)
		if !ok {
			t.Fatalf("%s returned %T", op, value)
		}
		return rows
	}
	chats := call("chats", map[string]any{})
	byKey := make(map[string]map[string]any)
	for _, chat := range chats {
		k, _ := chat["key"].(string)
		byKey[k] = chat
	}
	for _, tc := range []struct {
		jid   types.JID
		title string
	}{
		{lid, "Alice Saved"}, {mapped, "+18005550002"}, {group, "Study group"},
	} {
		k := client.history.Key(tc.jid.String())
		if byKey[k] == nil || byKey[k]["title"] != tc.title {
			t.Errorf("chat %s: got %v, want title %q", k, byKey[k], tc.title)
		}
	}
	if title := byKey[client.history.Key(unknown.String())]["title"]; title == unknown.User || title == unknown.String() {
		t.Errorf("raw LID shown as title: %v", title)
	}
	found := call("chats", map[string]any{"query": "Alice Saved"})
	if len(found) != 1 || found[0]["key"] != client.history.Key(lid.String()) {
		t.Errorf("name search: %v", found)
	}
	msgs := call("messages", map[string]any{"key": client.history.Key(lid.String())})
	authors := map[string]any{}
	for _, m := range msgs {
		authors[m["id"].(string)] = m["author"]
	}
	if authors["old"] != "Alice Saved" || authors["own"] != "Вы" {
		t.Errorf("authors: %v", authors)
	}
	matches := call("search", map[string]any{"query": "needle"})
	count := 0
	for _, m := range matches {
		if m["key"] == client.history.Key(lid.String()) {
			count++
			want := "Alice Saved"
			if m["id"] == "own" {
				want = "Вы"
			}
			if m["author"] != want || m["title"] != "Alice Saved" {
				t.Errorf("search result: %v", m)
			}
		}
	}
	if count != 2 {
		t.Errorf("expected two matches for saved contact, got %d", count)
	}

	stranger := types.NewJID("800000000044", types.HiddenUserServer)
	inline := types.NewJID("800000000045", types.HiddenUserServer)
	friend := types.NewJID("800000000046", types.HiddenUserServer)
	if err = client.history.Chat(friend.String(), "Имя из переписки", -1); err != nil {
		t.Fatal(err)
	}
	for _, j := range []types.JID{stranger, inline, friend, unknown} {
		if err = client.history.Put(group.String(), map[string]any{"id": j.User, "time": int64(200), "author": j.User, "body": "example", "_sender": j.String(), "_own": false}); err != nil {
			t.Fatal(err)
		}
	}
	if err = client.storeHistorySync(ctx, client.wa, &waHistorySync.HistorySync{
		InlineContacts: []*waHistorySync.InlineContact{
			{PnJID: proto.String("18005550044@s.whatsapp.net"), LidJID: proto.String(inline.String()), FullName: proto.String("Ирина Иванова"), FirstName: proto.String("Ирина")},
			{PnJID: proto.String(pn.String()), FullName: proto.String("Old name")},
		},
		Pushnames: []*waHistorySync.Pushname{{ID: proto.String(stranger.String()), Pushname: proto.String("Максим")}},
	}); err != nil {
		t.Fatal(err)
	}
	rows := call("messages", map[string]any{"key": client.history.Key(group.String())})
	for _, m := range rows {
		authors[m["id"].(string)] = m["author"]
	}
	if authors[stranger.User] != "Максим" || authors[inline.User] != "Ирина Иванова" || authors[friend.User] != "Имя из переписки" || !strings.HasPrefix(str(authors[unknown.User]), "Участник · ") {
		t.Errorf("group names: %v", authors)
	}
	if got := client.names(true)(lid.String(), ""); got != "Alice Saved" {
		t.Errorf("lost saved contact: %s", got)
	}

	t.Run("paired histories", func(t *testing.T) {
		lk, pk := client.history.Key(lid.String()), client.history.Key(pn.String())
		for _, id := range []string{"old", "phone"} {
			if err := client.history.Put(pn.String(), map[string]any{"id": id, "time": int64(100), "body": id, "author": "Alice"}); err != nil {
				t.Fatal(err)
			}
		}
		paired := call("chats", map[string]any{"pairAddresses": true})
		keys := map[string]string{}
		for _, r := range paired {
			keys[str(r["key"])] = str(r["peerKey"])
		}
		if keys[pk] != lk || keys[lk] != pk || keys[client.history.Key(group.String())] != "" || keys[client.history.Key(unknown.String())] != "" {
			t.Fatal("wrong mapping")
		}
		for _, pair := range [][2]string{{lk, pk}, {pk, lk}} {
			in := map[string]any{"key": pair[0], "peerKey": pair[1], "localOnly": true, "take": 1}
			for _, id := range []string{"own", "phone", "old"} {
				page := call("messages", in)
				if len(page) != 1 || page[0]["id"] != id || page[0]["key"] != pair[0] {
					t.Fatalf("bad page for %s", id)
				}
				in["before"] = page[0]["cursor"]
			}
			if len(call("messages", in)) != 0 {
				t.Fatal("duplicate message across pages")
			}
		}
		if _, err := client.Call("messages", map[string]any{"key": lk, "peerKey": client.history.Key(mappedPN.String())}); err == nil {
			t.Fatal("unrelated address accepted")
		}
		if len(call("messages", map[string]any{"key": lk})) != 2 || len(call("messages", map[string]any{"key": pk})) != 2 {
			t.Fatal("original history changed")
		}
	})
}
