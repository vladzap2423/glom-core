package walocal

import (
	"context"
	"go.mau.fi/whatsmeow/types"
	"github.com/vladzap2423/pingvela-core/history"
	"github.com/vladzap2423/pingvela-core/internal/contact"
	"testing"
)

func TestWhatsAppLocalContactAndScopedIdentity(t *testing.T) {
	ctx := context.Background()
	open := func(slot string) *Client {
		s, err := history.Open(t.TempDir(), slot, source, make([]byte, 32))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return &Client{ctx: ctx, history: s}
	}
	a, b := open("one"), open("two")
	pn := types.NewJID("12025550100", types.DefaultUserServer)
	lid := types.NewJID("888555", types.HiddenUserServer)
	match := types.IsOnWhatsAppResponse{Query: "+12025550100", JID: lid, PhoneNumber: pn, IsIn: true}
	req := contact.Request{Phone: match.Query}
	preview := a.confirmContact(ctx, req, match)
	if preview["title"] != req.Phone || preview["key"] != nil {
		t.Fatal(preview)
	}
	req.Expected = str(preview["contactId"])
	req.Add = true
	req.Name = "Ирина"
	if result := b.confirmContact(ctx, req, match); result["error"] != "CONTACT_CHANGED" {
		t.Fatal(result)
	}
	if err := a.history.Chat(pn.String(), "Анна", 4); err != nil {
		t.Fatal(err)
	}
	result := a.confirmContact(ctx, req, match)
	if result["key"] != a.history.Key(pn.String()) || result["ok"] != true {
		t.Fatal(result)
	}
	rows, err := a.Call("chats", map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	list := rows.([]map[string]any)
	if len(list) != 1 || list[0]["title"] != "Ирина" || list[0]["unread"] != 4 {
		t.Fatal(list)
	}
	req.Add = false
	if changed := b.confirmContact(ctx, req, match); changed["title"] != req.Phone {
		t.Fatal(changed)
	}
	match.IsIn = false
	if miss := a.confirmContact(ctx, req, match); miss["error"] != "CONTACT_UNAVAILABLE" {
		t.Fatal(miss)
	}
	match.IsIn = true
	match.Query = "+12025550101"
	if miss := a.confirmContact(ctx, req, match); miss["error"] != "CONTACT_CHANGED" {
		t.Fatal(miss)
	}
}
