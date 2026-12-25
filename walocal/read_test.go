package walocal

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
	"github.com/vladzap2423/pingvela-core/history"
)

func TestReadGroup(t *testing.T) {
	h, err := history.Open(t.TempDir(), "slot", source, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	c := &Client{history: h}
	group := types.NewJID("123-456", types.GroupServer)
	put := func(id, sender string, stamp int, unread bool) {
		if err := h.Put(group.String(), map[string]any{"id": id, "time": stamp, "_sender": sender, "_unread": unread, "_own": sender == ""}); err != nil {
			t.Fatal(err)
		}
	}
	a, b := "11@lid", "22@s.whatsapp.net"
	put("old", a, 1, false)
	put("one", a, 2, true)
	put("two", b, 3, true)
	put("three", a, 4, true)
	put("mine", "", 5, false)
	calls := map[string][]string{}
	var fail, late bool
	send := func(_ context.Context, ids []types.MessageID, _ time.Time, chat, sender types.JID, receipt ...types.ReceiptType) error {
		if chat != group || len(receipt) != 0 {
			t.Fatal("wrong receipt type or chat")
		}
		if fail {
			return errors.New("offline")
		}
		if late {
			late = false
			put("late", a, 4, true)
		}
		calls[sender.String()] = append(calls[sender.String()], ids...)
		return nil
	}
	ctx := context.Background()
	if _, err := c.sendReads(ctx, group, "three", send); err == nil || len(calls) != 0 {
		t.Fatal("stale receipt")
	}
	fail = true
	if _, err := c.sendReads(ctx, group, "mine", send); err == nil {
		t.Fatal("missed failure")
	}
	fail = false
	late = true
	if _, err := c.sendReads(ctx, group, "mine", send); err == nil {
		t.Fatal("lost late incoming message")
	}
	if !reflect.DeepEqual(calls, map[string][]string{a: {"three", "one"}, b: {"two"}}) {
		t.Fatal(calls)
	}
	if _, n, err := h.ReadTargets(group.String(), "mine"); err != nil || n != 4 {
		t.Fatal(n, err)
	}
	if _, err := c.sendReads(ctx, group, "mine", send); err != nil {
		t.Fatal(err)
	}
	if _, n, err := h.ReadTargets(group.String(), "mine"); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}
