package walocal

import (
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
	"github.com/vladzap2423/pingvela-core/history"
	"testing"
	"time"
)

func TestReceiptLifecycle(t *testing.T) {
	h, err := history.Open(t.TempDir(), "slot", source, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	own := types.NewJID("1", types.DefaultUserServer)
	c := &Client{history: h, ctx: t.Context(), own: own}
	peer := types.NewJID("2", types.DefaultUserServer)
	group := types.NewJID("123-456", types.GroupServer)
	receipt := func(chat, sender types.JID, kind types.ReceiptType, ids ...types.MessageID) {
		t.Helper()
		if !c.onEvent(nil, &events.Receipt{MessageSource: types.MessageSource{Chat: chat, Sender: sender}, Type: kind, MessageIDs: ids}) {
			t.Fatal("receipt failed")
		}
	}
	put := func(chat, sender types.JID, id string, status waWeb.WebMessageInfo_Status) {
		t.Helper()
		msg := &events.Message{Info: types.MessageInfo{MessageSource: types.MessageSource{Chat: chat, Sender: sender, IsFromMe: sender == own}, ID: id, Timestamp: time.Unix(100, 0)}, Message: &waE2E.Message{Conversation: proto.String("fixture")}, SourceWebMsg: &waWeb.WebMessageInfo{Status: status.Enum()}}
		if err := c.storeMessage(msg, false); err != nil {
			t.Fatal(err)
		}
	}
	check := func(chat types.JID, want map[string]any) {
		t.Helper()
		res, err := h.Call("messages", map[string]any{"key": h.Key(chat.String())})
		if err != nil {
			t.Fatal(err)
		}
		rows := res.([]map[string]any)
		if len(rows) != len(want) {
			t.Fatalf("got %d messages, want %d", len(rows), len(want))
		}
		for _, row := range rows {
			id := row["id"].(string)
			if state, ok := want[id]; !ok || row["delivery"] != state {
				t.Fatalf("%s status %v want %v", id, row["delivery"], state)
			}
		}
	}
	put(peer, own, "a", waWeb.WebMessageInfo_SERVER_ACK)
	put(peer, peer, "incoming", waWeb.WebMessageInfo_READ)
	receipt(peer, own, types.ReceiptTypeRead, "a")
	check(peer, map[string]any{"a": "accepted", "incoming": nil})
	receipt(peer, peer, types.ReceiptTypeDelivered, "a", "incoming")
	check(peer, map[string]any{"a": "delivered", "incoming": nil})
	receipt(peer, peer, types.ReceiptTypeRead, "a", "b")
	receipt(peer, peer, types.ReceiptTypeDelivered, "a", "b")
	put(peer, own, "a", waWeb.WebMessageInfo_SERVER_ACK)
	check(peer, map[string]any{"a": "read", "incoming": nil})
	put(group, own, "b", waWeb.WebMessageInfo_SERVER_ACK)
	check(group, map[string]any{"b": "accepted"})
	receipt(group, peer, types.ReceiptTypeDelivered, "b")
	check(group, map[string]any{"b": "delivered_some"})
	receipt(group, peer, types.ReceiptTypePlayed, "b")
	check(group, map[string]any{"b": "read_some"})
	put(peer, own, "b", waWeb.WebMessageInfo_SERVER_ACK)
	put(peer, own, "c", waWeb.WebMessageInfo_PLAYED)
	check(peer, map[string]any{"a": "read", "b": "read", "c": "read", "incoming": nil})
}

func TestOlderPagePreservesUnread(t *testing.T) {
	h, err := history.Open(t.TempDir(), "slot", source, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	c := &Client{history: h, ctx: t.Context()}
	id := "123-456@g.us"
	if err := h.Chat(id, "group", 3); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []waHistorySync.HistorySync_HistorySyncType{waHistorySync.HistorySync_ON_DEMAND, waHistorySync.HistorySync_RECENT_CONVERSATIONS_ON_DEMAND, waHistorySync.HistorySync_RECENT} {
		conv := &waHistorySync.Conversation{ID: proto.String(id)}
		if kind != waHistorySync.HistorySync_RECENT {
			conv.UnreadCount = proto.Uint32(0)
		}
		if err := c.storeHistorySync(c.ctx, nil, &waHistorySync.HistorySync{SyncType: kind.Enum(), Conversations: []*waHistorySync.Conversation{conv}}); err != nil {
			t.Fatal(err)
		}
		res, err := h.Call("chats", map[string]any{})
		if err != nil {
			t.Fatal(err)
		}
		if n := res.([]map[string]any)[0]["unread"]; n != 3 {
			t.Fatalf("%v reset unread to %v", kind, n)
		}
	}
}
