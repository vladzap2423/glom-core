package maxlocal

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// No messages call opens this chat. The changes subscription and sidebar must
// see incoming notifications even when history paging and sync are idle.
func TestLiveMessagesInUnopenedChat(t *testing.T) {
	peer := make(chan *websocket.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		ws, err := u.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		peer <- ws
	}))
	defer server.Close()
	c, err := newClient(t.TempDir(), "live", make([]byte, 32), "ws"+strings.TrimPrefix(server.URL, "http"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	wire, err := connectWithWake(c.ctx, c.address, c.wakeEvents)
	if err != nil {
		t.Fatal(err)
	}
	ws := <-peer
	defer ws.Close()
	c.mu.Lock()
	c.w = wire
	c.ready = true
	c.session.Account = "1"
	c.syncAt = time.Now().Add(time.Hour)
	c.ping = c.syncAt
	c.putChat(fields{"id": -77, "title": "fixture", "type": "CHAT", "newMessages": 0})
	c.mu.Unlock()

	send := func(op uint16, id int) {
		t.Helper()
		msg := fields{"id": id, "sender": 2, "time": id, "text": "fixture"}
		body := fields{"chatId": -77, "message": msg}
		if op == 67 {
			msg["chatId"] = -77
			body = msg
		}
		raw, err := (frame{opcode: op, body: body}).encode()
		if err != nil {
			t.Fatal(err)
		}
		if err = ws.WriteMessage(websocket.BinaryMessage, raw); err != nil {
			t.Fatal(err)
		}
	}
	initial, err := c.Call("changes", fields{})
	if err != nil {
		t.Fatal(err)
	}
	cursor := object(initial)["cursor"]
	check := func(id string, unread int) {
		t.Helper()
		update, err := c.Call("changes", fields{"since": cursor, "waitMs": 3000})
		if err != nil || object(update)["changed"] != true || object(update)["cursor"] == cursor {
			t.Fatalf("missing live change: %v", err)
		}
		cursor = object(update)["cursor"]
		value, err := c.Call("chats", fields{"unread": true})
		if err != nil {
			t.Fatal(err)
		}
		items := value.([]fields)
		if len(items) != 1 || items[0]["id"] != "-77" || items[0]["unread"] != unread || items[0]["lastId"] != id || items[0]["preview"] != "fixture" {
			t.Fatalf("unexpected unread list: %v", items)
		}
	}
	send(128, 101)
	check("101", 1)
	// A duplicate delivered before the next notification must not count twice.
	send(128, 101)
	send(67, 102)
	check("102", 2)
}
