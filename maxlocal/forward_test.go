package maxlocal

import (
	"github.com/gorilla/websocket"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestForwardContentAndTarget(t *testing.T) {
	for _, id := range []string{"91000000000000001", "-91000000000000001"} {
		t.Run(id, func(t *testing.T) { testForwardID(t, id, "", "") })
	}
}
func TestForwardRejection(t *testing.T) {
	for code, want := range map[string]string{
		"bad.request": "MAX_FORWARD_FORMAT", "chat.denied": "MAX_FORWARD_DENIED", "message.not.found": "MAX_FORWARD_MISSING", "rate.limit": "MAX_LIMIT", "other": "MAX_FORWARD_REJECTED",
	} {
		t.Run(code, func(t *testing.T) { testForwardID(t, "91000000000000001", code, want) })
	}
}
func testForwardID(t *testing.T, messageID, rejection, want string) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		conn, e := u.Upgrade(w, r, nil)
		if e != nil {
			t.Error(e)
			return
		}
		defer conn.Close()
		_, raw, e := conn.ReadMessage()
		if e != nil {
			return
		}
		f, e := decodeFrame(raw)
		if e != nil {
			t.Error(e)
			return
		}
		link := object(object(f.body["message"])["link"])
		msg := object(f.body["message"])
		if _, str := link["messageId"].(string); str {
			t.Error("binary MAX link requires numeric ID")
		}
		if cid, ok := number(msg["cid"]); !ok || cid <= 0 || msg["text"] != "" || msg["elements"] == nil || msg["attaches"] == nil {
			t.Error("incomplete message")
		}
		if f.opcode != 64 || identifier(f.body["chatId"]) != "-22" || identifier(link["chatId"]) != "-11" || identifier(link["messageId"]) != messageID || link["type"] != "FORWARD" {
			t.Error("wrong forward route")
		}
		if rejection != "" {
			data, _ := (frame{seq: f.seq, opcode: 64, command: 3, body: fields{"error": rejection, "message": "private response"}}).encode()
			conn.WriteMessage(websocket.BinaryMessage, data)
			if _, _, err := conn.ReadMessage(); err == nil {
				t.Error("unexpected second request")
			}
			return
		}
		data, _ := (frame{seq: f.seq, opcode: 64, command: 1, body: fields{"chatId": -22, "message": fields{"id": 42, "sender": 1, "time": 200, "link": link}}}).encode()
		conn.WriteMessage(websocket.BinaryMessage, data)
		conn.ReadMessage()
	}))
	defer server.Close()
	c, e := newClient(t.TempDir(), "history", make([]byte, 32), "ws"+strings.TrimPrefix(server.URL, "http"))
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	c.mu.Lock()
	c.w, e = connect(c.ctx, c.address)
	if e != nil {
		c.mu.Unlock()
		t.Fatal(e)
	}
	c.session.Account = "1"
	c.ready = true
	c.ping = time.Now().Add(time.Hour)
	for _, id := range []int{-11, -22} {
		c.putChat(fields{"id": id, "type": "CHAT", "title": "fixture"})
	}
	_, e = c.putMessage("-11", fields{"id": messageID, "sender": 2, "time": 100, "text": "Комментарий", "link": fields{"type": "FORWARD", "message": fields{"text": "Оригинал", "attaches": []any{fields{"_type": "PHOTO", "baseUrl": "https://example.org/photo"}}}}})
	c.mu.Unlock()
	if e != nil {
		t.Fatal(e)
	}
	read := func(chat string) fields {
		rows, err := c.Call("messages", fields{"key": c.history.Key(chat), "localOnly": true, "take": 10})
		if err != nil || len(rows.([]fields)) != 1 {
			t.Fatalf("history: %v %v", rows, err)
		}
		return rows.([]fields)[0]
	}
	source := read("-11")
	if len(list(source["files"])) != 1 || source["forwarded"] != true || source["body"] != "Комментарий\nОригинал" {
		t.Fatal(source)
	}
	_, e = c.Call("command", fields{"key": c.history.Key("-11"), "request": fields{"op": "forward", "to": c.history.Key("-22"), "id": source["id"]}})
	if rejection != "" {
		if e == nil || e.Error() != want {
			t.Fatalf("got %v want %v", e, want)
		}
		return
	}
	if e != nil {
		t.Fatal(e)
	}
	dest := read("-22")
	if len(list(dest["files"])) != 1 || dest["forwarded"] != true || dest["body"] != source["body"] || dest["id"] != "42" {
		t.Fatal(dest)
	}
}
