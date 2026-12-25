package maxlocal

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestGroupReadAndConcurrentDelivery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer ws.Close()
		for i := 0; i < 2; i++ {
			_, p, err := ws.ReadMessage()
			if err != nil {
				t.Error(err)
				return
			}
			req, err := decodeFrame(p)
			if err != nil || req.opcode != 50 || identifier(req.body["messageId"]) != "-9007199254740997" || identifier(req.body["chatId"]) != "-123" || req.body["type"] != "READ_MESSAGE" {
				t.Error("wrong receipt")
				return
			}
			resp, _ := (frame{seq: req.seq, opcode: 50, command: 1, body: fields{"mark": 123, "unread": 0}}).encode()
			if i == 0 {
				// A delayed inbound sorts before the last visible message.
				event, _ := (frame{opcode: 67, body: fields{"chatId": -123, "time": 99, "sender": 3, "id": 422}}).encode()
				resp = append(event, resp...)
			}
			if err = ws.WriteMessage(websocket.BinaryMessage, resp); err != nil {
				t.Error(err)
				return
			}
		}
	}))
	defer srv.Close()
	c, err := newClient(t.TempDir(), "group", make([]byte, 32), "ws"+strings.TrimPrefix(srv.URL, "http"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	w, err := connectWithWake(c.ctx, c.address, c.wakeEvents)
	if err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	c.ready = true
	c.session.Account = "1"
	c.w = w
	c.ping = time.Now().Add(time.Hour)
	c.syncAt = c.ping
	c.putChat(fields{"id": -123, "type": "CHAT", "newMessages": 1, "lastMessage": fields{"time": 100, "id": int64(-9007199254740997), "sender": 2}})
	c.mu.Unlock()
	read := fields{"key": c.history.Key("-123"), "lastId": "-9007199254740997", "remote": true}
	if _, err = c.Call("markRead", read); err == nil || err.Error() != "CHANGED_CHAT" {
		t.Fatalf("expected changed chat, got %v", err)
	}
	assertUnread(t, c, 2)
	if _, err = c.Call("markRead", read); err != nil {
		t.Fatal(err)
	}
	assertUnread(t, c, 0)
}

func TestReadFailureRedactsDetails(t *testing.T) {
	for in, want := range map[error]string{wireClosed: "MAX_READ_CONNECTION", wireDecode: "MAX_READ_RESPONSE", apiError{"rate.limit:secret"}: "MAX_READ_LIMIT", apiError{"denied:secret"}: "MAX_READ_REJECTED"} {
		if readFailure(in).Error() != want {
			t.Error(want)
		}
	}
}
