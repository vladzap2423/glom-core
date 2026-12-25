package maxlocal

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestBackgroundFailureKeepsSession(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		ws, err := u.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer ws.Close()
		var late []byte
		for _, op := range []uint16{49, 32, 1} {
			_, data, err := ws.ReadMessage()
			if err != nil {
				t.Error(err)
				return
			}
			req, err := decodeFrame(data)
			if err != nil || req.opcode != op {
				t.Error("wrong operation")
				return
			}
			reply, _ := (frame{seq: req.seq, command: 1, opcode: op, body: fields{"ok": true}}).encode()
			switch op {
			case 49:
				reply[10] = 0xc1
			case 32:
				late = reply
				continue
			case 1:
				event, _ := (frame{command: 2, opcode: 128, body: fields{"chatId": 7}}).encode()
				reply = append(append(late, event...), reply...)
			}
			if err = ws.WriteMessage(websocket.BinaryMessage, reply); err != nil {
				t.Error(err)
				return
			}
		}
	}))
	defer server.Close()
	ctx := context.Background()
	w, err := connect(ctx, "ws"+strings.TrimPrefix(server.URL, "http"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.conn.Close()
	if _, err = w.invoke(ctx, 49, fields{}); err != wireDecode {
		t.Fatalf("bad history: %v", err)
	}
	if _, err = w.request(ctx, 32, fields{}, 20*time.Millisecond); err != wireTimeout {
		t.Fatalf("late names: %v", err)
	}
	if result, err := w.invoke(ctx, 1, fields{}); err != nil || !flag(result["ok"]) {
		t.Fatalf("lost ping: %v", err)
	}
	if len(w.events) != 1 || (<-w.events).opcode != 128 {
		t.Fatal("lost live event")
	}
}

func TestOptionalMetadataInSync(t *testing.T) {
	for _, op := range []uint16{32, 48, 49, 53} {
		key := "chats"
		if op == 32 {
			key = "contacts"
		}
		if op == 49 {
			key = "messages"
		}
		data, err := (frame{seq: 1, command: 1, opcode: op, body: fields{key: []fields{{"id": 7}}, "optional": map[bool]int{true: 2}}}).encode()
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeFrame(data)
		if err != nil || len(list(got.body[key])) != 1 {
			t.Fatalf("op %d: %v", op, err)
		}
		bad, _ := (frame{seq: 1, command: 1, opcode: op, body: fields{key: map[bool]int{false: 1}}}).encode()
		if _, err = decodeFrame(bad); err == nil {
			t.Fatal("invalid required collection treated as empty")
		}
	}
}

func TestHeartbeatRequiresTwoConsecutiveTimeouts(t *testing.T) {
	now := time.Now()
	c := Client{ready: true, session: session{Token: "fixture"}, onlineSince: now}
	if c.acceptHeartbeat(now, wireTimeout) || !c.ready || !c.pingMissed || !c.ping.Equal(now.Add(2*time.Second)) {
		t.Fatal("closed after a single timeout")
	}
	if !c.acceptHeartbeat(now, nil) || c.pingMissed || !c.pingConfirmed {
		t.Fatal("did not recover")
	}
	c.acceptHeartbeat(now, wireTimeout)
	c.acceptHeartbeat(now, wireTimeout)
	if c.ready || c.retry.IsZero() {
		t.Fatal("failed to schedule reconnect")
	}
}

func TestSyncIntegerWidths(t *testing.T) {
	data, err := (frame{opcode: 49, body: fields{"backward": int64(51)}}).encode()
	if err != nil || len(data) != 21 || data[20] != 51 {
		t.Fatal("history limit is not compact")
	}
	data, err = (frame{opcode: 50, body: fields{"chatId": int64(-404), "messageId": int64(9007199254740997)}}).encode()
	if err != nil {
		t.Fatal(err)
	}
	f, err := decodeFrame(data)
	if err != nil || identifier(f.body["chatId"]) != "-404" || identifier(f.body["messageId"]) != "9007199254740997" {
		t.Fatal("receipt lost integer precision")
	}
}
