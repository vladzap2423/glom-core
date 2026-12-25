package maxlocal

import (
	"context"
	"github.com/gorilla/websocket"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Interleaved notifications and stale replies must not displace LOGIN,
// including when the peer disconnects immediately after writing it.
func TestLoginMixedPacketsAndClose(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		u := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		conn, err := u.Upgrade(rw, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_, data, err := conn.ReadMessage()
		if err != nil {
			t.Error(err)
			return
		}
		request, err := decodeFrame(data)
		if err != nil {
			t.Error(err)
			return
		}
		var packets []byte
		add := func(f frame) {
			data, e := f.encode()
			if e != nil {
				t.Error(e)
				return
			}
			packets = append(packets, data...)
		}
		for i := range 320 {
			add(frame{command: 2, seq: uint16(i), opcode: 150, body: fields{}})
		}
		add(frame{command: 1, seq: request.seq - 1, opcode: 19, body: fields{"error": "stale"}})
		add(frame{command: 2, seq: request.seq, opcode: 128, body: fields{"chatId": 123}})
		add(frame{command: 1, seq: request.seq, opcode: 19, body: fields{"profile": fields{"contact": fields{"id": 99}}}})
		if err = conn.WriteMessage(websocket.BinaryMessage, packets); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	ctx := context.Background()
	w, err := connect(ctx, "ws"+strings.TrimPrefix(server.URL, "http"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.conn.Close()
	profile, err := w.invoke(ctx, 19, fields{"token": "test"})
	if err != nil {
		t.Fatal(err)
	}
	if id, err := profileID(profile); err != nil || id != "99" {
		t.Fatal("did not receive expected profile")
	}
	select {
	case event := <-w.events:
		if event.opcode != 128 || identifier(event.body["chatId"]) != "123" {
			t.Fatal("wrong event")
		}
	default:
		t.Fatal("lost chat event")
	}
}

func TestSessionTransportFailureCodes(t *testing.T) {
	for _, f := range []wireFailure{wireClosed, wireWrite, wireTimeout, wireFrame, wireLarge, wireDecode, wirePacked, wireQueue, wireMismatch} {
		code := sessionFailureCode(&loginError{"LOGIN", f})
		if code != "MAX_LOGIN_"+string(f) {
			t.Fatalf("failure masked: %s", code)
		}
		c := Client{}
		if text(c.passwordFailure(code)["note"]) == "" {
			t.Fatal("missing user explanation")
		}
	}
}

func TestMalformedNotificationDoesNotCancelLogin(t *testing.T) {
	w := wire{events: make(chan frame, 1), frames: make(chan frame, 1)}
	w.pending.Store(2)
	event := []byte{10, 2, 0, 1, 0, 128, 0, 0, 0, 1, 0xc1}
	reply, err := (frame{seq: 1, command: 1, opcode: 19, body: fields{"profile": fields{"contact": fields{"id": 99}}}}).encode()
	if err != nil {
		t.Fatal(err)
	}
	if reason := w.route(append(event, reply...)); reason != "" {
		t.Fatal(reason)
	}
	if len(w.frames) != 1 || !w.missed.Load() {
		t.Fatal("lost reply or resync")
	}
	if id, err := profileID((<-w.frames).body); err != nil || id != "99" {
		t.Fatal("bad profile")
	}
}

func TestWrappedMessageKey(t *testing.T) {
	// messages = { Ext(1, -8): [42] }
	body := []byte{0x81, 0xa8, 'm', 'e', 's', 's', 'a', 'g', 'e', 's', 0x81, 0xd4, 1, 0xf8, 0x91, 42}
	got, err := decodeFrame(loginFrameWithPayload(0, body))
	if err != nil {
		t.Fatal(err)
	}
	if len(list(object(got.body["messages"])["-8"])) != 1 {
		t.Fatal("lost history under wrapped key")
	}
}
