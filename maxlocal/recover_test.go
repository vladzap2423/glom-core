package maxlocal

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/websocket"
)

func TestLoginRecoversFromClosedConnection(t *testing.T) {
	testLoginRecovery(t, false)
}

func TestLoginDoesNotRetryServerRejection(t *testing.T) {
	testLoginRecovery(t, true)
}

func testLoginRecovery(t *testing.T, reject bool) {
	t.Helper()
	const token = "fixture-token"
	type attempt struct {
		device     string
		token      string
		chatsCount int64
	}
	var mu sync.Mutex
	var attempts []attempt
	var connections int
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == origin }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		mu.Lock()
		connections++
		connection := connections
		mu.Unlock()

		read := func(opcode uint16) (frame, bool) {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				t.Errorf("connection %d: read opcode %d: %v", connection, opcode, err)
				return frame{}, false
			}
			request, err := decodeFrame(raw)
			if err != nil || request.opcode != opcode {
				t.Errorf("connection %d: got opcode %d, want %d, decode error %v",
					connection, request.opcode, opcode, err)
				return frame{}, false
			}
			return request, true
		}
		reply := func(request frame, command byte, body fields) bool {
			response := frame{command: command, seq: request.seq, opcode: request.opcode, body: body}
			raw, err := response.encode()
			if err == nil {
				err = conn.WriteMessage(websocket.BinaryMessage, raw)
			}
			if err != nil {
				t.Errorf("connection %d: reply to opcode %d: %v", connection, request.opcode, err)
			}
			return err == nil
		}

		handshake, ok := read(6)
		if !ok || !reply(handshake, 1, fields{}) {
			return
		}
		login, ok := read(19)
		if !ok {
			return
		}
		count, _ := number(login.body["chatsCount"])
		mu.Lock()
		attempts = append(attempts, attempt{text(handshake.body["deviceId"]), text(login.body["token"]), count})
		mu.Unlock()

		switch {
		case reject:
			if !reply(login, 3, fields{"error": "FAIL_LOGIN_TOKEN"}) {
				return
			}
		case connection > 1:
			if !reply(login, 1, fields{"profile": fields{"contact": fields{"id": 99}}}) {
				return
			}
		default:
			// Close before writing a LOGIN response.
			return
		}
		// Keep the socket open until the client has handled the response.
		if _, _, err := conn.ReadMessage(); err == nil {
			t.Errorf("connection %d sent an unexpected request after LOGIN", connection)
		}
	}))
	defer server.Close()

	c, err := newClient(t.TempDir(), "recover-fixture", make([]byte, 32),
		"ws"+strings.TrimPrefix(server.URL, "http"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.handshake(); err != nil {
		t.Fatal(err)
	}
	err = c.login(token)

	mu.Lock()
	defer mu.Unlock()
	wantAttempts := 2
	if reject {
		wantAttempts = 1
	}
	if len(attempts) != wantAttempts || connections != wantAttempts {
		t.Errorf("got %d login attempts on %d connections, want %d attempts and connections",
			len(attempts), connections, wantAttempts)
	}
	for i, got := range attempts {
		if got.token != token || got.device == "" || got.device != c.session.Device || got.chatsCount <= 0 {
			t.Errorf("attempt %d did not use the expected token, device and chat count", i+1)
		}
	}
	if len(attempts) == 2 && attempts[1].chatsCount >= attempts[0].chatsCount {
		t.Errorf("retry requested %d chats after requesting %d", attempts[1].chatsCount, attempts[0].chatsCount)
	}
	if reject {
		var apiErr apiError
		if !errors.As(err, &apiErr) || !strings.Contains(apiErr.code, "FAIL_LOGIN_TOKEN") {
			t.Errorf("expected server rejection, got %v", err)
		}
		if c.ready || c.session.Token != "" {
			t.Error("rejected login persisted a session")
		}
	} else if err != nil || !c.ready || c.session.Token != token || c.session.Account != "99" {
		t.Errorf("retry did not establish the fixture session: %v", err)
	}
}
