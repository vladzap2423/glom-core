package maxlocal

import (
	"github.com/gorilla/websocket"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMAXLookupAndAddWithoutSending(t *testing.T) {
	var adds atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer ws.Close()
		for {
			_, p, err := ws.ReadMessage()
			if err != nil {
				return
			}
			req, err := decodeFrame(p)
			if err != nil {
				t.Error(err)
				return
			}
			resp := frame{command: 1, opcode: req.opcode, seq: req.seq, body: fields{"contact": fields{"id": 88, "firstName": "Ирина"}}}
			switch req.opcode {
			case 46:
				switch req.body["phone"] {
				case "+12025550100":
				case "+12025550101":
					resp.body = fields{"error": "rate.limit", "message": "private"}
				default:
					t.Error("unexpected phone")
					return
				}
			case 34:
				if req.body["action"] != "ADD" || identifier(req.body["contactId"]) != "88" {
					t.Error("unexpected contact mutation")
					return
				}
				adds.Add(1)
			default:
				t.Errorf("unexpected operation %d", req.opcode)
				return
			}
			raw, _ := resp.encode()
			if ws.WriteMessage(websocket.BinaryMessage, raw) != nil {
				return
			}
		}
	}))
	defer server.Close()
	c, err := newClient(t.TempDir(), "contact", make([]byte, 32), "ws"+strings.TrimPrefix(server.URL, "http"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	w, err := connectWithWake(c.ctx, c.address, c.wakeEvents)
	if err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	c.w = w
	c.ready = true
	c.session.Account = "99"
	c.ping = time.Now().Add(time.Hour)
	c.syncAt = c.ping
	c.mu.Unlock()
	call := func(op string, in fields) fields {
		t.Helper()
		out, err := c.Call(op, in)
		if err != nil {
			t.Fatal(err)
		}
		return object(out)
	}
	if f := call("lookupContact", fields{"phone": "123"}); f["error"] != "INVALID_PHONE" {
		t.Fatal(f)
	}
	if f := call("lookupContact", fields{"phone": "+12025550101"}); f["error"] != "CONTACT_LIMIT" || len(f) > 2 {
		t.Fatal(f)
	}
	input := fields{"phone": "+1 (202) 555-0100"}
	found := call("lookupContact", input)
	if found["title"] != "Ирина" || found["key"] != nil {
		t.Fatal(found)
	}
	input["contactId"] = strings.Repeat("0", 64)
	if f := call("addContact", input); f["error"] != "CONTACT_CHANGED" || adds.Load() != 0 {
		t.Fatal(f)
	}
	input["contactId"] = found["contactId"]
	input["name"] = "Сестра"
	added := call("addContact", input)
	if added["key"] != c.history.Key(identifier(99^88)) || adds.Load() != 1 {
		t.Fatal(added)
	}
	rows, err := c.Call("chats", fields{})
	if err != nil {
		t.Fatal(err)
	}
	values := rows.([]fields)
	if _, exposed := values[0]["contactPhone"]; exposed {
		t.Fatal("unexpected contact data")
	}
	early, err := c.Call("chats", fields{"contactDetails": true})
	if err != nil || early.([]fields)[0]["personal"] != true {
		t.Fatal("missing local profile", err)
	}
	c.mu.Lock()
	dialog := identifier(99 ^ 88)
	c.chats[dialog] = fields{"type": "DIALOG", "id": dialog}
	c.contacts["88"]["phone"] = "12025550100"
	c.mu.Unlock()
	detailed, err := c.Call("chats", fields{"contactDetails": true})
	if err != nil || detailed.([]fields)[0]["contactPhone"] != "12025550100" {
		t.Fatal("missing peer phone", err)
	}
	if len(values) != 1 || values[0]["title"] != "Сестра" || values[0]["lastId"] != nil {
		t.Fatal(values)
	}
}
