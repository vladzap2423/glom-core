package maxlocal

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestHistoryOnlyOnDemand(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		conn, err := u.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			req, err := decodeFrame(data)
			if err != nil {
				t.Error(err)
				return
			}
			if req.opcode != 49 || identifier(req.body["chatId"]) != "-401" {
				t.Errorf("unexpected request %d", req.opcode)
				return
			}
			calls.Add(1)
			from, _ := number(req.body["from"])
			n, _ := number(req.body["backward"])
			if n != 51 {
				t.Errorf("page size %d", n)
			}
			if from >= time.Now().Add(-time.Minute).UnixMilli() {
				from = 125
			}
			rows := []fields{}
			for i := from; i > 0 && int64(len(rows)) < n; i-- {
				rows = append(rows, fields{"id": i, "time": i, "sender": 1, "text": "page"})
			}
			raw, err := (frame{seq: req.seq, command: 1, opcode: 49, body: fields{"messages": rows}}).encode()
			if err != nil {
				t.Error(err)
				return
			}
			if conn.WriteMessage(websocket.BinaryMessage, raw) != nil {
				return
			}
		}
	}))
	defer server.Close()
	c, err := newClient(t.TempDir(), "history", make([]byte, 32), "ws"+strings.TrimPrefix(server.URL, "http"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.mu.Lock()
	c.w, err = connect(c.ctx, c.address)
	if err != nil {
		c.mu.Unlock()
		t.Fatal(err)
	}
	c.session.Account = "1"
	c.ready = true
	c.pages = make(map[string]historyPage)
	c.ping = time.Now().Add(time.Hour)
	for i := -1; i >= -401; i-- {
		c.putChat(fields{"id": i, "title": "fixture", "type": "CHAT"})
	}
	c.syncOne()
	c.mu.Unlock()
	if calls.Load() != 0 {
		t.Fatal("listing downloaded history")
	}
	key := c.history.Key("-401")
	read := func(cursor any) []fields {
		t.Helper()
		v, err := c.Call("messages", fields{"key": key, "take": 50, "before": cursor})
		if err != nil {
			t.Fatal(err)
		}
		return v.([]fields)
	}
	start := time.Now()
	if len(read(nil)) != 0 {
		t.Fatal("unexpected initial cache")
	}
	var batch []fields
	for time.Since(start) < 2*time.Second {
		batch = read(nil)
		if len(batch) == 50 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	t.Log("selected last of 401 chats, first 50 rows on loopback:", time.Since(start))
	if len(batch) != 50 || batch[0]["id"] != "125" {
		t.Fatal("missing latest page")
	}
	c.mu.Lock()
	for range 5 {
		c.syncOne()
	}
	c.mu.Unlock()
	if calls.Load() != 1 {
		t.Fatal("idle client downloaded more history")
	}
	// Simulate a disconnected client that already cached a page below a gap.
	for i := 1; i <= 50; i++ {
		if err := c.history.Put("-401", fields{"id": identifier(i), "time": i, "body": "previous"}); err != nil {
			t.Fatal(err)
		}
	}
	cursor := batch[49]["cursor"]
	older := read(cursor)
	if len(older) != 50 || older[0]["id"] != "75" || older[49]["id"] != "26" || calls.Load() != 2 {
		t.Fatal("bad second page")
	}
	read(cursor)
	if calls.Load() != 2 {
		t.Fatal("cache hit downloaded history")
	}
	last := read(older[49]["cursor"])
	if len(last) != 25 || last[24]["id"] != "1" || calls.Load() != 3 {
		t.Fatal("bad final page")
	}
	if len(read(last[24]["cursor"])) != 0 || calls.Load() != 3 {
		t.Fatal("past end")
	}
}

func TestCachedReadsWhileSocketBusy(t *testing.T) {
	c, err := newClient(t.TempDir(), "busy", make([]byte, 32), "ws://127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.putChat(fields{"id": -10, "title": "cache", "type": "CHAT"})
	if err := c.history.Put("-10", fields{"id": "1", "time": 1, "body": "cached"}); err != nil {
		t.Fatal(err)
	}
	done := make(chan bool, 1)
	go func() {
		for _, op := range []string{"chats", "messages"} {
			v, err := c.Call(op, fields{"key": c.history.Key("-10"), "take": 50})
			if err != nil || len(v.([]fields)) != 1 {
				done <- false
				return
			}
		}
		done <- true
	}()
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("cache miss")
		}
	case <-time.After(time.Second):
		t.Fatal("local read blocked on socket")
	}
}
