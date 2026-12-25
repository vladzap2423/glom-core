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

func TestPreloadLimitAndPriority(t *testing.T) {
	var q preloadQueue
	for i := 1; i <= 401; i++ {
		q.offer(fields{"id": i, "lastEventTime": i})
	}
	q.offer(fields{"id": 1, "lastEventTime": 1, "newMessages": 2})
	q.offer(fields{"id": 1, "lastEventTime": 1, "newMessages": 2})
	if len(q.recent) != preloadLimit || q.recent[0].id != "1" || q.recent[1].id != "401" {
		t.Fatal(q)
	}
	q.attempted = preloadLimit - 1
	q.offer(fields{"id": 2, "lastEventTime": 2, "newMessages": 1})
	if len(q.recent) != 1 || q.recent[0].id != "2" {
		t.Fatal(q)
	}
}

func TestPreloadAndLiveDelivery(t *testing.T)     { exerciseHistoryLoad(t, false) }
func TestRetryOpenChatAfterCooldown(t *testing.T) { exerciseHistoryLoad(t, true) }
func exerciseHistoryLoad(t *testing.T, retry bool) {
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
			from, _ := number(req.body["from"])
			if req.opcode != 49 || identifier(req.body["chatId"]) != "-8" || from < time.Now().Add(-time.Minute).UnixMilli() || from > time.Now().UnixMilli() || calls.Add(1) != 1 {
				t.Error("unexpected background request")
				return
			}
			msg := fields{"id": 51, "chatId": -8, "time": 51, "sender": 2, "text": "live"}
			event, _ := (frame{opcode: 67, body: msg}).encode()
			history := []fields{msg}
			for i := 50; i > 0; i-- {
				history = append(history, fields{"id": i, "time": i, "sender": 1, "text": "cached"})
			}
			reply, _ := (frame{command: 1, seq: req.seq, opcode: 49, body: fields{"messages": history}}).encode()
			if err = conn.WriteMessage(websocket.BinaryMessage, append(event, reply...)); err != nil {
				t.Error(err)
				return
			}
		}
	}))
	defer server.Close()
	c, err := newClient(t.TempDir(), "preload", make([]byte, 32), "ws"+strings.TrimPrefix(server.URL, "http"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	w, err := connectWithWake(c.ctx, c.address, c.wakeEvents)
	if err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.w = w
	c.ready = true
	c.session.Account = "1"
	c.pages = make(map[string]historyPage)
	c.ping = time.Now().Add(time.Hour)
	c.contacts["2"] = fields{"names": []any{fields{"name": "Guest"}}}
	chat := fields{"id": -8, "title": "fixture", "type": "CHAT", "newMessages": 3}
	c.putChat(chat)
	if retry {
		c.activeChat = "-8"
		c.pages["-8"] = historyPage{retry: time.Now().Add(time.Second), autoRetry: true}
		c.tick()
		if calls.Load() != 0 {
			t.Fatal("retried early")
		}
		c.syncAt = time.Time{}
		c.pages["-8"] = historyPage{retry: time.Now().Add(-time.Second), autoRetry: true}
		c.tick()
		if !c.pages["-8"].loaded || c.pages["-8"].autoRetry {
			t.Fatal("did not recover")
		}
	} else {
		c.preload.offer(chat)
		c.syncOne()
	}
	c.preload.offer(chat)
	c.syncOne()
	if calls.Load() != 1 || (!retry && c.activeChat != "") {
		t.Fatal("preload opened or refetched chat")
	}
	rows, err := c.history.Call("chats", fields{})
	if err != nil || rows.([]fields)[0]["unread"] != 4 {
		t.Fatalf("unread count: %v %v", rows, err)
	}
	cached, err := c.messages(fields{"key": c.history.Key("-8"), "take": 50})
	if err != nil || len(cached.([]fields)) != 50 || len(c.wakeHistory) != 0 {
		t.Fatal("warm open missed cache")
	}
}

func TestCooldownDoesNotConsumePreloadOrBlockSelection(t *testing.T) {
	now := time.Now()
	c := Client{wakeHistory: make(chan struct{}, 1)}
	c.preload.next = now.Add(time.Minute)
	c.preload.offer(fields{"id": -5, "newMessages": 2})
	if c.preloadOne(now) || len(c.preload.recent) != 1 || c.preload.attempted != 0 {
		t.Fatal("preload not deferred")
	}
	c.scheduleLatest("-5")
	if c.activeChat != "-5" || len(c.wakeHistory) != 1 {
		t.Fatal("interactive read blocked")
	}
}
