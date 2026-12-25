package maxlocal

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"github.com/vladzap2423/pingvela-core/core"
	"github.com/vladzap2423/pingvela-core/history"
	"github.com/vladzap2423/pingvela-core/internal/voice"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func waitFor(t *testing.T, client *Client, accept func(fields) bool) fields {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		state, err := client.Call("auth", fields{"op": "poll"})
		if err != nil {
			t.Fatal(err)
		}
		if accept(object(state)) {
			return object(state)
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("MAX state was not reached")
	return nil
}

func TestWebSocketLoginHistoryAndSend(t *testing.T) {
	t.Run("legacy", func(t *testing.T) { exerciseMAX(t, false) })
	t.Run("stream", func(t *testing.T) { exerciseMAX(t, true) })
}

func exerciseMAX(t *testing.T, stream bool) {
	var mutex sync.Mutex
	var qrRequests, logins, sends, marks int
	var changedProfile bool
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == origin }}
	historyItem := fields{"id": int64(910000000000001), "chatId": int64(-123), "sender": int64(88), "time": int64(400), "text": "Hello"}
	chat := fields{"id": int64(-123), "title": "Test chat", "newMessages": 1, "lastMessage": historyItem}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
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
			request, err := decodeFrame(data)
			if err != nil {
				t.Error(err)
				return
			}
			response := frame{command: 1, seq: request.seq, opcode: request.opcode, body: fields{}}
			switch request.opcode {
			case 6:
				if request.body["deviceId"] == "" || object(request.body["userAgent"])["deviceType"] != "WEB" {
					t.Error("Missing MAX web handshake")
				}
			case 288:
				mutex.Lock()
				qrRequests++
				mutex.Unlock()
				response.body = fields{"qrLink": "https://max.ru/test-login", "trackId": "test-track", "expiresAt": time.Now().Add(time.Minute).UnixMilli(), "pollingInterval": 1000}
			case 289:
				if request.body["trackId"] != "test-track" {
					t.Error("Unexpected track")
				}
				response.body = fields{"status": fields{"loginAvailable": true}}
			case 291:
				response.body = fields{"tokenAttrs": fields{"LOGIN": fields{"token": "mock-secret-session-token"}}}
			case 19:
				mutex.Lock()
				logins++
				account := int64(99)
				if changedProfile {
					account = 100
				}
				mutex.Unlock()
				if request.body["token"] != "mock-secret-session-token" {
					t.Error("Unexpected session token")
				}
				response.body = fields{"profile": fields{"contact": fields{"id": account}}, "chats": []fields{chat}}
			case 32:
				ids := list(request.body["contactIds"])
				if len(ids) != 1 || identifier(ids[0]) != "88" {
					t.Error("wrong group author lookup")
				}
				response.body = fields{"contacts": []fields{{"id": 88, "names": []fields{{"name": "Guest"}}}}}
			case 49:
				items := []fields{historyItem}
				mutex.Lock()
				if logins >= 2 {
					items = append(items, fields{"id": int64(910000000000022), "chatId": int64(-123),
						"sender": int64(88), "time": int64(920), "text": "Recovered during reconnect"})
				}
				mutex.Unlock()
				response.body = fields{"messages": items}
			case 50:
				mutex.Lock()
				marks++
				if marks <= 2 {
					if marks == 1 {
						response.command = 3
					}
					response.body = fields{"error": "read.denied"}
				}
				mutex.Unlock()
				if identifier(request.body["messageId"]) != "910000000000009" {
					t.Error("Stale mark target")
				}
			case 82:
				voice := identifier(request.body["type"]) == "2"
				if voice && identifier(request.body["uploaderType"]) != "1" {
					t.Error("Invalid voice uploader")
				}
				videoID := int64(451)
				if voice {
					videoID = 452
				}
				response.body = fields{"info": []fields{{"videoId": videoID, "token": "mock-upload-token", "url": "https://cdn.max.ru/upload"}}}
			case 64:
				mutex.Lock()
				sends++
				counter := sends
				mutex.Unlock()
				if cid, _ := number(request.body["chatId"]); cid != -123 {
					t.Error("Wrong send target")
				}
				msg := object(request.body["message"])
				if counter == 1 {
					if msg["text"] != "Hello back" || identifier(object(msg["link"])["messageId"]) != "910000000000001" {
						t.Error("Invalid send contents")
					}
				} else if counter == 4 {
					if msg["text"] != "Queued while offline" || identifier(object(msg["link"])["messageId"]) != "910000000000001" {
						t.Error("wrong queued reply")
					}
				} else {
					attachments := list(msg["attaches"])
					if len(attachments) != 1 {
						t.Error("Missing attachment")
					} else {
						attachment := object(attachments[0])
						if counter == 2 && (attachment["_type"] != "VIDEO" || identifier(attachment["videoId"]) != "451") {
							t.Error("Invalid video attachment")
						}
						if counter == 3 && (attachment["_type"] != "AUDIO" || identifier(attachment["duration"]) != "1250" ||
							len(attachment["wave"].([]byte)) != 80 || attachment["videoId"] != nil) {
							t.Error("Invalid voice attachment")
						}
					}
				}
				response.body = fields{"chatId": int64(-123), "message": fields{"id": int64(910000000000008 + counter), "sender": int64(99), "time": int64(700 + counter), "text": msg["text"]}}
			case 1, 53:
			default:
				t.Errorf("Unexpected MAX opcode %d", request.opcode)
			}
			packet, _ := response.encode()
			if err := conn.WriteMessage(websocket.BinaryMessage, packet); err != nil {
				return
			}
			if request.opcode == 82 && identifier(request.body["type"]) == "0" {
				event := frame{opcode: 136, body: fields{"videoId": int64(451)}}
				packet, _ = event.encode()
				if err := conn.WriteMessage(websocket.BinaryMessage, packet); err != nil {
					return
				}
			}
		}
	}))
	defer srv.Close()
	address := "ws" + strings.TrimPrefix(srv.URL, "http")
	dir := t.TempDir()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	client, err := newClient(dir, "slot", key, address)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.Call("auth", fields{"op": "begin"}); err != nil {
		t.Fatal(err)
	}
	state := waitFor(t, client, func(state fields) bool { return text(state["qr"]) != "" })
	qr := strings.TrimPrefix(text(state["qr"]), "data:image/png;base64,")
	if bytes, err := base64.StdEncoding.DecodeString(qr); err != nil || len(bytes) < 100 {
		t.Fatal("Missing PNG QR")
	}
	waitFor(t, client, func(state fields) bool { return state["step"] == "ready" })
	chatKey := client.history.Key("-123")
	waitFor(t, client, func(fields) bool {
		result, err := client.Call("messages", map[string]any{"key": chatKey})
		rows, _ := result.([]map[string]any)
		return err == nil && len(rows) == 1 && rows[0]["author"] == "Guest"
	})
	messages, err := client.Call("messages", fields{"key": chatKey})
	if err != nil || len(messages.([]fields)) != 1 {
		t.Fatalf("Initial history unavailable: %v %v", messages, err)
	}
	client.mu.Lock()
	_, putErr := client.putMessage("-123", fields{"id": int64(910000000000001), "sender": int64(99), "time": int64(500),
		"attaches": []any{fields{"_type": "PHOTO", "baseUrl": "https://cdn.max.ru/photo"}}})
	client.mediaHTTP = &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		if req.URL.String() != "https://cdn.max.ru/photo" || req.Method != http.MethodGet {
			t.Errorf("Unexpected attachment request: %s %s", req.Method, req.URL)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("photo"))}, nil
	})}
	client.mu.Unlock()
	if putErr != nil {
		t.Fatal(putErr)
	}
	downloadInput := fields{"key": chatKey, "id": "910000000000001"}
	if stream {
		checkStreamDownload(t, client, downloadInput)
	}
	if value, err := client.Call("download", downloadInput); err != nil || object(value)["base64"] != "cGhvdG8=" {
		t.Fatalf("Attachment download: %v %v", value, err)
	}
	client.mu.Lock()
	client.ready = false
	client.mediaHTTP = &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		t.Error("Offline cached media should not use the network")
		return nil, errors.New("offline")
	})}
	client.mu.Unlock()
	value, downloadErr := client.Call("download", downloadInput)
	client.mu.Lock()
	client.ready = true
	client.mu.Unlock()
	if downloadErr != nil || object(value)["base64"] != "cGhvdG8=" {
		t.Fatalf("Offline attachment download: %v %v", value, downloadErr)
	}

	result, err := client.Call("send", fields{"key": chatKey, "text": "Hello back", "reply": "910000000000001"})
	if err != nil || object(result)["id"] != "910000000000009" || object(result)["receipt"] != "accepted" {
		t.Fatalf("Missing receipt: %v %v", result, err)
	}
	read := fields{"key": chatKey, "lastId": "910000000000009", "remote": true}
	if _, err := client.Call("markRead", fields{"key": chatKey, "lastId": "910000000000001", "remote": true}); err == nil {
		t.Fatal("Stale read marker was accepted")
	}
	if _, err := client.Call("markRead", read); err == nil {
		t.Fatal("Denied read marker was accepted")
	}
	assertUnread(t, client, 1)
	if _, err := client.Call("markRead", read); err == nil {
		t.Fatal("body rejection accepted")
	}
	assertUnread(t, client, 1)
	if _, err := client.Call("markRead", read); err != nil {
		t.Fatal(err)
	}
	assertUnread(t, client, 0)

	client.mu.Lock()
	client.mediaHTTP = &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		if req.URL.String() != "https://cdn.max.ru/upload" || req.Method != http.MethodPost ||
			!strings.HasPrefix(req.Header.Get("Content-Range"), "bytes 0-") {
			t.Error("Invalid upload request")
		}
		raw, err := io.ReadAll(req.Body)
		if err != nil || req.ContentLength != int64(len(raw)) || (!mp4(raw) && !core.OggOpusHeader(raw)) {
			t.Error("Wrong upload content")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(""))}, nil
	})}
	client.mu.Unlock()
	video := []byte("\x00\x00\x00\x10ftypmp42\x00\x00\x00\x00")
	audio, err := voice.Encode(make([]byte, 120000))
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		name, kind string
		data       []byte
	}{
		{"loop.mp4", "video", video}, {"voice.ogg", "voice", audio},
	} {
		upload := fields{"key": chatKey, "name": item.name, "kind": item.kind, "duration": 1.25,
			"base64": base64.StdEncoding.EncodeToString(item.data)}
		if stream {
			delete(upload, "base64")
			src := openStreamFixture(t)
			if _, err := src.Write(item.data); err != nil {
				t.Fatal(err)
			}
			value, err := client.UploadStream(context.Background(), upload, src, int64(len(item.data)))
			if err != nil || object(value)["receipt"] != "accepted" || text(object(value)["id"]) == "" {
				t.Fatalf("stream receipt %v %v", value, err)
			}
		} else if _, err := client.Call("upload", upload); err != nil {
			t.Fatal(err)
		}
	}

	// Lose the active socket while keeping the same client and known chat.
	// Login and chat listing expose only the old lastMessage, so only a new
	// history request can recover the missed row.
	client.mu.Lock()
	client.w.conn.Close()
	client.mu.Unlock()
	deadline := time.Now().Add(8 * time.Second)
	for {
		if _, err := client.history.Get("-123", "910000000000022"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("MAX reconnect skipped known chat history")
		}
		time.Sleep(25 * time.Millisecond)
	}

	stored, err := os.ReadFile(client.vault)
	if err != nil || bytes.Contains(stored, []byte("mock-secret-session-token")) {
		t.Fatal("MAX session was not sealed")
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate a previous offline session persisting a reply before exit.
	h, err := history.Open(dir, "slot", source, key)
	if err != nil {
		t.Fatal(err)
	}
	queued := fields{"requestId": "offline", "key": chatKey, "text": "Queued while offline", "reply": "910000000000001"}
	if _, err = h.Outbox("enqueue", queued); err != nil {
		t.Fatal(err)
	}
	if err = h.Close(); err != nil {
		t.Fatal(err)
	}
	client, err = newClient(dir, "slot", key, address)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	waitFor(t, client, func(state fields) bool { return state["step"] == "ready" })
	waitFor(t, client, func(fields) bool {
		entries, err := client.Call("outbox", fields{})
		if err != nil {
			t.Fatal(err)
		}
		rows := entries.([]fields)
		return len(rows) == 1 && rows[0]["state"] == "sent" && rows[0]["messageId"] == "910000000000012"
	})
	if row, err := client.Call("enqueue", queued); err != nil || object(row)["state"] != "sent" {
		t.Fatal("retry did not return original receipt", err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	mutex.Lock()
	changedProfile = true
	mutex.Unlock()
	client, err = newClient(dir, "slot", key, address)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	waitFor(t, client, func(state fields) bool {
		return strings.Contains(text(state["error"]), "Аккаунт MAX изменился")
	})
	if _, err := os.Stat(client.vault); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("Session was retained after account mismatch")
	}
	rows, err := client.Call("chats", fields{})
	if err != nil || len(rows.([]fields)) != 0 {
		t.Fatal("Previous account history survived the reset")
	}
	if queued, err := client.Call("outbox", fields{}); err != nil || len(queued.([]fields)) != 0 {
		t.Fatal("queue remained after account change")
	}
	if _, err := os.Stat(filepath.Join(dir, "media")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Previous account media survived the reset: %v", err)
	}
	if _, err := client.Call("auth", fields{"op": "forget"}); err != nil {
		t.Fatal(err)
	}
	mutex.Lock()
	defer mutex.Unlock()
	if qrRequests != 1 || logins != 4 || sends != 4 || marks != 3 {
		t.Fatalf("Unexpected protocol usage: QR %d, login %d, send %d, mark %d", qrRequests, logins, sends, marks)
	}

}

type roundTrip func(*http.Request) (*http.Response, error)

func (fn roundTrip) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

func assertUnread(t *testing.T, client *Client, expected int64) {
	t.Helper()
	result, err := client.Call("chats", fields{})
	if err != nil {
		t.Fatal(err)
	}
	rows := result.([]fields)
	if len(rows) != 1 {
		t.Fatal("Missing chat")
	}
	if count, _ := number(rows[0]["unread"]); count != expected {
		t.Fatalf("Unread count %d, want %d", count, expected)
	}
}

func TestAssetURLRefusesUntrustedOrigins(t *testing.T) {
	for _, raw := range []string{"http://max.ru/a", "https://max.ru.attacker.test/a", "https://max.ru@attacker.test/a", "https://127.0.0.1/a", "https://max.ru:444/a"} {
		if _, err := assetURL(raw); err == nil {
			t.Errorf("Accepted %s", raw)
		}
	}
	if _, err := assetURL("https://cdn.max.ru/a"); err != nil {
		t.Fatal(err)
	}
}

func TestLiveFreshQR(t *testing.T) {
	if os.Getenv("PINGVELA_TEST_MAX_LIVE_QR") != "1" {
		t.Skip("Fresh MAX QR smoke test is opt-in")
	}
	client, err := New(t.TempDir(), "live-qr", bytes.Repeat([]byte{22}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.Call("auth", fields{"op": "begin", "fields": fields{"method": "qr"}}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		result, err := client.Call("auth", fields{"op": "poll"})
		if err != nil {
			t.Fatal(err)
		}
		state := object(result)
		if strings.HasPrefix(text(state["qr"]), "data:image/png;base64,") {
			return
		}
		if state["error"] != nil {
			t.Fatal("MAX QR connection failed")
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatal("MAX did not return a valid QR code")
}
