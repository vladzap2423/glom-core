package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Transport interface {
	Do(ctx context.Context, method string, fields map[string]any) (map[string]any, error)
	Close() error
}

type tdClient interface {
	send([]byte)
	receive() string // bounded poll, empty on timeout
	destroy()
}

var errTDUnavailable = errors.New("TDLIB_UNAVAILABLE")
var errTDClosed = errors.New("CLOSED")

// OpenTDJSON needs a trusted, absolute library path. The update callback runs
// in receive order and must return promptly without waiting on this transport.
func OpenTDJSON(libraryPath string, update func(map[string]any)) (Transport, error) {
	if !filepath.IsAbs(libraryPath) || strings.ContainsRune(libraryPath, 0) {
		return nil, errTDUnavailable
	}
	client := openNativeTD(libraryPath)
	if client == nil {
		return nil, errTDUnavailable
	}
	return startTD(client, update), nil
}

type tdTransport struct {
	client   tdClient
	update   func(map[string]any)
	mu       sync.Mutex // protects pending and serializes native sends with shutdown
	next     uint64
	pending  map[string]chan map[string]any
	stopping chan struct{}
	done     chan struct{}
}

func startTD(client tdClient, update func(map[string]any)) *tdTransport {
	t := &tdTransport{
		client: client, update: update, pending: make(map[string]chan map[string]any),
		stopping: make(chan struct{}), done: make(chan struct{}),
	}
	go t.run()
	return t
}

func (t *tdTransport) Do(ctx context.Context, method string, fields map[string]any) (map[string]any, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
	}
	request := make(map[string]any, len(fields)+2)
	for key, value := range fields {
		request[key] = value
	}
	t.mu.Lock()
	t.next++
	id := strconv.FormatUint(t.next, 10)
	t.mu.Unlock()
	request["@type"], request["@extra"] = method, id
	data, err := json.Marshal(request)
	if err != nil {
		return nil, errors.New("INVALID_INPUT")
	}
	reply := make(chan map[string]any, 1)
	t.mu.Lock()
	select {
	case <-t.stopping:
		t.mu.Unlock()
		return nil, errTDClosed
	case <-ctx.Done():
		t.mu.Unlock()
		return nil, ctx.Err()
	default:
		t.pending[id] = reply
		t.client.send(data)
		t.mu.Unlock()
	}
	defer func() {
		t.mu.Lock()
		delete(t.pending, id)
		t.mu.Unlock()
	}()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-t.stopping:
		return nil, errTDClosed
	case result := <-reply:
		if result["@type"] == "error" {
			return nil, tdFailure(result)
		}
		return result, nil
	}
}

func (t *tdTransport) stop(requestClose bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	select {
	case <-t.stopping:
		return
	default:
		close(t.stopping)
		if requestClose {
			t.client.send([]byte(`{"@type":"close"}`))
		}
	}
}

func (t *tdTransport) Close() error {
	t.stop(true)
	<-t.done
	return nil
}

func (t *tdTransport) run() {
	defer close(t.done)
	defer t.client.destroy()
	defer t.stop(false)
	var drainUntil time.Time
	for {
		select {
		case <-t.stopping:
			if drainUntil.IsZero() {
				drainUntil = time.Now().Add(2 * time.Second)
			} else if time.Now().After(drainUntil) {
				return
			}
		default:
		}
		raw := t.client.receive()
		if raw == "" {
			continue
		}
		var event map[string]any
		if json.Unmarshal([]byte(raw), &event) != nil {
			continue
		}
		if extra, ok := event["@extra"]; ok {
			id, _ := extra.(string)
			t.mu.Lock()
			reply := t.pending[id]
			delete(t.pending, id)
			t.mu.Unlock()
			if reply != nil {
				delete(event, "@extra")
				reply <- event
			}
			continue
		}
		kind, _ := event["@type"].(string)
		if !strings.HasPrefix(kind, "update") {
			continue
		}
		if t.update != nil {
			t.update(event)
		}
		state, _ := event["authorization_state"].(map[string]any)
		if kind == "updateAuthorizationState" && state["@type"] == "authorizationStateClosed" {
			return
		}
	}
}

// TDLib's free-form errors can contain private text and local file paths.
func tdFailure(event map[string]any) error {
	message, _ := event["message"].(string)
	switch message {
	case "PHONE_NUMBER_INVALID", "PHONE_NUMBER_BANNED", "PHONE_CODE_INVALID",
		"PHONE_CODE_EXPIRED", "PASSWORD_HASH_INVALID", "EMAIL_INVALID", "EMAIL_CODE_INVALID",
		"API_ID_INVALID", "API_ID_PUBLISHED_FLOOD", "CHAT_WRITE_FORBIDDEN", "USER_PRIVACY_RESTRICTED",
		"MESSAGE_NOT_MODIFIED", "MESSAGE_TOO_LONG", "USER_IS_BLOCKED", "USERNAME_NOT_OCCUPIED":
		return errors.New(message)
	}
	switch event["code"] {
	case float64(401):
		return errors.New("NOT_AUTHORIZED")
	case float64(403):
		return errors.New("FORBIDDEN")
	case float64(404):
		return errors.New("NOT_FOUND")
	case float64(429):
		return errors.New("RATE_LIMITED")
	case float64(500):
		return errors.New("TELEGRAM_SERVER_ERROR")
	case float64(502):
		return errors.New("OFFLINE")
	}
	return errors.New("TELEGRAM_ERROR")
}
