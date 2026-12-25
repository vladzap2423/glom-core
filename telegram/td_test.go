package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"
)

func TestTDNativeBeforeCredentials(t *testing.T) {
	path := os.Getenv("PINGVELA_TDLIB_PATH")
	if path == "" {
		t.Skip("set PINGVELA_TDLIB_PATH for a credential-free check")
	}
	client, err := OpenTDJSON(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	state, err := client.Do(ctx, "getAuthorizationState", nil)
	if err != nil {
		t.Fatal(err)
	}
	if state["@type"] != "authorizationStateWaitTdlibParameters" {
		t.Fatal("unexpected initial authorization state")
	}
}

type tdFixture struct {
	sent      chan map[string]any
	events    chan string
	destroyed bool
}

func (f *tdFixture) send(data []byte) {
	var req map[string]any
	if err := json.Unmarshal(data, &req); err != nil {
		panic(err)
	}
	if req["@type"] == "close" {
		f.events <- `{"@type":"updateAuthorizationState","authorization_state":{"@type":"authorizationStateClosed"}}`
		return
	}
	f.sent <- req
}
func (f *tdFixture) receive() string { return <-f.events }
func (f *tdFixture) destroy() {
	if f.destroyed {
		panic("double destroy")
	}
	f.destroyed = true
}

func TestTDDispatcher(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f := &tdFixture{sent: make(chan map[string]any, 16), events: make(chan string, 16)}
	var seen []float64
	client := startTD(f, func(event map[string]any) {
		if n, ok := event["n"].(float64); ok {
			seen = append(seen, n)
		}
	})
	defer client.Close()
	request := func(ctx context.Context, method string) <-chan error {
		done := make(chan error, 1)
		go func() {
			result, err := client.Do(ctx, method, map[string]any{"@extra": "forged", "@type": "forged"})
			if err == nil && (result["@type"] != method || result["@extra"] != nil) {
				err = errors.New("misrouted reply")
			}
			done <- err
		}()
		return done
	}
	take := func() string {
		select {
		case req := <-f.sent:
			return req["@extra"].(string)
		case <-ctx.Done():
			t.Fatal("request missing")
			return ""
		}
	}
	expiring, expire := context.WithCancel(ctx)
	late := request(expiring, "expired")
	id := take()
	expire()
	if !errors.Is(<-late, context.Canceled) {
		t.Fatal("cancel failed")
	}
	first := request(ctx, "first")
	a := take()
	second := request(ctx, "second")
	b := take()
	f.events <- `{"@type":"updateFixture","n":1}`
	f.events <- `{"@type":"updateFixture","n":999,"@extra":"` + id + `"}`
	f.events <- `{"@type":"second","@extra":"` + b + `"}`
	f.events <- `{"@type":"updateFixture","n":2}`
	f.events <- `{"@type":"first","@extra":"` + a + `"}`
	if <-first != nil || <-second != nil {
		t.Fatal("response mismatch")
	}
	failure := request(ctx, "error")
	f.events <- `{"@type":"error","message":"private","code":429,"@extra":"` + take() + `"}`
	if err := <-failure; err == nil || err.Error() != "RATE_LIMITED" {
		t.Fatal("unsafe error")
	}
	pending := request(ctx, "waiting")
	take()
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() { client.Close() })
	}
	wg.Wait()
	if !errors.Is(<-pending, errTDClosed) || !f.destroyed {
		t.Fatal("shutdown failed")
	}
	if len(seen) != 2 || seen[0] != 1 || seen[1] != 2 {
		t.Fatal("update order")
	}
	if _, err := client.Do(ctx, "blocked", nil); !errors.Is(err, errTDClosed) {
		t.Fatal("post-close request")
	}
}
