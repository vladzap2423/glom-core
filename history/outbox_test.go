package history

import (
	"bytes"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestOutboxLifecycle(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{9}, 32)
	open := func() *Store {
		s, err := Open(dir, "slot", "MAX", key)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open()
	chat := s.Key("peer")
	call := func(op string, in map[string]any) any {
		t.Helper()
		v, err := s.Outbox(op, in)
		if err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		return v
	}
	item := func(id, text string) map[string]any {
		return map[string]any{"requestId": id, "key": chat, "text": text}
	}
	state := func(id string) string {
		t.Helper()
		for _, row := range call("outbox", map[string]any{}).([]map[string]any) {
			if row["requestId"] == id {
				return row["state"].(string)
			}
		}
		t.Fatalf("missing outbox item %s", id)
		return ""
	}
	if _, err := s.Outbox("enqueue", item("unknown", "hello")); err == nil {
		t.Fatal("unknown chat accepted")
	}
	if err := s.Chat("peer", "example", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Outbox("enqueue", item("bad", "")); err == nil {
		t.Fatal("empty text accepted")
	}
	bad := item("bad-key", "hello")
	bad["key"] = `["MAX","wrong","peer"]`
	if _, err := s.Outbox("enqueue", bad); err == nil {
		t.Fatal("wrong profile key accepted")
	}
	if _, err := s.Outbox("enqueue", map[string]any{"requestId": "bad-reply", "key": chat, "text": "hello", "reply": "missing"}); err == nil {
		t.Fatal("invalid reply accepted")
	}
	call("enqueue", item("a", "first"))
	call("enqueue", item("a", "first")) // Retry is idempotent.
	if _, err := s.Outbox("enqueue", item("a", "different")); err == nil {
		t.Fatal("request id conflict accepted")
	}
	call("enqueue", item("b", "second"))
	call("enqueue", item("c", "third"))
	call("cancelQueued", map[string]any{"requestId": "b"})
	var sent []string
	ok, err := s.DispatchNext(func(m map[string]any) (any, error) {
		sent = append(sent, m["requestId"].(string))
		return map[string]any{"receipt": "accepted", "id": "remote-a"}, nil
	})
	if err != nil || !ok || len(sent) != 1 || sent[0] != "a" {
		t.Fatalf("dispatch: %v %v %v", ok, err, sent)
	}
	if state("a") != "sent" || state("b") != "cancelled" {
		t.Fatal("success/cancel state")
	}
	ok, err = s.DispatchNext(func(m map[string]any) (any, error) { return nil, errors.New("offline") })
	if err != nil || !ok || state("c") != "uncertain" {
		t.Fatalf("uncertain: %v %v", ok, err)
	}
	if ok, err = s.DispatchNext(func(map[string]any) (any, error) { t.Fatal("uncertain replayed"); return nil, nil }); err != nil || ok {
		t.Fatal("uncertain item replayed")
	}
	call("resolveQueued", map[string]any{"requestId": "c", "delivered": false})
	if state("c") != "cancelled" {
		t.Fatal("explicit cancel resolution")
	}
	call("enqueue", item("d", "crash"))
	if _, err = s.db.Exec("update outbox set state='sending' where request_id='d'"); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	if state("d") != "uncertain" {
		t.Fatal("in-flight item not recovered as uncertain")
	}
	if ok, err = s.DispatchNext(func(map[string]any) (any, error) { t.Fatal("crashed item replayed"); return nil, nil }); err != nil || ok {
		t.Fatal("crashed item replayed")
	}
	call("resolveQueued", map[string]any{"requestId": "d", "delivered": true})
	if state("d") != "sent" {
		t.Fatal("explicit delivered resolution")
	}
	if err = s.Clear(); err != nil {
		t.Fatal(err)
	}
	if got := call("outbox", map[string]any{}).([]map[string]any); len(got) != 0 {
		t.Fatalf("clear retained outbox: %v", got)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestQueueClaimIsDurableAndDoesNotBlockReaders(t *testing.T) {
	s, err := Open(t.TempDir(), "slot", "MAX", make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Chat("peer", "", 0); err != nil {
		t.Fatal(err)
	}
	input := map[string]any{"requestId": "private-id", "key": s.Key("peer"), "text": "secret message"}
	cursor := s.feed.Cursor()
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			if _, err := s.Outbox("enqueue", input); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	b, err := s.feed.Wait(t.Context(), cursor, 0)
	if err != nil || b.Reset || len(b.Events) != 1 || b.Events[0].Kind != "outbox" || b.Events[0].Key != s.Key("peer") {
		t.Fatal("wrong change event")
	}
	entered, release := make(chan struct{}), make(chan struct{})
	wg.Go(func() {
		ok, err := s.DispatchNext(func(in map[string]any) (any, error) {
			close(entered)
			<-release
			return map[string]any{"receipt": "submitted", "id": "local"}, nil
		})
		if err != nil || !ok {
			t.Error("dispatch did not run", err)
		}
	})
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("worker blocked")
	}
	rows, err := s.Outbox("outbox", nil)
	if err != nil || len(rows.([]map[string]any)) != 1 || rows.([]map[string]any)[0]["state"] != "sending" {
		t.Error("claim invisible", err)
	}
	if _, err := s.Outbox("cancelQueued", input); !errors.Is(err, errQueueState) {
		t.Error("cancelled a claimed request")
	}
	if _, err := s.Outbox("enqueue", map[string]any{"key": s.Key("peer"), "requestId": "next", "text": "next"}); err != nil {
		t.Error(err)
	}
	close(release)
	wg.Wait()
	first, err := s.Outbox("outbox", map[string]any{"take": 1})
	if err != nil {
		t.Fatal(err)
	}
	row := first.([]map[string]any)[0]
	if row["state"] != "uncertain" || row["messageId"] != nil {
		t.Fatal("unconfirmed receipt treated as acceptance")
	}
	page, err := s.Outbox("outbox", map[string]any{"afterRequestId": row["requestId"], "take": 1})
	if err != nil || page.([]map[string]any)[0]["requestId"] != "next" {
		t.Fatal("incorrect page", err)
	}
	if _, err := s.Outbox("outbox", map[string]any{"take": 501}); err == nil {
		t.Fatal("oversized page")
	}
	if _, err := s.Outbox("resolveQueued", map[string]any{"requestId": "private-id", "delivered": "true"}); err == nil {
		t.Fatal("string resolution accepted")
	}
}
