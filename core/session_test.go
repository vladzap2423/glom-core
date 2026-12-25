package core

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fixture struct {
	watching      chan struct{}
	calls, closed int
}

func (p *fixture) Call(op string, in map[string]any) (any, error) { p.calls++; return in, nil }
func (p *fixture) Watch(ctx context.Context, _ map[string]any) (any, error) {
	close(p.watching)
	<-ctx.Done()
	return nil, ctx.Err()
}
func (p *fixture) Close() error { p.closed++; return nil }
func TestSessionShutdownAndArchive(t *testing.T) {
	p := &fixture{watching: make(chan struct{})}
	s := NewSession(p, true)
	for _, op := range []string{"send", "upload", "markRead", "auth", "enqueue", "cancelQueued", "resolveQueued", "unknown"} {
		if _, err := s.Call(op, "{}"); err == nil || err.Error() != "RESTORED_READ_ONLY" {
			t.Fatal(op, err)
		}
	}
	if _, err := s.Call("chats", "null"); err == nil || p.calls != 0 {
		t.Fatal(err, p.calls)
	}
	done := make(chan error, 1)
	go func() { _, err := s.Call("changes", "{}"); done <- err }()
	<-p.watching
	if _, err := s.Call("chats", "{}"); err != nil {
		t.Fatal(err)
	}
	go s.Close()
	select {
	case err := <-done:
		if !errors.Is(err, ErrClosed) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("wait blocked close")
	}
	if err := s.Close(); err != nil || p.closed != 1 {
		t.Fatal(err, p.closed)
	}
	if _, err := s.Call("chats", "{}"); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}
func TestScope(t *testing.T) {
	scope := Scope{"MAX", "a"}
	key := scope.Key("9007199254740993123")
	if id, err := scope.ChatID(key); err != nil || id != "9007199254740993123" {
		t.Fatal(id, err)
	}
	for _, bad := range []string{Scope{"MAX", "b"}.Key("1"), Scope{"WhatsApp", "a"}.Key("2"), " " + key, scope.Key("")} {
		if _, err := scope.ChatID(bad); err == nil {
			t.Fatal("unsafe route")
		}
	}
}
