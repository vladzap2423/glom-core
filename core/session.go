package core

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
)

// Provider represents a single authenticated or offline profile. Call must be
// concurrency safe. Watch may block, but must honour context cancellation.
type Provider interface {
	Call(op string, input map[string]any) (any, error)
	Watch(ctx context.Context, input map[string]any) (any, error)
	Close() error
}

// Session owns one provider. An archive never accepts mutations or authentication.
type Session struct {
	mu       sync.RWMutex
	provider Provider
	archive  bool
	ctx      context.Context
	cancel   context.CancelFunc
}

func NewSession(p Provider, archive bool) *Session {
	ctx, cancel := context.WithCancel(context.Background())
	return &Session{provider: p, archive: archive, ctx: ctx, cancel: cancel}
}

func (s *Session) Call(op, inputJSON string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.provider == nil || s.ctx.Err() != nil {
		return "", ErrClosed
	}
	if s.archive {
		switch op {
		case "chats", "messages", "status", "outbox", "changes", "search", "draft", "download", "capabilities", "downloadStart", "downloadChunk", "transferStatus", "transferClose", "transferCancel":
		default:
			return "", errors.New("RESTORED_READ_ONLY")
		}
	}
	var in map[string]any
	limit := 34 << 20
	switch op {
	case "transferList", "transferResume", "uploadStart", "downloadStart", "downloadChunk", "uploadFinish", "transferCancel", "transferStatus", "transferClose":
		limit = 64 << 10
	case "uploadChunk":
		limit = ChunkSize * 2
	}
	if len(inputJSON) > limit || json.Unmarshal([]byte(inputJSON), &in) != nil || in == nil {
		return "", errors.New("INVALID_INPUT")
	}
	var result any
	var err error
	if op == "changes" {
		result, err = s.provider.Watch(s.ctx, in)
		if errors.Is(err, context.Canceled) {
			return "", ErrClosed
		}
	} else {
		result, err = s.provider.Call(op, in)
	}
	if err != nil {
		return "", err
	}
	raw, err := json.Marshal(result)
	return string(raw), err
}

func (s *Session) Close() error {
	s.cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.provider == nil {
		return nil
	}
	p := s.provider
	s.provider = nil
	return p.Close()
}

// Scope binds a chat identifier to one profile and service. Keys are routing
// identifiers, not credentials. A different profile cannot reuse them.
type Scope struct{ Source, Slot string }

func (s Scope) Key(id string) string {
	b, _ := json.Marshal([]string{s.Source, s.Slot, id})
	return string(b)
}
func (s Scope) ChatID(key string) (string, error) {
	var parts []string
	if s.Source == "" || s.Slot == "" || json.Unmarshal([]byte(key), &parts) != nil || len(parts) != 3 || parts[2] == "" || s.Key(parts[2]) != key {
		return "", errors.New("INVALID_INPUT")
	}
	return parts[2], nil
}
