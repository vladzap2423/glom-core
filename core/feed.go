// Package core supplies PingVela's provider-independent, per-account change feed.
// It has no dependency on a network, database, UI toolkit or messenger SDK.
package core

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"
	"time"
)

type Kind string

const (
	Chat       Kind = "chat"
	Messages   Kind = "messages"
	Outbox     Kind = "outbox"
	Read       Kind = "read"
	Draft      Kind = "draft"
	Names      Kind = "names"
	Connection Kind = "connection"
	Reset      Kind = "reset"
	capacity        = 256
	MaxKeys         = 64
)

type Event struct {
	Kind Kind   `json:"kind"`
	Key  string `json:"key,omitempty"`
}
type Batch struct {
	Cursor  string  `json:"cursor"`
	Changed bool    `json:"changed"`
	Reset   bool    `json:"reset"`
	Events  []Event `json:"events,omitempty"`
}
type entry struct {
	previous string
	event    Event
}

var ErrClosed = errors.New("CLOSED")

// Feed has one writer domain (a single profile) and any number of independent
// readers. Notifications invalidate local state; this is not a message queue.
type Feed struct {
	mu      sync.Mutex
	cursor  string
	wake    chan struct{}
	history [capacity]entry
	next    int
}

func NewFeed() *Feed { return &Feed{cursor: rand.Text(), wake: make(chan struct{})} }

func (f *Feed) Cursor() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cursor
}

// Publish only after a successful commit. Never pass bodies, tokens or filenames.
func (f *Feed) Publish(kind Kind, key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.wake == nil {
		return
	}
	switch kind {
	case Chat, Messages, Read, Draft, Outbox:
		if key == "" || len(key) > 2048 {
			kind, key = Reset, ""
		}
	case Connection, Names:
		key = ""
	default:
		kind, key = Reset, ""
	}
	if kind == Reset {
		clear(f.history[:])
		f.next = 0
	} else {
		f.history[f.next] = entry{f.cursor, Event{kind, key}}
		f.next = (f.next + 1) % capacity
	}
	f.cursor = rand.Text()
	close(f.wake)
	f.wake = make(chan struct{})
}

// Wait returns immediately on a stale cursor. Slow readers or readers from
// another profile/process must refresh their snapshot, never apply a partial delta.
func (f *Feed) Wait(ctx context.Context, since string, wait time.Duration) (Batch, error) {
	if err := ctx.Err(); err != nil {
		return Batch{}, err
	}
	f.mu.Lock()
	if f.wake != nil && f.cursor == since && wait > 0 {
		wake := f.wake
		f.mu.Unlock()
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-wake:
		case <-timer.C:
		case <-ctx.Done():
			return Batch{}, ctx.Err()
		}
		f.mu.Lock()
	}
	defer f.mu.Unlock()
	if f.wake == nil {
		return Batch{}, ErrClosed
	}
	b := Batch{Cursor: f.cursor, Changed: f.cursor != since}
	if !b.Changed {
		return b, nil
	}
	if since != "" {
		// Walk backwards so the normal one-change path takes constant time.
		seen := make(map[Event]bool)
		for i := 1; i <= capacity; i++ {
			e := f.history[(f.next+capacity-i)%capacity]
			if e.previous == "" {
				break
			}
			if !seen[e.event] {
				if len(seen) >= MaxKeys {
					break
				}
				seen[e.event] = true
				b.Events = append(b.Events, e.event)
			}
			if e.previous == since {
				return b, nil
			}
		}
	}
	b.Reset = true
	b.Events = nil
	return b, nil
}

func (f *Feed) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.wake != nil {
		close(f.wake)
		f.wake = nil
		clear(f.history[:])
	}
}
