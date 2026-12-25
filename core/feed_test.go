package core

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestIsolationResetAndCoalescing(t *testing.T) {
	f := NewFeed()
	defer f.Close()
	from := f.Cursor()
	f.Publish(Messages, "one")
	f.Publish(Messages, "one")
	f.Publish(Read, "one")
	f.Publish(Messages, "two")
	for range 2 {
		b, e := f.Wait(t.Context(), from, 0)
		if e != nil || !b.Changed || b.Reset || len(b.Events) != 3 {
			t.Fatal(b, e)
		}
		quiet, e := f.Wait(t.Context(), b.Cursor, time.Millisecond)
		if e != nil || quiet.Changed || quiet.Reset || len(quiet.Events) != 0 {
			t.Fatal(quiet, e)
		}
	}
	for _, cursor := range []string{"", NewFeed().Cursor(), "bad"} {
		b, e := f.Wait(t.Context(), cursor, 0)
		if e != nil || !b.Reset || !b.Changed || len(b.Events) != 0 {
			t.Fatal(b, e)
		}
	}
	f.Publish(Reset, "")
	f.Publish(Chat, "new")
	b, _ := f.Wait(t.Context(), from, 0)
	if !b.Reset || len(b.Events) != 0 {
		t.Fatal(b)
	}
}
func TestSlowConsumers(t *testing.T) {
	for _, unique := range []bool{true, false} {
		f := NewFeed()
		start := f.Cursor()
		for i := range capacity + 1 {
			key := "x"
			if unique {
				key = strconv.Itoa(i)
			}
			f.Publish(Chat, key)
			if (unique && i == MaxKeys) || i == capacity {
				b, _ := f.Wait(t.Context(), start, 0)
				if !b.Reset || len(b.Events) != 0 {
					t.Fatal(i, b)
				}
			}
		}
		f.Close()
	}
}
func TestWakeAndStop(t *testing.T) {
	f := NewFeed()
	from := f.Cursor()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e := f.Wait(ctx, from, time.Hour); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	var group sync.WaitGroup
	for range 12 {
		group.Go(func() {
			b, e := f.Wait(t.Context(), from, time.Second)
			if e != nil || len(b.Events) != 1 || b.Events[0].Kind != Connection || b.Events[0].Key != "" {
				t.Error(b, e)
			}
		})
	}
	f.Publish(Connection, "ignored")
	group.Wait()
	from = f.Cursor()
	group.Go(func() {
		if _, e := f.Wait(t.Context(), from, time.Second); !errors.Is(e, ErrClosed) {
			t.Error(e)
		}
	})
	f.Close()
	f.Close()
	f.Publish(Messages, "ignored")
	group.Wait()
}
func BenchmarkPublishAndRead(b *testing.B) {
	f := NewFeed()
	defer f.Close()
	for b.Loop() {
		since := f.Cursor()
		f.Publish(Messages, "one")
		if batch, e := f.Wait(b.Context(), since, 0); e != nil || len(batch.Events) != 1 {
			b.Fatal(e)
		}
	}
}
