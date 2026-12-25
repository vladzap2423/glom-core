package history

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/vladzap2423/pingvela-core/core"
)

func TestChangesAndScopedChatRefresh(t *testing.T) {
	for _, src := range []string{"WhatsApp", "MAX"} {
		s, err := Open(t.TempDir(), "profile", src, make([]byte, 32))
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		call := func(op string, in map[string]any) any {
			t.Helper()
			out, e := s.Call(op, in)
			if e != nil {
				t.Fatal(e)
			}
			return out
		}
		first := call("changes", nil).(map[string]any)
		if len(first) != 2 || first["changed"] != true {
			t.Fatal(first)
		}
		if e := s.Chat("a", "one", 1); e != nil {
			t.Fatal(e)
		}
		if e := s.Chat("b", "two", 2); e != nil {
			t.Fatal(e)
		}
		before := s.feed.Cursor()
		for _, id := range []string{"1", "2"} {
			if e := s.Put("a", map[string]any{"id": id, "body": "sensitive", "time": int64(1)}); e != nil {
				t.Fatal(e)
			}
		}
		batch := call("changes", map[string]any{"since": before, "details": true}).(map[string]any)
		events := batch["events"].([]core.Event)
		wire, err := json.Marshal(batch)
		if err != nil || strings.Contains(string(wire), "sensitive") || batch["reset"] != false || len(events) != 1 || events[0].Key != s.Key("a") {
			t.Fatal("invalid batch")
		}
		rows := call("chats", map[string]any{"keys": []any{events[0].Key}}).([]map[string]any)
		if len(rows) != 1 || rows[0]["lastId"] != "2" || rows[0]["unread"] != 1 {
			t.Fatal("incorrect targeted refresh")
		}
		for _, bad := range []any{nil, "invalid", []any{}, []any{s.Key("a"), strings.Replace(s.Key("b"), "profile", "foreign", 1)}, make([]any, 65)} {
			if _, err := s.Call("chats", map[string]any{"keys": bad}); err == nil {
				t.Fatal("unsafe selector")
			}
		}
		if err := s.Clear(); err != nil {
			t.Fatal(err)
		}
		reset := call("changes", map[string]any{"since": batch["cursor"], "details": true}).(map[string]any)
		if reset["reset"] != true || reset["events"] != nil {
			t.Fatal(reset)
		}
	}
}

// Compare equal snapshots of the same encrypted store, excluding network and UI.
func BenchmarkChatRefresh(b *testing.B) {
	s, err := Open(b.TempDir(), "slot", "MAX", make([]byte, 32))
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	for i := range 250 {
		id := strconv.Itoa(i)
		if err := s.Put(id, map[string]any{"id": "1", "time": int64(i), "body": "fixture"}); err != nil {
			b.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name  string
		keys  []any
		count int
	}{
		{"whole-page", nil, 250}, {"one-chat", []any{s.Key("241")}, 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			in := map[string]any{"take": 250}
			if tc.keys != nil {
				in["keys"] = tc.keys
			}
			for b.Loop() {
				result, err := s.Call("chats", in)
				if err != nil || len(result.([]map[string]any)) != tc.count {
					b.Fatal(err)
				}
			}
		})
	}
}
