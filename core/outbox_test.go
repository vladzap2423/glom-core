package core

import (
	"strings"
	"testing"
)

func TestOutgoingTextLimitsAndScope(t *testing.T) {
	scope := Scope{Source: "MAX", Slot: "one"}
	id := strings.Repeat("🚢", 100)
	body := strings.Repeat("🚢", 2000)
	for _, tc := range []struct {
		key, id, body string
		reply         any
		ok            bool
	}{
		{scope.Key("room"), id, body, nil, true},
		{scope.Key("room"), id, body, "m", true},
		{scope.Key("room"), id + "a", body, nil, false},
		{scope.Key("room"), id, body + "a", nil, false},
		{scope.Key("room"), id, "  ", nil, false},
		{scope.Key("room"), id, body, "", false},
		{scope.Key("room"), id, body, 123, false},
		{scope.Key("room"), "x\x00y", body, nil, false},
		{Scope{"MAX", "two"}.Key("room"), id, body, nil, false},
		{Scope{"WhatsApp", "one"}.Key("room"), id, body, nil, false},
	} {
		q, err := scope.Outgoing(map[string]any{"key": tc.key, "requestId": tc.id, "text": tc.body, "reply": tc.reply})
		if (err == nil) != tc.ok || tc.ok && (q.Chat != "room" || q.ID != id || q.Text != body) {
			t.Fatalf("unexpected validation: %v", err)
		}
	}
}
