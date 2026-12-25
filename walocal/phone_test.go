package walocal

import (
	"bytes"
	"context"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

func TestAccountPhoneUsesOwnPNJIDOffline(t *testing.T) {
	c, err := New(t.TempDir(), "account-phone", bytes.Repeat([]byte{4}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	call := func() any {
		value, err := c.Call("accountPhone", nil)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	// This operation uses the persisted own JID and must not require a live
	// WhatsApp connection or initiate one.
	c.stateMu.Lock()
	c.own = types.NewJID("12025550123", types.DefaultUserServer)
	c.stateMu.Unlock()
	got, ok := call().(map[string]any)
	if !ok || got["phone"] != "+12025550123" || c.wa.IsConnected() {
		t.Fatalf("unexpected offline account phone response: %#v", got)
	}
	c.stateMu.Lock()
	c.own = types.NewJID("90000001", types.HiddenUserServer)
	c.stateMu.Unlock()
	if got := call(); len(got.(map[string]any)) != 0 {
		t.Fatalf("returned phone for LID identity: %#v", got)
	}
	c.stateMu.Lock()
	c.own = types.NewJID("12025550123", types.DefaultUserServer)
	c.loggedOut = true
	c.stateMu.Unlock()
	if got := call(); len(got.(map[string]any)) != 0 {
		t.Fatalf("returned phone after logout: %#v", got)
	}
	c.stateMu.Lock()
	c.loggedOut = false
	c.own = types.EmptyJID
	c.stateMu.Unlock()
	if got := call(); len(got.(map[string]any)) != 0 {
		t.Fatalf("returned phone without a paired device: %#v", got)
	}
}

func TestPhoneFormAndLink(t *testing.T) {
	c, err := New(t.TempDir(), "slot", bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	call := func(op, method, number string) (map[string]any, error) {
		out, err := c.Call("auth", map[string]any{"op": op, "fields": map[string]any{"method": method, "phone": number}})
		if err != nil {
			return nil, err
		}
		return out.(map[string]any), nil
	}
	for _, op := range []string{"begin", "poll"} {
		s, err := call(op, "phone", "")
		if err != nil || s["step"] != "phone" || s["qr"] != nil || s["pairingCode"] != nil || c.pairStop != nil {
			t.Fatalf("form %s: %v %v", op, s, err)
		}
	}
	if _, err := call("begin", "phone", "invalid"); err == nil {
		t.Fatal("accepted invalid phone")
	}
	c.stateMu.Lock()
	c.phoneMode, c.phoneForm = true, false
	c.stateMu.Unlock()
	items := make(chan whatsmeow.QRChannelItem, 2)
	done := make(chan struct{})
	calls := 0
	go c.consumePhone(c.ctx, items, done, "+12025550123", func(_ context.Context, n string, push bool, _ whatsmeow.PairClientType, _ string) (string, error) {
		calls++
		if n != "+12025550123" || !push {
			t.Error("wrong request")
		}
		return "1234-ABCD", nil
	})
	items <- whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode}
	deadline := time.Now().Add(time.Second * 3)
	for {
		s, err := call("poll", "", "")
		if err != nil {
			t.Fatal(err)
		}
		if s["step"] == "wa-link" && s["pairingCode"] == "1234-ABCD" && s["qr"] == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("missing link code")
		}
		time.Sleep(time.Millisecond)
	}
	items <- whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode}
	close(items)
	<-done
	s := c.authState()
	if calls != 1 || s["pairingCode"] != nil || s["error"] != "PAIRING_EXPIRED" {
		t.Fatal("expired challenge retained or duplicated")
	}
	s, err = call("begin", "cancel", "")
	if err != nil || s["step"] != "phone" || s["error"] != nil {
		t.Fatal("cancel failed")
	}
}

func TestPrimaryDeviceRefresh(t *testing.T) {
	c, err := New(t.TempDir(), "refresh", bytes.Repeat([]byte{9}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.stateMu.Lock()
	c.phoneMode = true
	c.refresh = make(chan struct{}, 1)
	c.stateMu.Unlock()
	items := make(chan whatsmeow.QRChannelItem, 1)
	done := make(chan struct{})
	ctx, cancel := context.WithCancel(c.ctx)
	defer func() { cancel(); <-done }()
	calls := 0
	go c.consumePhone(ctx, items, done, "+12025550123", func(_ context.Context, n string, push bool, _ whatsmeow.PairClientType, _ string) (string, error) {
		calls++
		if n != "+12025550123" || push != (calls == 1) {
			t.Error("wrong refresh arguments")
		}
		if calls == 1 {
			return "1234-ABCD", nil
		}
		return "5678-EFGH", nil
	})
	items <- whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode}
	for _, expected := range []string{"1234-ABCD", "5678-EFGH"} {
		deadline := time.Now().Add(time.Second * 2)
		for c.authState()["pairingCode"] != expected {
			if time.Now().After(deadline) {
				t.Fatal("missing pairing code")
			}
			time.Sleep(time.Millisecond)
		}
		c.onEvent(c.wa, &events.PairCodeRefresh{ForceManualRefresh: expected == "5678-EFGH"})
	}
	s := c.authState()
	if s["step"] != "phone" || s["pairingCode"] != nil || s["error"] != "PAIRING_EXPIRED" || calls != 2 {
		t.Fatal("manual refresh should require user action")
	}
}

func TestLinkFailureCategories(t *testing.T) {
	for status, want := range map[int]string{429: "WA_LIMIT", 403: "WA_REJECTED", 400: "WA_REQUEST", 503: "WA_UNAVAILABLE", 499: "WA_PAIRING"} {
		if got := linkFailure(&whatsmeow.IQError{Code: status, Text: "private"}); got != want {
			t.Errorf("status %d: %s", status, got)
		}
	}
}
