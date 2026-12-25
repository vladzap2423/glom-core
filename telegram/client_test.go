package telegram

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
)

type contractTransport struct {
	mu    sync.Mutex
	do    func(context.Context, string, map[string]any) (map[string]any, error)
	calls []string
}

func (f *contractTransport) Do(ctx context.Context, method string, fields map[string]any) (map[string]any, error) {
	f.mu.Lock()
	f.calls = append(f.calls, method)
	f.mu.Unlock()
	if f.do != nil {
		return f.do(ctx, method, fields)
	}
	return obj{}, nil
}
func (*contractTransport) Close() error { return nil }

func contractClient(t *testing.T, slot string) *Client {
	t.Helper()
	c, err := newClient(t.TempDir(), slot, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}
func authState(name string) obj {
	return obj{"@type": "updateAuthorizationState", "authorization_state": obj{"@type": name}}
}

func TestContractAuthPreservesInput(t *testing.T) {
	cases := []struct {
		state, method, field, value string
		want                        any
	}{
		{"authorizationStateWaitPhoneNumber", "setAuthenticationPhoneNumber", "phone", " +1 (202) 555-0123 ", "+12025550123"},
		{"authorizationStateWaitCode", "checkAuthenticationCode", "code", " 004207 ", "004207"},
		{"authorizationStateWaitPassword", "checkAuthenticationPassword", "password", " pass word ", " pass word "},
	}
	for _, tc := range cases {
		t.Run(tc.field, func(t *testing.T) {
			c := contractClient(t, "slot")
			c.authState = tc.state
			f := &contractTransport{do: func(_ context.Context, method string, fields map[string]any) (map[string]any, error) {
				if method == "getAuthorizationState" {
					return obj{"@type": tc.state}, nil
				}
				if method != tc.method {
					t.Fatalf("method %s", method)
				}
				got := fields[tc.field]
				if tc.field == "phone" {
					got = fields["phone_number"]
				}
				if got != tc.want {
					t.Fatalf("input=%#v want %#v", got, tc.want)
				}
				return obj{}, nil
			}}
			c.td = f
			_, err := c.Call("auth", obj{"op": "answer", "fields": obj{tc.field: tc.value}})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestContractAuthQR(t *testing.T) {
	c := contractClient(t, "slot")
	c.authState = "authorizationStateWaitPhoneNumber"
	requested := false
	f := &contractTransport{do: func(_ context.Context, method string, fields map[string]any) (map[string]any, error) {
		switch method {
		case "getAuthorizationState":
			if requested {
				return obj{"@type": "authorizationStateWaitOtherDeviceConfirmation", "link": "tg://login?token=example"}, nil
			}
			return obj{"@type": "authorizationStateWaitPhoneNumber"}, nil
		case "requestQrCodeAuthentication":
			requested = true
			if len(list(fields["other_user_ids"])) != 0 {
				t.Fatal("unexpected QR users")
			}
			return obj{}, nil
		default:
			t.Fatalf("unexpected method %s", method)
		}
		return nil, nil
	}}
	c.td = f
	result, err := c.Call("auth", obj{"op": "begin", "fields": obj{"qr": "true"}})
	if !strings.HasPrefix(str(object(result)["qr"]), "data:image/png;base64,iVBOR") {
		t.Fatal("missing QR image")
	}
	if err != nil {
		t.Fatal(err)
	}
}

func TestContractScopedKeyAndFeed(t *testing.T) {
	c := contractClient(t, "one")
	c.authState = "authorizationStateReady"
	c.td = &contractTransport{}
	if _, err := c.Call("send", obj{"key": core.Scope{Source: source, Slot: "two"}.Key("9"), "text": "synthetic"}); !errors.Is(err, invalid) {
		t.Fatalf("foreign key: %v", err)
	}
	c.update(obj{"@type": "updateMessageContent", "chat_id": 17})
	v, err := c.Watch(context.Background(), obj{"waitMs": 0, "details": true})
	if err != nil {
		t.Fatal(err)
	}
	if v.(obj)["changed"] == false {
		t.Fatal("feed update was not published")
	}
}

func TestContractSendConfirmationBeforeReply(t *testing.T) {
	c := contractClient(t, "slot")
	c.authState = "authorizationStateReady"
	f := &contractTransport{do: func(_ context.Context, method string, _ map[string]any) (map[string]any, error) {
		if method != "sendMessage" {
			t.Fatalf("unexpected method %s", method)
		}
		c.update(obj{"@type": "updateMessageSendSucceeded", "old_message_id": 31, "message": obj{"chat_id": 7, "id": 32}})
		return obj{"chat_id": 7, "id": 31, "sending_state": obj{"@type": "messageSendingStatePending"}}, nil
	}}
	c.td = f
	got, err := c.submit(context.Background(), "sendMessage", 7, obj{})
	if err != nil {
		t.Fatal(err)
	}
	if got.(obj)["receipt"] != "accepted" {
		t.Fatalf("unexpected result %#v", got)
	}
}

func TestContractWrongChatAndCancelledSendAreUnconfirmed(t *testing.T) {
	c := contractClient(t, "slot")
	c.authState = "authorizationStateReady"
	f := &contractTransport{do: func(_ context.Context, _ string, _ map[string]any) (map[string]any, error) {
		c.update(obj{"@type": "updateMessageSendSucceeded", "old_message_id": 41, "message": obj{"chat_id": 99, "id": 42}})
		return obj{"chat_id": 7, "id": 41, "sending_state": obj{"@type": "messageSendingStatePending"}}, nil
	}}
	c.td = f
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err := c.submit(ctx, "sendMessage", 7, obj{})
	if err == nil || err.Error() != "SEND_UNCONFIRMED" {
		t.Fatalf("got %v", err)
	}
}

func TestContractAuthenticatedDispatchIsAccountScoped(t *testing.T) {
	c1 := contractClient(t, "one")
	c1.authState, c1.connection = "authorizationStateReady", "connectionStateReady"
	chat := int64(7)
	c1.td = &contractTransport{do: func(_ context.Context, method string, fields map[string]any) (map[string]any, error) {
		switch method {
		case "getMe":
			return obj{"id": int64(100)}, nil
		case "getChat":
			return obj{"id": chat, "type": obj{"@type": "chatTypePrivate"}}, nil
		case "sendMessage":
			c1.update(obj{"@type": "updateMessageSendSucceeded", "old_message_id": 51, "message": obj{"chat_id": chat, "id": 52}})
			return obj{"chat_id": chat, "id": int64(51), "sending_state": obj{"@type": "messageSendingStatePending"}}, nil
		default:
			t.Fatalf("unexpected method %s", method)
			return nil, nil
		}
	}}
	key := c1.scope.Key("7")
	if _, err := c1.Call("enqueue", obj{"key": key, "requestId": "synthetic-1", "text": "test fixture"}); err != nil {
		t.Fatal(err)
	}

	c2 := contractClient(t, "two")
	c2.authState, c2.connection = "authorizationStateReady", "connectionStateReady"
	c2Calls := 0
	c2.td = &contractTransport{do: func(_ context.Context, method string, _ map[string]any) (map[string]any, error) {
		if method == "sendMessage" {
			c2Calls++
		}
		if method == "getMe" {
			return obj{"id": int64(100)}, nil
		}
		return obj{}, nil
	}}
	if sent, err := c2.dispatch(); err != nil || sent {
		t.Fatalf("other account dispatch: %v %v", sent, err)
	}
	if c2Calls != 0 {
		t.Fatal("other account sent a queued message")
	}
	if sent, err := c1.dispatch(); err != nil || !sent {
		t.Fatalf("account dispatch: %v %v", sent, err)
	}
	if c2Calls != 0 {
		t.Fatal("other account sent a queued message")
	}
}

func TestDifferentOwnerCannotDispatchAfterReopening(t *testing.T) {
	dir := t.TempDir()
	open := func(id int64) *Client {
		c, err := newClient(dir, "first", make([]byte, 32))
		if err != nil {
			t.Fatal(err)
		}
		c.authState, c.connection = "authorizationStateReady", "connectionStateReady"
		c.td = mediaTransport(func(_ context.Context, op string, _ obj) (obj, error) {
			switch op {
			case "getMe":
				return obj{"id": id}, nil
			case "getChat":
				return obj{"id": 7, "type": obj{"@type": "chatTypePrivate"}}, nil
			default:
				t.Fatal("unexpected dispatch", op)
			}
			return nil, invalid
		})
		return c
	}
	first := open(42)
	if _, err := first.Call("enqueue", obj{"key": first.scope.Key("7"), "requestId": "account-a", "text": "test fixture"}); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second := open(43)
	defer second.Close()
	if worked, err := second.dispatch(); err != nil || worked {
		t.Fatal("wrong owner dispatched", worked, err)
	}
	if _, err := second.Call("outbox", obj{}); err == nil || err.Error() != "ACCOUNT_CHANGED" {
		t.Fatal("wrong owner saw queued data", err)
	}
}

func TestLocalHistoryHandlesInclusivePagesAndReadGuard(t *testing.T) {
	c := contractClient(t, "slot")
	c.authState = "authorizationStateReady"
	key := c.scope.Key("-9")
	calls := 0
	c.td = mediaTransport(func(_ context.Context, op string, args obj) (obj, error) {
		switch op {
		case "getChat":
			return obj{"id": -9, "type": obj{"@type": "chatTypeSupergroup"}, "last_message": obj{"id": 32}}, nil
		case "getChatHistory":
			if args["only_local"] != true {
				t.Fatal("local history requested remote service")
			}
			cursor := integer(args["from_message_id"])
			if cursor != 30-int64(calls) {
				t.Fatalf("wrong cursor %d", cursor)
			}
			calls++
			f := func(id int64) obj {
				return obj{"chat_id": -9, "id": id, "content": obj{"@type": "messageText", "text": formatted("test")}}
			}
			return obj{"messages": []any{f(cursor), f(cursor - 1), f(cursor - 1)}}, nil
		default:
			t.Fatal("unexpected remote call", op)
		}
		return nil, invalid
	})
	got, err := c.Call("messages", obj{"key": key, "take": 2, "localOnly": true, "before": obj{"row": 30}})
	if err != nil {
		t.Fatal(err)
	}
	rows := got.([]obj)
	if calls != 2 || len(rows) != 2 || rows[0]["id"] != "29" || rows[1]["id"] != "28" {
		t.Fatal("duplicate or skipped messages", rows)
	}
	if _, err := c.Call("markRead", obj{"key": key, "lastId": "31", "remote": true}); err == nil || err.Error() != "CHANGED_CHAT" {
		t.Fatal("stale receipt accepted")
	}
	if _, err := c.Call("markRead", obj{"key": key, "lastId": "32", "remote": false}); err != nil {
		t.Fatal(err)
	}
}
