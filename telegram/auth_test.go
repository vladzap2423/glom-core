package telegram

import (
	"context"
	"errors"
	"testing"
)

func TestDirectAuthResumeOrReplaceChallenge(t *testing.T) {
	for _, tc := range []struct {
		name, state, method, next, step string
		fields                          obj
	}{
		{"restore", "authorizationStateWaitCode", "", "", "code", obj{"method": "phone", "phone": ""}},
		{"connected", "authorizationStateReady", "", "", "ready", obj{"method": "qr"}},
		{"replaceCode", "authorizationStateWaitCode", "requestQrCodeAuthentication", "authorizationStateWaitOtherDeviceConfirmation", "qr", obj{"method": "qr"}},
		{"replacePassword", "authorizationStateWaitPassword", "setAuthenticationPhoneNumber", "authorizationStateWaitCode", "code", obj{"method": "phone", "phone": "+12025550123"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := contractClient(t, "slot")
			state := tc.state
			c.td = &contractTransport{do: func(_ context.Context, method string, args obj) (obj, error) {
				if method == "getAuthorizationState" {
					return obj{"@type": state, "link": "tg://login?token=fixture"}, nil
				}
				if method != tc.method || state != tc.state {
					t.Fatalf("unexpected call %s", method)
				}
				state = tc.next
				return obj{"@type": "ok"}, nil
			}}
			result, err := c.Call("auth", obj{"op": "begin", "fields": tc.fields})
			if err != nil || object(result)["step"] != tc.step {
				t.Fatalf("step=%v err=%v", object(result)["step"], err)
			}
		})
	}
}

func TestDirectAuthConcurrentConfirmation(t *testing.T) {
	for _, tc := range []struct {
		state, step string
		wantError   any
	}{
		{"authorizationStateReady", "ready", nil},
		{"authorizationStateWaitPhoneNumber", "phone", "PHONE_CODE_EXPIRED"},
		{"authorizationStateWaitCode", "code", "PHONE_CODE_EXPIRED"},
	} {
		t.Run(tc.step, func(t *testing.T) {
			c := contractClient(t, "slot")
			c.td = &contractTransport{do: func(_ context.Context, method string, args obj) (obj, error) {
				switch method {
				case "getAuthorizationState":
					return obj{"@type": "authorizationStateWaitCode"}, nil
				case "checkAuthenticationCode":
					c.update(authState(tc.state))
					return nil, errors.New("PHONE_CODE_EXPIRED")
				default:
					t.Fatalf("unexpected call %s", method)
					return nil, invalid
				}
			}}
			result, err := c.Call("auth", obj{"op": "answer", "fields": obj{"code": "004207"}})
			if err != nil || object(result)["step"] != tc.step || object(result)["error"] != tc.wantError {
				t.Fatalf("step=%v error=%v err=%v", object(result)["step"], object(result)["error"], err)
			}
		})
	}
}

func TestDirectAuthInvalidInputsRemainLocal(t *testing.T) {
	c := contractClient(t, "input-slot")
	c.td = &contractTransport{do: func(_ context.Context, method string, args obj) (obj, error) {
		if method != "getAuthorizationState" {
			t.Fatalf("unexpected call %s", method)
		}
		return obj{"@type": "authorizationStateWaitPhoneNumber"}, nil
	}}
	result, err := c.Call("auth", obj{"op": "begin", "fields": obj{"method": "phone", "phone": "not-a-number"}})
	if err != nil || object(result)["step"] != "phone" || object(result)["error"] != "TELEGRAM_PHONE_INVALID" {
		t.Fatalf("unexpected response for malformed input")
	}
	if _, err := form(obj{"@type": "authorizationStateWaitOtherDeviceConfirmation", "link": "tg://login?token="}); err == nil {
		t.Fatal("empty QR token accepted")
	}
}
