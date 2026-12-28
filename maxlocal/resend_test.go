package maxlocal

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestPhoneManualResend(t *testing.T) {
	const phone = "+12025550127"
	const proof = "fixture-user-proof"
	const firstToken, nextToken = "fixture-first-token", "fixture-next-token"
	var requests atomic.Int32
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == origin }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			request, err := decodeFrame(data)
			if err != nil {
				t.Error(err)
				return
			}
			response := frame{command: 1, seq: request.seq, opcode: request.opcode, body: fields{}}
			switch request.opcode {
			case 1, 6:
			case 224:
				if request.body["identifier"] != phone {
					t.Error("unexpected verification identifier")
				}
				response.body["link"] = "https://id.vk.ru/not_robot_captcha?domain=web.max.ru&session_token=fixture"
			case 17:
				if request.body["phone"] != phone {
					t.Error("SMS request changed phone")
				}
				switch requests.Add(1) {
				case 1:
					if request.body["type"] != "START_AUTH" || request.body["captchaToken"] != proof {
						t.Error("missing initial verification")
					}
					response.body = fields{
						"token": firstToken, "codeLength": 6, "requestCountLeft": 1,
						"requestMaxDuration": 60000, "altActionDuration": 90000,
					}
				case 2:
					if _, replayed := request.body["captchaToken"]; replayed || request.body["type"] != "RESEND" {
						t.Error("resend replayed verification or used the wrong request type")
					}
					response.body = fields{"token": nextToken, "codeLength": 6, "requestCountLeft": 0}
				default:
					t.Error("unexpected extra SMS request")
					return
				}
			default:
				t.Errorf("unexpected opcode %d", request.opcode)
				return
			}
			encoded, err := response.encode()
			if err != nil {
				t.Error(err)
				return
			}
			if err := conn.WriteMessage(websocket.BinaryMessage, encoded); err != nil {
				return
			}
		}
	}))
	defer server.Close()
	client, err := newClient(t.TempDir(), "resend-slot", make([]byte, 32), "ws"+strings.TrimPrefix(server.URL, "http"))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	value, err := client.Call("auth", fields{"op": "begin", "fields": fields{"method": "phone", "phone": phone}})
	if err != nil || object(value)["step"] != "max-verify" {
		t.Fatal("missing verification challenge")
	}
	expectCode := func(op string, params fields, wantError string, wantRequests int32) fields {
		t.Helper()
		value, err := client.Call("auth", fields{"op": op, "fields": params})
		state := object(value)
		if err != nil || state["step"] != "max-code" || (op == "answer" && text(state["error"]) != wantError) {
			t.Fatalf("%s returned step %v and error %v, expected max-code and %q", op, state["step"], state["error"], wantError)
		}
		encoded, err := json.Marshal(state)
		if err != nil {
			t.Fatal(err)
		}
		for _, secret := range []string{phone[1:], proof, firstToken, nextToken} {
			if strings.Contains(string(encoded), secret) {
				t.Fatal("SMS state exposed private data")
			}
		}
		if got := requests.Load(); got != wantRequests {
			t.Fatalf("got %d SMS requests after %s, want %d", got, op, wantRequests)
		}
		return state
	}
	state := expectCode("answer", fields{"captchaToken": proof}, "", 1)
	length, _ := number(state["codeLength"])
	left, _ := number(state["requestCountLeft"])
	delay, _ := number(state["retryAfterMs"])
	if length != 6 || left != 1 || delay < 85000 || delay > 90000 {
		t.Fatalf("unexpected code length %d, requests left %d, delay %d ms", length, left, delay)
	}
	if _, err := client.Call("auth", fields{"op": "answer", "fields": fields{"resend": "true", "phone": "+12025550999"}}); err == nil {
		t.Fatal("allowed a resend with an arbitrary phone")
	}
	repeated := expectCode("begin", fields{"method": "phone", "phone": phone}, "", 1)
	if remaining, ok := number(repeated["retryAfterMs"]); !ok || remaining <= 0 || remaining > delay {
		t.Fatal("duplicate phone request lost or extended the cooldown")
	}
	resend := fields{"resend": "true"}
	expectCode("answer", resend, "MAX_WAIT", 1)
	client.mu.Lock()
	client.flow.resendAt = time.Now().Add(-time.Second)
	client.mu.Unlock()
	expectCode("poll", nil, "", 1)
	state = expectCode("answer", resend, "", 2)
	if !flag(state["resent"]) {
		t.Fatal("no resend acknowledgement")
	}
	if left, ok := number(state["requestCountLeft"]); !ok || left != 0 {
		t.Fatal("missing exhausted request count")
	}
	expectCode("answer", resend, "MAX_LIMIT", 2)
	client.mu.Lock()
	defer client.mu.Unlock()
	if client.flow.smsToken != nextToken {
		t.Fatal("resend did not replace the SMS token")
	}
}

func TestCodeResponseValidation(t *testing.T) {
	c := &Client{}
	for _, r := range []fields{
		{"token": " ", "codeLength": 6}, {"token": "bad\nvalue", "codeLength": 6},
		{"token": "token-only"}, {"token": "t", "codeLength": 0}, {"token": "t", "codeLength": 17},
		{"token": "t", "codeLength": "6x"}, {"codeLength": 6},
	} {
		if c.acceptCodeRequest("+12025550123", r, false) {
			t.Fatal("unexpected confirmation screen for invalid provider response")
		}
	}
	if !c.acceptCodeRequest("+12025550123", fields{"token": "a", "codeLength": 6, "requestCountLeft": 2, "requestMaxDuration": 120}, false) {
		t.Fatal("valid challenge rejected")
	}
	if c.flow.resendDelay != 2*time.Minute {
		t.Fatal("server delay shortened")
	}
	if c.acceptCodeRequest("+12025550123", fields{"token": "bad"}, true) || c.flow.smsToken != "a" {
		t.Fatal("malformed resend replaced pending code")
	}
	if !c.acceptCodeRequest("+12025550123", fields{"token": "b", "codeLength": 6}, true) {
		t.Fatal("valid resend rejected")
	}
	if left, _ := number(c.state["requestCountLeft"]); left != 1 {
		t.Fatal("lost previous limit")
	}
}
