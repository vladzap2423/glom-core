package maxlocal

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gorilla/websocket"
)

func TestPhoneAuth(t *testing.T) {
	for _, requirePassword := range []bool{false, true} {
		name := "code"
		if requirePassword {
			name = "password"
		}
		t.Run(name, func(t *testing.T) {
			testPhoneAuth(t, requirePassword)
		})
	}
}

func testPhoneAuth(t *testing.T, requirePassword bool) {
	t.Helper()
	var requests, answers, verifications, passwords, logins, bootstraps atomic.Int32
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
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
				verifications.Add(1)
				if request.body["source"] != "auth" {
					t.Error("unexpected verification source")
				}
				switch request.body["identifier"] {
				case "+12025550126":
					response.body = fields{"error": "PASSWORD_REQUIRED"}
				case "+12025550124":
					response.body = fields{"link": "https://example.com/invalid"}
				case "+12025550125":
					return
				case "+12025550123":
					response.command = 3
					response.body = fields{"error": "TOO_MANY_REQUESTS", "message": "secret +12025550123"}
				default:
					if request.body["identifier"] != "+79991234567" {
						t.Error("unexpected verification identifier")
					}
					response.body = fields{"link": "https://id.vk.ru/not_robot_captcha?domain=web.max.ru&session_token=example"}
				}
			case 17:
				if request.body["captchaToken"] != "user-proof" || request.body["language"] != "ru" {
					t.Error("unexpected verification proof")
				}
				switch request.body["phone"] {
				case "+12025550126":
					response.body = fields{"error": "PASSWORD_REQUIRED"}
				case "+12025550124":
					response.body = fields{"unexpected": "secret"}
					break
				case "+12025550125":
					return
				case "+12025550123":
					response.command = 3
					response.body = fields{"error": "TOO_MANY_REQUESTS", "message": "secret +12025550123"}
				default:
					requests.Add(1)
					if request.body["phone"] != "+79991234567" || request.body["type"] != "START_AUTH" {
						t.Error("unexpected SMS request")
					}
					response.body = fields{"token": "sms-token", "codeLength": 6}
				}
			case 18:
				answers.Add(1)
				if request.body["token"] != "sms-token" || request.body["authTokenType"] != "CHECK_CODE" {
					t.Error("unexpected SMS check")
				}
				if request.body["verifyCode"] != "012345" {
					response.command = 3
					response.body = fields{"error": "INVALID_CODE"}
				} else if requirePassword {
					response.body = fields{"passwordChallenge": fields{"trackId": "password-track"}}
				} else {
					response.body = fields{"tokenAttrs": fields{"LOGIN": fields{"token": "session-token"}}}
				}
			case 115:
				passwords.Add(1)
				if request.body["password"] == "bad" {
					response.command = 3
					response.body = fields{"error": "INVALID_PASSWORD", "message": "private fixture"}
					break
				}
				if request.body["password"] == "bad-body" {
					response.body = fields{"error": "auth.password.invalid", "tokenAttrs": fields{"LOGIN": fields{"token": "never-use"}}}
					break
				}
				if !requirePassword || request.body["trackId"] != "password-track" || request.body["password"] != " Пример!я🌊 " {
					t.Error("unexpected password check")
				}
				response.body = fields{"tokenAttrs": fields{"LOGIN": fields{"token": "session-token"}}}
			case 19:
				login := logins.Add(1)
				wantToken := "session-token"
				if requirePassword && login > 1 {
					wantToken = "rotated-session-token"
				}
				if request.body["token"] != wantToken {
					t.Errorf("login %d used the wrong session token", login)
				}
				if requirePassword {
					response.body = fields{
						"login2Flags": fields{"profileEnabled": true, "contactEnabled": true, "configEnabled": true},
						"time":        int64(123456),
						"config":      fields{"hash": "test-hash"},
						"token":       "rotated-session-token",
					}
				} else {
					response.body = fields{"profile": fields{"contact": fields{"id": 99}}}
				}
			case 8:
				bootstraps.Add(1)
				contactsSync, ok := number(request.body["contactsSync"])
				if !requirePassword || request.body["needProfile"] != true ||
					request.body["configHash"] != "test-hash" || !ok || contactsSync != 123456 {
					t.Error("unexpected login2 bootstrap request")
				}
				response.body = fields{
					"profile": fields{"contact": fields{"id": 99}},
					"contactInfos": []fields{
						{"contact": fields{"id": 88, "names": []fields{{"name": "Fixture contact"}}}},
					},
				}
			default:
				t.Errorf("unexpected opcode %d", request.opcode)
				return
			}
			if requirePassword && (request.opcode == 19 || request.opcode == 8) {
				// Exercise the selective decoder through password login and
				// session restore, including token rotation and LOGIN2 contacts.
				response.body["featureFlags"] = map[bool]string{true: "optional"}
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
	dir := t.TempDir()
	address := "ws" + strings.TrimPrefix(server.URL, "http")
	key := make([]byte, 32)
	client, err := newClient(dir, "phone-slot", key, address)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { client.Close() }()

	expect := func(op, want string, parameters fields) {
		t.Helper()
		value, err := client.Call("auth", fields{"op": op, "fields": parameters})
		if err != nil || object(value)["step"] != want {
			t.Fatalf("%s produced step %v, want %s, error %v", op, object(value)["step"], want, err)
		}
	}
	phoneEntry := fields{"method": "phone"}
	phoneNumber := fields{"method": "phone", "phone": "+7 (999) 123-45-67"}
	cancel := fields{"method": "cancel"}
	expect("begin", "phone", phoneEntry)
	if requests.Load() != 0 {
		t.Fatal("opening phone entry requested a code")
	}
	for _, tc := range []struct{ number, want string }{{"+12", "MAX_NUMBER"}, {"+12025550123", "MAX_LIMIT"}, {"+12025550124", "MAX_RESPONSE"}, {"+12025550125", "MAX_INTERRUPTED"}, {"+12025550126", "MAX_PASSWORD_SETUP"}} {
		value, err := client.Call("auth", fields{"op": "begin", "fields": fields{"method": "phone", "phone": tc.number}})
		state := object(value)
		if err != nil || state["error"] != tc.want || state["step"] != "phone" || text(state["note"]) == "" || strings.Contains(text(state["note"]), "secret") || strings.Contains(text(state["note"]), tc.number) {
			t.Fatal("missing or unsafe phone failure")
		}
	}
	expect("begin", "max-verify", phoneNumber)
	value, err := client.Call("auth", fields{"op": "poll", "fields": nil})
	if err != nil || object(value)["verificationUrl"] != "https://id.vk.ru/not_robot_captcha?domain=web.max.ru&session_token=example" {
		t.Fatal("missing verification URL")
	}
	expect("begin", "max-verify", phoneNumber)
	beforeDuplicate := verifications.Load()
	expect("begin", "max-verify", phoneNumber)
	if verifications.Load() != beforeDuplicate {
		t.Fatal("duplicate submission requested another verification")
	}
	expect("begin", "phone", cancel)
	if _, err := client.Call("auth", fields{"op": "answer", "fields": fields{"captchaToken": "user-proof"}}); err == nil {
		t.Fatal("accepted verification for a cancelled challenge")
	}
	expect("begin", "max-verify", phoneNumber)
	expect("answer", "max-code", fields{"captchaToken": "user-proof"})
	expect("poll", "max-code", nil)
	if requests.Load() != 1 {
		t.Fatal("poll or duplicate submission requested another SMS")
	}
	expect("begin", "phone", cancel)
	if _, err := client.Call("auth", fields{"op": "answer", "fields": fields{"code": "012345"}}); err == nil {
		t.Fatal("accepted answer for a cancelled challenge")
	}
	expect("begin", "max-verify", phoneNumber)
	expect("answer", "max-code", fields{"captchaToken": "user-proof"})
	for _, code := range []string{"abc", "012346"} {
		if _, err := client.Call("auth", fields{"op": "answer", "fields": fields{"code": code}}); err == nil {
			t.Fatal("accepted an invalid code")
		}
		expect("poll", "max-code", nil)
	}
	if answers.Load() != 1 {
		t.Fatal("invalid local input reached MAX")
	}
	client.mu.Lock()
	client.connectionLost()
	client.mu.Unlock()
	expect("begin", "max-code", phoneNumber)
	if requirePassword {
		expect("answer", "max-password", fields{"code": "012345"})
		client.mu.Lock()
		client.connectionLost()
		client.mu.Unlock()
		for _, pass := range []string{"bad", "bad-body"} {
			v, err := client.Call("auth", fields{"op": "answer", "fields": fields{"password": pass}})
			if err != nil || object(v)["error"] != "MAX_PASSWORD_INVALID" || object(v)["step"] != "max-password" || strings.Contains(text(object(v)["note"]), "private") {
				t.Fatal("invalid password handling")
			}
		}
		expect("answer", "ready", fields{"password": " Пример!я🌊 "})
	} else {
		expect("answer", "ready", fields{"code": "012345"})
	}
	expect("begin", "ready", cancel)
	expect("begin", "ready", phoneNumber)

	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	client, err = newClient(dir, "phone-slot", key, address)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, client, func(state fields) bool { return state["step"] == "ready" })
	expect("begin", "ready", phoneEntry)
	if requirePassword {
		client.mu.Lock()
		account := client.session.Account
		contact := contactName(client.contacts["88"])
		client.mu.Unlock()
		if account != "99" || contact != "Fixture contact" {
			t.Fatal("login2 restore did not populate the profile and contact info")
		}
	}
	if requests.Load() != 2 {
		t.Fatal("paired session issued a new code")
	}
	if answers.Load() != 2 {
		t.Fatal("paired session replayed the SMS code")
	}
	var wantPasswords, wantBootstraps int32
	if requirePassword {
		wantPasswords, wantBootstraps = 3, 2
	}
	if got := passwords.Load(); got != wantPasswords {
		t.Errorf("got %d password submissions, want %d", got, wantPasswords)
	}
	if got := logins.Load(); got != 2 {
		t.Errorf("got %d login attempts, want initial login and session restore", got)
	}
	if got := bootstraps.Load(); got != wantBootstraps {
		t.Errorf("got %d login2 bootstrap requests, want %d", got, wantBootstraps)
	}
}

func TestPhoneRejectionReasons(t *testing.T) {
	for raw, want := range map[string]string{
		"auth:FAIL_LOGIN_PASSWORD_REQUIRED": "MAX_PASSWORD_SETUP",
		"api:client.version-too-old":        "MAX_UPDATE",
		"api:CAPTCHA_REQUIRED":              "MAX_VERIFY",
		"auth:auth.disabled":                "MAX_UNAVAILABLE",
		"auth:unknown reason":               "MAX_REJECTED",
	} {
		if got := rejectionCode(apiError{code: raw}); got != want {
			t.Fatalf("got %s, expected %s", got, want)
		}
	}
}

func TestVerificationURL(t *testing.T) {
	const base = "https://id.vk.ru/not_robot_captcha?domain=web.max.ru&session_token=example"
	if !validVerificationURL(base + "&blank=1&variant=popup") {
		t.Fatal("valid provider URL rejected")
	}
	for _, bad := range []string{
		strings.Replace(base, "https", "http", 1),
		strings.Replace(base, "id.vk.ru", "id.vk.ru.example.com", 1),
		strings.Replace(base, "id.vk.ru", "name@id.vk.ru", 1),
		strings.Replace(base, "id.vk.ru", "id.vk.ru:8080", 1),
		strings.Replace(base, "web.max.ru", "other.example", 1),
		strings.Replace(base, "not_robot_captcha", "redirect", 1),
		strings.TrimSuffix(base, "example"), base + "&session_token=duplicate", base + "#fragment",
	} {
		if validVerificationURL(bad) {
			t.Fatal("unexpected challenge URL accepted")
		}
	}
}
