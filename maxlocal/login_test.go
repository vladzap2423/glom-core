package maxlocal

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
)

func TestLoginProfileValidation(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second fields
		want          string
	}{
		{"missing", fields{}, nil, "MAX_PROFILE_MISSING"},
		{"invalid-id", fields{"profile": fields{"contact": fields{"id": -5}}}, nil, "MAX_PROFILE_ID"},
		{"body-error", fields{"error": "unknown", "message": "private fixture"}, nil, "MAX_LOGIN_REJECTED"},
		{"split-rejected", fields{"login2Flags": fields{"profileEnabled": true}}, fields{"error": "unknown", "message": "private fixture"}, "MAX_LOGIN2_REJECTED"},
		{"split-conflict", fields{"profile": fields{"contact": fields{"id": 123}}, "login2Flags": fields{"profileEnabled": true}}, fields{"profile": fields{"contact": fields{"id": 456}}}, "MAX_PROFILE_CHANGED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				u := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
				conn, err := u.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				for {
					_, b, err := conn.ReadMessage()
					if err != nil {
						return
					}
					req, err := decodeFrame(b)
					if err != nil {
						t.Error(err)
						return
					}
					var data fields
					switch req.opcode {
					case 19:
						data = tc.first
					case 8:
						data = tc.second
						if n, _ := number(req.body["contactsSync"]); n != -1 || req.body["configHash"] != emptyConfigHash || req.body["needProfile"] != true {
							t.Error("wrong bootstrap defaults")
						}
					default:
						t.Error("unexpected request")
						return
					}
					out, err := (frame{seq: req.seq, opcode: req.opcode, command: 1, body: data}).encode()
					if err != nil {
						t.Error(err)
						return
					}
					if err = conn.WriteMessage(websocket.BinaryMessage, out); err != nil {
						return
					}
				}
			}))
			defer server.Close()
			ctx := context.Background()
			w, err := connect(ctx, "ws"+strings.TrimPrefix(server.URL, "http"))
			if err != nil {
				t.Fatal(err)
			}
			defer w.conn.Close()
			c := Client{ctx: ctx, w: w}
			err = c.login("fixture")
			if err == nil || sessionFailureCode(err) != tc.want || c.ready || c.session.Token != "" {
				t.Fatal("unexpected session state", err)
			}
			if strings.Contains(err.Error(), "private") {
				t.Fatal("leaked server details")
			}
			var rejection apiError
			if strings.HasSuffix(tc.want, "REJECTED") && !errors.As(err, &rejection) {
				t.Fatal("lost rejection classification")
			}
		})
	}
}

func TestAccountPhoneUsesConfirmedProfileContact(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile fields
		want    string
	}{
		{"valid", fields{"contact": fields{"id": 71, "phone": "+1 (202) 555-0147"}}, "+12025550147"},
		{"numeric", fields{"contact": fields{"id": 71, "phone": int64(12025550147)}}, "+12025550147"},
		{"missing", fields{"contact": fields{"id": 71}}, ""},
		{"invalid", fields{"contact": fields{"id": 71, "phone": "private-invalid"}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := profilePhone(fields{"profile": tc.profile})
			if got != tc.want {
				t.Fatalf("profilePhone() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestSessionProfilePhonePreservesOnlySameConfirmedAccount(t *testing.T) {
	current := session{Account: "71", Phone: "+12025550147"}
	if got := sessionProfilePhone(fields{"profile": fields{"contact": fields{"id": 71}}}, "71", current); got != "+12025550147" {
		t.Fatalf("same-account phone was not preserved: %q", got)
	}
	if got := sessionProfilePhone(fields{"profile": fields{"contact": fields{"id": 71}}}, "72", current); got != "" {
		t.Fatalf("phone crossed account boundary: %q", got)
	}
}

func TestAccountPhoneOperation(t *testing.T) {
	c := &Client{ctx: context.Background(), session: session{Account: "71", Phone: "+12025550147"}}
	got, err := c.Call("accountPhone", fields{})
	if err != nil || object(got)["phone"] != "+12025550147" {
		t.Fatalf("accountPhone returned %v, %v", got, err)
	}
	c.session.Phone = ""
	got, err = c.Call("accountPhone", fields{})
	if err != nil || len(object(got)) != 0 {
		t.Fatalf("missing phone returned %v, %v", got, err)
	}
	c.session = session{Account: "71"}
	got, err = c.Call("accountPhone", fields{})
	if err != nil || len(object(got)) != 0 {
		t.Fatalf("account ID was exposed as phone: %v, %v", got, err)
	}
}
