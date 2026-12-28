package maxlocal

import "testing"

func TestOwnServerMessageAccepted(t *testing.T) {
	c := &Client{session: session{Account: "1"}}
	for _, sender := range []string{"1", "2", ""} {
		row := c.messageRow("-7", fields{"sender": sender, "time": 123, "id": 123}, false)
		if sender == "1" {
			if row["_delivery"] != "accepted" || row["_own"] != true {
				t.Fatal("missing acceptance")
			}
		} else if row["_delivery"] != nil || row["_own"] == true {
			t.Fatal("false acceptance")
		}
	}
}

func TestMAXCallPreview(t *testing.T) {
	c := &Client{session: session{Account: "1"}}
	for _, tc := range []struct{ kind, outcome, want string }{
		{"VIDEO", "HUNGUP", "Видеозвонок · 1:05"}, {"AUDIO", "REJECTED", "Аудиозвонок · отклонён"}, {"VIDEO", "MISSED", "Видеозвонок · пропущен"},
	} {
		row := c.messageRow("-7", fields{"sender": "2", "id": 123, "time": 123, "attaches": []any{fields{"_type": "CALL", "callType": tc.kind, "duration": 65000, "hangupType": tc.outcome}}}, false)
		if row["body"] != tc.want {
			t.Fatal(row["body"])
		}
	}
}
