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
