package maxlocal

import "testing"

func TestStoredReaction(t *testing.T) {
	c, err := newClient(t.TempDir(), "reaction", make([]byte, 32), "ws://127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err = c.history.Put("3", fields{"time": 100, "id": "2", "body": "Видеозвонок", "reactions": []fields{{"emoji": "👍", "count": 2}}}); err != nil {
		t.Fatal(err)
	}
	for _, emoji := range []string{"👍", "👍", "🔥"} {
		if _, err = c.saveReaction("3", "2", emoji, fields{}); err != nil {
			t.Fatal(err)
		}
		item, err := c.history.Get("3", "2")
		if err != nil || item["body"] != "Видеозвонок" {
			t.Fatal(item, err)
		}
		rows := list(item["reactions"])
		want := int64(3)
		if emoji == "🔥" {
			want = 2
			if len(rows) != 2 || object(rows[1])["emoji"] != emoji {
				t.Fatal(rows)
			}
		}
		if n, _ := number(object(rows[0])["count"]); n != want {
			t.Fatal(rows)
		}
	}
	result, err := c.saveReaction("3", "2", "🔥", fields{"reactionInfo": fields{"counters": []any{fields{"reaction": fields{"id": "🔥"}, "count": 9}}}})
	if err != nil || result["reactions"].([]fields)[0]["count"] != int64(9) {
		t.Fatal(result, err)
	}
}
