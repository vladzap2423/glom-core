package history

import (
	"database/sql"
	"strconv"
	"testing"
)

func TestHistoricalPage(t *testing.T) {
	s, err := Open(t.TempDir(), "slot", "MAX", make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(s.Chat("a", "Chat", 2))
	check(s.Put("a", M{"id": "old", "time": 1}))
	before := s.feed.Cursor()
	page := []M{{"id": "old", "_removed": true}, {"id": "old", "time": 1}, {"id": "b", "time": 2, "body": "Проверка", "_unread": true}}
	if s.PutPage("a", append(page, M{"id": "invalid"})) == nil {
		t.Fatal("accepted malformed page")
	}
	if s.feed.Cursor() != before {
		t.Fatal("notified before commit")
	}
	_, err = s.Get("a", "old")
	check(err)
	if _, err = s.Get("a", "b"); err != sql.ErrNoRows {
		t.Fatal("partial page")
	}
	check(s.PutPage("a", page))
	if before == s.feed.Cursor() {
		t.Fatal("no notification")
	}
	if _, err = s.Get("a", "old"); err != sql.ErrNoRows {
		t.Fatal("replayed deleted message")
	}
	rows, err := s.Call("chats", M{})
	check(err)
	if rows.([]M)[0]["unread"] != 2 {
		t.Fatal("historical page changed unread")
	}
	matches, err := s.Call("search", M{"query": "проверка"})
	check(err)
	if len(matches.([]M)) != 1 {
		t.Fatal(matches)
	}
	before = s.feed.Cursor()
	check(s.PutPage("a", page))
	if before != s.feed.Cursor() {
		t.Fatal("duplicate page notification")
	}
}

func BenchmarkHistoricalPage(b *testing.B) {
	for _, method := range []string{"Put", "PutPage"} {
		b.Run(method, func(b *testing.B) {
			s, err := Open(b.TempDir(), "slot", "MAX", make([]byte, 32))
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			page := make([]M, 100)
			for i := range page {
				page[i] = M{"id": strconv.Itoa(i), "time": i, "author": "Анна", "body": "Привет! Как дела?", "files": []any{}, "reactions": []any{}}
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				chat := strconv.Itoa(i)
				if method == "Put" {
					for _, m := range page {
						if err := s.Put(chat, m); err != nil {
							b.Fatal(err)
						}
					}
				} else if err := s.PutPage(chat, page); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
