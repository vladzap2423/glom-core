package maxlocal

import (
	"testing"
	"time"
)

func TestVisibleAuthorRetriesMissingProfile(t *testing.T) {
	c, err := newClient(t.TempDir(), "group-names", make([]byte, 32), "ws://localhost")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	for i := 1; i <= 200; i++ {
		c.resolveAuthor(identifier(i), "")
	}
	c.acceptNames(now, []int64{1, 2}, fields{"contacts": []any{fields{"id": 2, "names": []any{fields{"name": "Ирина"}}}}}, nil)
	if c.resolveAuthor("2", "") != "Ирина" {
		t.Fatal("missing matched name")
	}
	c.visibleAuthor("1", "")
	ids := c.nextNameBatch(now)
	if len(ids) != 1 || ids[0] != 1 {
		t.Fatal("missing author was blocked behind preloads")
	}
	c.acceptNames(now, ids, fields{"contactInfos": fields{"1": fields{"contact": fields{"firstName": "Анна", "lastName": "К."}}}}, nil)
	if c.visibleAuthor("1", "") != "Анна К." {
		t.Fatal("missing keyed name")
	}
	c.visibleAuthor("3", "")
	c.visibleAuthor("4", "")
	c.acceptNames(now, []int64{3, 4}, fields{}, nil)
	ids = c.nextNameBatch(now.Add(time.Second))
	if len(ids) != 1 || (ids[0] != 3 && ids[0] != 4) {
		t.Fatal("missing single retry")
	}
	c.acceptNames(now, ids, fields{}, nil)
	id := identifier(ids[0])
	c.visibleAuthor(id, "")
	if c.missingNames[id].after.Before(now.Add(time.Minute)) {
		t.Fatal("repeated private lookup")
	}
	c.acceptNames(now, []int64{5}, fields{"error": "unavailable", "contacts": []any{fields{"id": 5, "name": "Ignored"}}}, nil)
	if c.contacts["5"] != nil || c.missingNames["5"].after != now.Add(time.Minute) {
		t.Fatal("failed response treated as valid")
	}
}
