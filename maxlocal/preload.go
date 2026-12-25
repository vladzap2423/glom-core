package maxlocal

import (
	"sort"
	"time"
)

// Bound the work per connection, including subsequent chat-list pages.
const preloadLimit = 10

type recentChat struct {
	id     string
	unread bool
	stamp  int64
}

type preloadQueue struct {
	recent    []recentChat
	attempted int
	yield     bool
	next      time.Time
}

func (q *preloadQueue) offer(chat fields) {
	id := identifier(chat["id"])
	if _, ok := number(id); !ok || q.attempted >= preloadLimit {
		return
	}
	unread, _ := number(chat["newMessages"])
	stamp, _ := number(chat["lastEventTime"])
	if last, _ := number(object(chat["lastMessage"])["time"]); last > stamp {
		stamp = last
	}
	if stamp <= 0 && unread <= 0 {
		return
	}
	for i, item := range q.recent {
		if item.id == id {
			q.recent = append(q.recent[:i], q.recent[i+1:]...)
			break
		}
	}
	q.recent = append(q.recent, recentChat{id, unread > 0, stamp})
	sort.SliceStable(q.recent, func(i, j int) bool {
		a, b := q.recent[i], q.recent[j]
		if a.unread != b.unread {
			return a.unread
		}
		return a.stamp > b.stamp
	})
	q.recent = q.recent[:min(len(q.recent), preloadLimit-q.attempted)]
}

// Called only from the provider loop. Never change activeChat, issue a read
// receipt, or enqueue an older page when preloading a conversation.
func (c *Client) preloadOne(now time.Time) bool {
	q := &c.preload
	if now.Before(q.next) {
		return false
	}
	for len(q.recent) > 0 {
		id := q.recent[0].id
		q.recent = q.recent[1:]
		state := c.pages[id]
		if state.loaded || now.Before(state.retry) {
			continue
		}
		q.attempted++
		// Leave time for the interactive socket to service live changes.
		q.next = now.Add(3 * time.Second)
		if err := c.fetchPage(id, -1, 50); err != nil {
			// Leave manual opening available; don't retry other chats in a tight loop.
			q.next = time.Now().Add(15 * time.Second)
		}
		return true
	}
	return false
}
