package maxlocal

import (
	"maps"
	"strings"
	"time"
)

type nameLookup struct {
	after           time.Time
	visible, single bool
}

func contactLabel(contact fields) (string, int) {
	var best string
	rank := 0
	names := list(contact["names"])
	if len(names) == 0 {
		names = []any{contact}
	}
	for _, raw := range names {
		entry := object(raw)
		name := strings.TrimSpace(text(entry["name"]))
		if name == "" {
			name = strings.TrimSpace(text(entry["firstName"]) + " " + text(entry["lastName"]))
		}
		if name == "" {
			continue
		}
		priority := 1
		switch text(entry["type"]) {
		case "LOCAL", "CONTACT", "PHONE_BOOK":
			priority = 3
		case "ONEME", "PROFILE":
			priority = 2
		}
		if priority > rank {
			best, rank = name, priority
		}
	}
	return best, rank
}

func contactName(contact fields) string { name, _ := contactLabel(contact); return name }

func (c *Client) putContact(item fields) string {
	if value := object(item["contact"]); value != nil {
		item = value
	}
	id := identifier(item["id"])
	if n, ok := number(id); !ok || n <= 0 {
		return ""
	}
	old := c.contacts[id]
	before, rank := contactLabel(old)
	_, newRank := contactLabel(item)
	if rank > newRank {
		if old["names"] != nil {
			item["names"] = old["names"]
		} else {
			item["names"] = []any{fields{"name": before}}
		}
	}
	if item["baseUrl"] == nil && old["baseUrl"] != nil {
		item["baseUrl"] = old["baseUrl"]
	}
	c.contacts[id] = item
	if name := contactName(item); name != "" {
		c.cachedNames.Store(id, name)
		delete(c.missingNames, id)
	}
	if before != contactName(item) {
		return id
	}
	return ""
}

func (c *Client) ingestContacts(body fields) {
	changed := map[string]bool{}
	add := func(item fields) {
		if id := c.putContact(item); id != "" {
			changed[id] = true
		}
	}
	for _, k := range []string{"contacts", "contactInfos"} {
		for _, raw := range list(body[k]) {
			add(object(raw))
		}
		// A keyed contact collection may omit the duplicate inner ID.
		for key, raw := range object(body[k]) {
			if n, ok := number(key); !ok || n <= 0 {
				continue
			}
			item := object(raw)
			if contact := object(item["contact"]); contact != nil {
				item = contact
			}
			if item == nil {
				continue
			}
			if id := identifier(item["id"]); id != "" && id != key {
				continue
			}
			item = maps.Clone(item)
			item["id"] = key
			add(item)
		}
	}
	if len(changed) > 0 {
		c.refreshNames(changed)
	}
}

func (c *Client) refreshNames(changed map[string]bool) {
	for id, chat := range c.chats {
		peer := c.dialogPeer(chat)
		if !changed[peer] {
			continue
		}
		if name := contactName(c.contacts[peer]); name != "" {
			_ = c.history.Chat(id, name, -1)
		}
	}
	c.history.NamesChanged()
}

func (c *Client) dialogPeer(chat fields) string {
	kind := text(chat["type"])
	if (kind != "" && kind != "DIALOG") || (kind == "" && text(chat["title"]) != "") {
		return ""
	}
	var peer string
	for id := range object(chat["participants"]) {
		if id != c.session.Account {
			if peer != "" {
				return ""
			}
			peer = id
		}
	}
	if peer == "" && kind == "DIALOG" {
		// MAX dialog IDs are the XOR of the two user IDs.
		self, _ := number(c.session.Account)
		id, _ := number(chat["id"])
		if self > 0 && id > 0 {
			peer = identifier(self ^ id)
		}
	}
	return peer
}

func (c *Client) resolveAuthor(id, fallback string) string {
	if id == "" {
		return fallback
	}
	if id == c.session.Account {
		return "Вы"
	}
	if name := contactName(c.contacts[id]); name != "" {
		return name
	}
	n, ok := number(id)
	if ok && n > 0 {
		if c.missingNames == nil {
			c.missingNames = map[string]nameLookup{}
		}
		if _, queued := c.missingNames[id]; !queued {
			c.missingNames[id] = nameLookup{}
		}
		if fallback == "" || fallback == id {
			return "Участник · " + id[max(0, len(id)-4):]
		}
	}
	return fallback
}

// A message actually being displayed takes precedence over startup preloads.
func (c *Client) visibleAuthor(id, fallback string) string {
	name := c.resolveAuthor(id, fallback)
	if pending, ok := c.missingNames[id]; ok {
		if !pending.visible && pending.single {
			pending.after = time.Time{}
		}
		pending.visible = true
		c.missingNames[id] = pending
	}
	return name
}

func (c *Client) nextNameBatch(now time.Time) []int64 {
	for _, priority := range []bool{true, false} {
		var ids []int64
		for id, pending := range c.missingNames {
			if pending.visible != priority || now.Before(pending.after) {
				continue
			}
			n, ok := number(id)
			if !ok || n <= 0 {
				continue
			}
			if pending.single && pending.visible {
				return []int64{n}
			}
			ids = append(ids, n)
			if len(ids) == 50 {
				break
			}
		}
		if len(ids) > 0 {
			return ids
		}
	}
	return nil
}

func (c *Client) fetchNames(now time.Time) bool {
	if len(c.missingNames) == 0 || now.Before(c.namesAfter) {
		return false
	}
	ids := c.nextNameBatch(now)
	if len(ids) == 0 {
		c.namesAfter = now.Add(time.Second)
		return false
	}
	c.namesAfter = now.Add(750 * time.Millisecond)
	result, err := c.w.invoke(c.ctx, 32, fields{"contactIds": ids})
	c.acceptNames(now, ids, result, err)
	return true
}

func (c *Client) acceptNames(now time.Time, ids []int64, result fields, err error) {
	failed := err != nil || result["error"] != nil && result["error"] != ""
	if failed {
		c.namesAfter = now.Add(10 * time.Second)
	} else {
		c.ingestContacts(result)
	}
	for _, n := range ids {
		id := identifier(n)
		pending, missing := c.missingNames[id]
		if !missing {
			continue
		}
		switch {
		case failed:
			pending.after = now.Add(time.Minute)
			pending.single = false
		case len(ids) > 1 && pending.visible:
			// Isolate an omitted author once. Never loop on a private profile.
			pending.after = now.Add(time.Second)
			pending.single = true
		default:
			pending.after = now.Add(30 * time.Minute)
			pending.single = len(ids) > 1
		}
		c.missingNames[id] = pending
	}
}
