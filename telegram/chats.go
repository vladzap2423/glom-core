package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"unicode"

	"github.com/vladzap2423/glom-core/core"
)

func (c *Client) getChat(ctx context.Context, id int64) (obj, error) {
	row, err := c.td.Do(ctx, "getChat", obj{"chat_id": id})
	if err != nil {
		return nil, err
	}
	if integer(row["id"]) != id || id == 0 {
		return nil, notFound
	}
	switch typ(row["type"]) {
	case "chatTypePrivate", "chatTypeBasicGroup", "chatTypeSupergroup":
		return row, nil
	default:
		return nil, unsupported
	}
}

func localData(chat obj) (obj, obj) {
	data := obj{}
	if json.Unmarshal([]byte(str(chat["client_data"])), &data) != nil || data == nil {
		data = obj{}
	}
	p := object(data["glom"])
	if _, ok := data["glom"]; !ok {
		p = object(data["pingvela"])
	}
	if p == nil {
		p = obj{}
		data["glom"] = p
	}
	return data, p
}
func (c *Client) preferences(ctx context.Context, chat int64, op string, in obj) (any, error) {
	c.prefsMu.Lock()
	defer c.prefsMu.Unlock()
	row, err := c.getChat(ctx, chat)
	if err != nil {
		return nil, err
	}
	data, p := localData(row)
	if op == "draft" {
		return obj{"text": str(p["draft"])}, nil
	}
	var result obj
	kind := core.Draft
	if op == "saveDraft" {
		text, ok := in["text"].(string)
		if !ok || len([]rune(text)) > 4000 {
			return nil, invalid
		}
		p["draft"] = text
		result = obj{"text": text}
	} else {
		name, ok := in["name"].(string)
		if !ok || len([]rune(name)) > 80 || strings.IndexFunc(name, unicode.IsControl) >= 0 {
			return nil, invalid
		}
		p["nickname"] = strings.TrimSpace(name)
		kind = core.Chat
		result = obj{"ok": true}
	}
	b, err := json.Marshal(data)
	if err != nil {
		return nil, invalid
	}
	if _, err = c.td.Do(ctx, "setChatClientData", obj{"chat_id": chat, "client_data": string(b)}); err != nil {
		return nil, err
	}
	c.store.Signal(kind, dec(chat))
	return result, nil
}
func (c *Client) chatRow(row obj) obj {
	id := integer(row["id"])
	_, local := localData(row)
	title := str(row["title"])
	nick := str(local["nickname"])
	if nick != "" {
		title = nick
	}
	unread := integer(row["unread_count"])
	r := obj{"id": dec(id), "key": c.scope.Key(dec(id)), "source": source, "account": c.scope.Slot, "title": title, "nickname": nick, "hasGap": false}
	if last := object(row["last_message"]); integer(last["id"]) != 0 {
		lastID := integer(last["id"])
		r["lastId"] = dec(lastID)
		r["lastTime"] = integer(last["date"]) * 1000
		if last["self_destruct_type"] == nil {
			r["preview"] = preview(object(last["content"]))
		}
		c.mu.Lock()
		if c.locallyRead[id] == lastID {
			unread = 0
		}
		c.mu.Unlock()
	}
	r["unread"] = unread
	return r
}
func (c *Client) markRead(ctx context.Context, id int64, in obj) (any, error) {
	row, err := c.getChat(ctx, id)
	if err != nil {
		return nil, err
	}
	last := integer(object(row["last_message"])["id"])
	if (last == 0 && in["lastId"] != nil) || (last != 0 && dec(last) != str(in["lastId"])) {
		return nil, errors.New("CHANGED_CHAT")
	}
	if last != 0 {
		if in["remote"] == true {
			_, err = c.td.Do(ctx, "viewMessages", obj{"chat_id": id, "message_ids": []int64{last}, "source": obj{"@type": "messageSourceChatHistory"}, "force_read": true})
			if err != nil {
				return nil, err
			}
		}
		c.mu.Lock()
		c.locallyRead[id] = last
		c.mu.Unlock()
		c.store.Signal(core.Read, dec(id))
	}
	return obj{"ok": true}, nil
}

func pageSize(in obj, max int) (int, error) {
	if in["take"] == nil {
		return 60, nil
	}
	n := integer(in["take"])
	if n < 1 || n > 250 {
		return 0, invalid
	}
	return min(int(n), max), nil
}
func (c *Client) loadMore(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.loading || c.fullyLoaded || c.ctx.Err() != nil {
		return
	}
	c.loading = true
	c.worker.Go(func() {
		_, err := c.td.Do(c.ctx, "loadChats", obj{"chat_list": obj{"@type": "chatListMain"}, "limit": min(n, 100)})
		c.mu.Lock()
		c.loading = false
		c.fullyLoaded = err != nil && err.Error() == "NOT_FOUND"
		c.mu.Unlock()
		// updateNewChat and updateChatPosition are the wakeups. Reissuing a
		// refresh on an empty response would loop on slow/offline profiles.
	})
}
func (c *Client) chats(ctx context.Context, in obj) (any, error) {
	take, err := pageSize(in, 250)
	if err != nil {
		return nil, err
	}
	offset := integer(in["offset"])
	if offset < 0 || offset > 100000 || in["offset"] != nil && offset == 0 && in["offset"] != float64(0) && in["offset"] != 0 {
		return nil, invalid
	}
	if s := str(in["source"]); s != "" && s != source {
		return []obj{}, nil
	}
	q := strings.ToLower(strings.TrimSpace(str(in["query"])))
	filter := q != "" || in["unread"] == true
	ids := []int64{}
	seen := map[int64]bool{}
	add := func(id int64) {
		if id != 0 && !seen[id] {
			ids = append(ids, id)
			seen[id] = true
		}
	}
	if raw, ok := in["keys"]; ok {
		keys := list(raw)
		if len(keys) < 1 || len(keys) > core.MaxKeys {
			return nil, invalid
		}
		for _, k := range keys {
			id, err := c.chat(k)
			if err != nil {
				return nil, err
			}
			add(id)
		}
	} else {
		limit := int(offset) + take
		if filter {
			limit = max(limit, 250)
		}
		if q != "" {
			hits, err := c.td.Do(ctx, "searchChats", obj{"query": q, "limit": limit})
			if err != nil {
				return nil, err
			}
			for _, v := range list(hits["chat_ids"]) {
				add(integer(v))
			}
		}
		page, err := c.td.Do(ctx, "getChats", obj{"chat_list": obj{"@type": "chatListMain"}, "limit": limit})
		if err != nil {
			return nil, err
		}
		raw := list(page["chat_ids"])
		if len(raw) < limit && in["localOnly"] != true {
			c.loadMore(limit - len(raw))
		}
		for _, v := range raw {
			add(integer(v))
		}
	}
	if !filter {
		ids = ids[min(len(ids), int(offset)):]
		offset = 0
	}
	rows := make([]obj, 0, take)
	// Limit parallel local lookups. Reassemble each batch in TDLib order.
	for len(ids) > 0 && len(rows) < take {
		batch := ids[:min(len(ids), 16)]
		ids = ids[len(batch):]
		values := make([]obj, len(batch))
		errs := make([]error, len(batch))
		var wg sync.WaitGroup
		for i, id := range batch {
			wg.Go(func() { values[i], errs[i] = c.getChat(ctx, id) })
		}
		wg.Wait()
		for i, value := range values {
			if errs[i] != nil {
				if errors.Is(errs[i], unsupported) || errs[i].Error() == "NOT_FOUND" {
					continue
				}
				return nil, errs[i]
			}
			row := c.chatRow(value)
			if in["unread"] == true && integer(row["unread"]) == 0 || q != "" && !strings.Contains(strings.ToLower(str(row["title"])+" "+str(value["title"])), q) {
				continue
			}
			if offset > 0 {
				offset--
				continue
			}
			if c.cache != nil {
				var page []obj
				if last := object(value["last_message"]); visible(last) {
					page = []obj{last}
				}
				if _, err := c.projectPage(ctx, page, map[int64]obj{integer(value["id"]): value}, value); err != nil {
					return nil, err
				}
			}
			rows = append(rows, row)
			if len(rows) == take {
				break
			}
		}
	}
	return rows, nil
}
