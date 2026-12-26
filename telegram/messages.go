package telegram

import (
	"context"
	"errors"
	"strings"
	"sync"
)

func preview(content obj) string {
	if content["is_secret"] == true {
		return ""
	}
	for _, field := range []string{"text", "caption"} {
		if v := str(object(content[field])["text"]); v != "" {
			return v
		}
	}
	if file := str(object(content["document"])["file_name"]); file != "" {
		return file
	}
	return map[string]string{"messagePhoto": "Фото", "messageVideo": "Видео", "messageVideoNote": "Видеосообщение",
		"messageVoiceNote": "Голосовое сообщение", "messageAudio": "Аудио", "messageSticker": "Стикер",
		"messageDocument": "Документ", "messageAnimation": "Анимация", "messageContact": "Контакт", "messageLocation": "Геопозиция", "messageCall": "Звонок"}[typ(content)]
}
func userName(u obj) string {
	return strings.TrimSpace(str(u["first_name"]) + " " + str(u["last_name"]))
}
func sender(m obj) [2]int64 {
	s := object(m["sender_id"])
	return [2]int64{integer(s["user_id"]), integer(s["chat_id"])}
}
func (c *Client) rows(ctx context.Context, messages []obj, rooms map[int64]obj, search bool) []obj {
	// getUser/getChat look up known peers locally. Resolve each sender once.
	names := map[[2]int64]string{}
	for _, m := range messages {
		if m["is_outgoing"] != true {
			names[sender(m)] = ""
		}
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	slots := make(chan struct{}, 8)
	keys := make([][2]int64, 0, len(names))
	for k := range names {
		keys = append(keys, k)
	}
	for _, k := range keys {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			var label string
			if k[0] != 0 {
				user, _ := c.td.Do(ctx, "getUser", obj{"user_id": k[0]})
				label = userName(user)
			} else if k[1] != 0 {
				room := rooms[k[1]]
				if room == nil {
					room, _ = c.getChat(ctx, k[1])
				}
				label = str(room["title"])
			}
			mu.Lock()
			names[k] = label
			mu.Unlock()
		})
	}
	wg.Wait()
	result := make([]obj, 0, len(messages))
	for _, m := range messages {
		id, chat := integer(m["id"]), integer(m["chat_id"])
		room := rooms[chat]
		if id <= 0 || room == nil {
			continue
		}
		own := m["is_outgoing"] == true
		name := names[sender(m)]
		if own {
			name = "Вы"
		} else if name == "" {
			name = str(m["author_signature"])
		}
		if name == "" {
			name = str(room["title"])
		}
		content := object(m["content"])
		t := integer(m["date"]) * 1000
		row := obj{"key": c.scope.Key(dec(chat)), "id": dec(id), "time": t, "author": name, "body": preview(content)}
		if search {
			row["source"] = source
			row["account"] = c.scope.Slot
			row["title"] = str(room["title"])
			result = append(result, row)
			continue
		}
		row["cursor"] = obj{"t": t, "row": id}
		row["outgoing"] = own
		if own {
			state := "accepted"
			if m["sending_state"] != nil {
				state = "pending"
				if typ(m["sending_state"]) == "messageSendingStateFailed" {
					state = "failed"
				}
			} else if integer(room["last_read_outbox_message_id"]) >= id && typ(room["type"]) == "chatTypePrivate" {
				state = "read"
			}
			row["delivery"] = state
		}
		if m["forward_info"] != nil {
			row["forwarded"] = true
		}
		reply := object(m["reply_to"])
		if mid := integer(reply["message_id"]); mid > 0 && integer(reply["chat_id"]) == chat {
			row["reply"] = dec(mid)
		}
		row["files"] = []obj{}
		if m["can_be_saved"] != false && m["self_destruct_type"] == nil {
			if _, info := mediaInfo(content); info != nil {
				row["files"] = []obj{info}
			}
		}
		reactions := []obj{}
		for _, r := range list(object(object(m["interaction_info"])["reactions"])["reactions"]) {
			entry := object(r)
			if emoji := str(object(entry["type"])["emoji"]); emoji != "" {
				reactions = append(reactions, obj{"emoji": emoji, "count": integer(entry["total_count"]), "chosen": entry["is_chosen"] == true})
			}
		}
		row["reactions"] = reactions
		result = append(result, row)
	}
	return result
}
func visible(m obj) bool {
	return integer(m["id"]) > 0 && m["self_destruct_type"] == nil && object(m["content"])["is_secret"] != true
}

func (c *Client) messages(ctx context.Context, id int64, in obj) (any, error) {
	take, err := pageSize(in, 100)
	if err != nil {
		return nil, err
	}
	chat, err := c.getChat(ctx, id)
	if err != nil {
		return nil, err
	}
	rooms := map[int64]obj{id: chat}
	query := strings.TrimSpace(str(in["query"]))
	local := in["localOnly"] == true
	cursor := integer(object(in["before"])["row"])
	if in["before"] != nil && cursor <= 0 {
		return nil, invalid
	}
	var messages []obj
	if in["after"] != nil {
		after := object(in["after"])
		row := integer(after["row"])
		if !local || query != "" || in["before"] != nil || after["row"] == nil || row < 0 {
			return nil, invalid
		}
		offset := 0
		if row != 0 {
			offset = -min(take, 99)
		}
		resp, err := c.td.Do(ctx, "getChatHistory", obj{"chat_id": id, "from_message_id": row, "offset": offset, "limit": min(take+1, 100), "only_local": true})
		if err != nil {
			return nil, err
		}
		page := list(resp["messages"])
		for i := len(page) - 1; i >= 0 && len(messages) < take; i-- {
			msg := object(page[i])
			if integer(msg["chat_id"]) == id && integer(msg["id"]) > row && visible(msg) {
				messages = append(messages, msg)
			}
		}
		return c.projectPage(ctx, messages, rooms, chat)
	}
	// A TDLib page may contain just the boundary or a single new row. Never
	// scan unbounded history in a single UI call, even for sparse filters.
	for page := 0; page < 32 && len(messages) < take; page++ {
		limit := take - len(messages)
		if cursor != 0 {
			limit++
		}
		if query != "" && local || in["fileKind"] != nil {
			limit = 100
		}
		args := obj{"chat_id": id, "from_message_id": cursor, "limit": min(limit, 100), "offset": 0}
		method := "getChatHistory"
		if query != "" && !local {
			method = "searchChatMessages"
			args["query"] = query
		} else {
			args["only_local"] = local
		}
		resp, err := c.td.Do(ctx, method, args)
		if err != nil {
			return nil, err
		}
		previous := cursor
		for _, raw := range list(resp["messages"]) {
			m := object(raw)
			mid := integer(m["id"])
			if mid <= 0 || integer(m["chat_id"]) != id || cursor > 0 && mid >= cursor {
				continue
			}
			cursor = mid
			if !visible(m) {
				continue
			}
			content := object(m["content"])
			if local && query != "" && !strings.Contains(strings.ToLower(preview(content)), strings.ToLower(query)) {
				continue
			}
			if k := str(in["fileKind"]); k != "" {
				_, info := mediaInfo(content)
				if str(info["kind"]) != k {
					continue
				}
			}
			messages = append(messages, m)
			if len(messages) == take {
				break
			}
		}
		if cursor == previous {
			break
		}
	}
	return c.projectPage(ctx, messages, rooms, chat)
}
func (c *Client) search(ctx context.Context, in obj) (any, error) {
	q := strings.TrimSpace(str(in["query"]))
	if q == "" || len(q) > 4096 {
		return nil, invalid
	}
	if in["localOnly"] == true {
		return nil, errors.New("LOCAL_SEARCH_REQUIRES_CHAT")
	}
	take, err := pageSize(in, 100)
	if err != nil {
		return nil, err
	}
	hits, err := c.td.Do(ctx, "searchMessages", obj{"query": q, "offset": "", "limit": take})
	if err != nil {
		return nil, err
	}
	rooms := map[int64]obj{}
	var result []obj
	for _, raw := range list(hits["messages"]) {
		m := object(raw)
		id := integer(m["chat_id"])
		if !visible(m) {
			continue
		}
		if _, ok := rooms[id]; !ok {
			rooms[id], _ = c.getChat(ctx, id)
		}
		if rooms[id] != nil {
			result = append(result, m)
		}
	}
	return c.rows(ctx, result, rooms, true), nil
}
