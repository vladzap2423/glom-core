package maxlocal

import (
	"errors"
	"strings"
	"time"

	"github.com/vladzap2423/glom-core/core"
)

func (c *Client) putChat(chat fields) {
	id := identifier(chat["id"])
	if _, ok := number(id); !ok {
		return
	}
	title := strings.TrimSpace(text(chat["title"]))
	placeholder := title == ""
	if peer := c.dialogPeer(chat); peer != "" {
		placeholder = placeholder && contactName(c.contacts[peer]) == ""
		title = c.resolveAuthor(peer, title)
	}
	if title == "" {
		title = id
	}
	n, exists := number(chat["newMessages"])
	if !exists {
		n = -1
	}

	c.chats[id] = chat
	if placeholder {
		_ = c.history.ChatPlaceholder(id, title, int(n))
	} else {
		_ = c.history.Chat(id, title, int(n))
	}
	if m := object(chat["lastMessage"]); m != nil {
		_, _ = c.putMessage(id, m)
	}
}

// Some MAX endpoints wrap a message and put its chat ID on the envelope.
func unwrapMessage(result fields) (fields, string) {
	if m := object(result["message"]); m != nil {
		chat := identifier(result["chatId"])
		if chat == "" {
			chat = identifier(m["chatId"])
		}
		return m, chat
	}
	return result, identifier(result["chatId"])
}

func (c *Client) putMessage(chat string, m fields) (string, error) {
	return c.recordMessage(chat, m, false)
}

func (c *Client) recordMessage(chat string, m fields, live bool) (string, error) {
	id := identifier(m["id"])
	stamp, validTime := number(m["time"])
	mChat := identifier(m["chatId"])
	if id == "" || !validTime || stamp < 0 || (mChat != "" && mChat != chat) {
		return "", errors.New("Unexpected MAX message")
	}
	if _, ok := number(chat); !ok {
		return "", errors.New("Invalid MAX chat")
	}
	if text(m["status"]) == "REMOVED" {
		return id, c.history.Delete(chat, id)
	}
	msg := c.messageRow(chat, m, live)
	return id, c.history.Put(chat, msg)
}

// MAX stores the original content inside link.message. Preserve the outer
// identity, author and timestamp for history, delivery and further forwarding.
func forwardedContent(m fields) (string, []any, bool) {
	body, attachments := text(m["text"]), list(m["attaches"])
	forwarded := false
	for depth := 0; depth < 8; depth++ {
		link := object(m["link"])
		if text(link["type"]) != "FORWARD" {
			break
		}
		forwarded = true
		m = object(link["message"])
		if m == nil || text(m["status"]) == "REMOVED" {
			break
		}
		if t := text(m["text"]); strings.TrimSpace(t) != "" && t != body {
			if body != "" {
				body += "\n"
			}
			body += t
		}
		attachments = append(attachments, list(m["attaches"])...)
	}
	return body, attachments, forwarded
}

func (c *Client) messageRow(chat string, m fields, live bool) fields {
	id := identifier(m["id"])
	stamp, _ := number(m["time"])
	sender := identifier(m["sender"])
	author := c.resolveAuthor(sender, sender)
	body, attachments, forwarded := forwardedContent(m)
	if strings.TrimSpace(body) == "" {
		for _, raw := range attachments {
			a := object(raw)
			if text(a["_type"]) == "CALL" {
				ms, _ := number(a["duration"])
				body = core.CallLabel(text(a["callType"]), text(a["hangupType"]), ms/1000)
				break
			}
		}
	}
	files, references := attachmentDetails(attachments)
	if body == "" {
		if len(files) == 0 {
			body = "［Сообщение］"
			if forwarded {
				body = "Содержимое пересылки недоступно"
			}
		} else {
			body = "［" + text(files[0]["name"]) + "］"
		}
	}
	var reply any
	link := object(m["link"])
	if text(link["type"]) == "REPLY" && identifier(link["chatId"]) == chat {
		if parent := identifier(object(link["message"])["id"]); parent != "" {
			reply = parent
		}
	}
	reactions := []fields{}
	for _, raw := range list(object(m["reactionInfo"])["counters"]) {
		reaction := object(raw)
		if name, count := text(reaction["reaction"]), identifier(reaction["count"]); name != "" && count != "" {
			reactions = append(reactions, fields{"emoji": name, "count": reaction["count"]})
		}
	}
	msg := fields{"id": id, "time": stamp, "author": author, "_sender": sender, "body": body, "files": files,
		"reply": reply, "reactions": reactions, "_attachments": references}
	if forwarded {
		msg["forwarded"] = true
	}
	if sender != "" && sender == c.session.Account {
		msg["_own"] = true
		msg["_delivery"] = "accepted"
	}
	if live && sender != "" && sender != c.session.Account {
		msg["_unread"] = true
	}
	return msg
}

func (c *Client) event(f frame) {
	switch f.opcode {
	case 136:
		for _, key := range []string{"fileId", "videoId"} {
			id, ok := number(f.body[key])
			if ch := c.confirmations[attachmentID{c.w, key, id}]; ok && ch != nil {
				select {
				case ch <- struct{}{}:
				default:
				}
			}
		}
	case 67, 128:
		m, chat := unwrapMessage(f.body)
		if chat != "" && m != nil {
			if _, err := c.recordMessage(chat, m, true); err == nil {
				c.updated = time.Now()
			}
		}
	case 131:
		if id := c.putContact(f.body); id != "" {
			c.refreshNames(map[string]bool{id: true})
		}
	case 135:
		if chat := object(f.body["chat"]); chat != nil {
			c.putChat(chat)
		}
	case 142:
		chat := identifier(object(f.body["chat"])["id"])
		if chat == "" {
			chat = identifier(f.body["chatId"])
		}
		if _, ok := number(chat); !ok {
			return
		}
		for _, raw := range list(f.body["messageIds"]) {
			if id := identifier(raw); id != "" {
				_ = c.history.Delete(chat, id)
			}
		}
	}
}

func (c *Client) syncOne() {
	now := time.Now()
	c.syncAt = now.Add(400 * time.Millisecond)
	// Give the selected chat priority, alternating speculative work with
	// contact and chat-list updates so neither can monopolize the socket.
	if len(c.wakeHistory) > 0 {
		return
	}
	if !c.preload.yield && c.preloadOne(now) {
		c.preload.yield = true
		return
	}
	c.preload.yield = false
	if c.fetchNames(now) {
		return
	}
	if c.marker > 0 && !now.Before(c.markerRetry) {
		result, err := c.w.invoke(c.ctx, 53, fields{"marker": c.marker})
		if err != nil {
			// A temporary list failure must not block history for chats already discovered at login.
			c.markerRetry = now.Add(3 * time.Second)
			return
		}
		c.ingestContacts(result)
		next := c.marker
		for _, raw := range list(result["chats"]) {
			chat := object(raw)
			if stamp, ok := number(chat["lastEventTime"]); ok && stamp < next {
				next = stamp
			}
			c.preload.offer(chat)
			c.putChat(chat)
		}
		if next >= c.marker {
			c.marker = 0
		} else {
			c.marker = next
		}
		return
	}
	c.preloadOne(now)
}

// A fresh tail can be shared by startup and the open chat. Older pages are
// requested only by the caller's cursor.
type historyPage struct {
	loaded    bool
	exhausted bool
	oldest    int64 // lower bound of the contiguous region fetched since login
	retry     time.Time
	autoRetry bool
}

func (c *Client) scheduleLatest(chat string) {
	c.activeChat = chat
	state := c.pages[chat]
	if state.loaded || time.Now().Before(state.retry) {
		return
	}
	select {
	case c.wakeHistory <- struct{}{}:
	default:
	}
}

func (c *Client) refreshActive() {
	chat := c.activeChat
	state := c.pages[chat]
	if chat == "" || state.loaded || time.Now().Before(state.retry) {
		return
	}
	if err := c.fetchPage(chat, -1, 50); err != nil {
		// One automatic retry for a lost response. Never replay a service rejection.
		state.autoRetry = errors.Is(err, wireTimeout) && state.retry.IsZero()
		state.retry = time.Now().Add(3 * time.Second)
		c.pages[chat] = state
	}
}

func (c *Client) messages(input fields) (any, error) {
	read := func() (any, error) { return c.history.CallWithNames("messages", input, c.visibleAuthor) }
	result, err := read()
	if err != nil || flag(input["localOnly"]) || !c.ready || c.w == nil || text(input["query"]) != "" || text(input["fileKind"]) != "" {
		return result, err
	}
	chat, err := c.history.ChatID(text(input["key"]))
	if err != nil {
		return nil, err
	}
	if _, ok := number(chat); !ok {
		return result, nil
	}
	if _, known := c.chats[chat]; !known {
		if _, err := c.history.Call("draft", input); err != nil {
			return result, nil
		}
	}
	before := object(input["before"])
	if before == nil {
		c.scheduleLatest(chat)
		return result, nil
	}
	rows := result.([]fields)
	take, ok := number(input["take"])
	if !ok {
		take = 60
	}
	state := c.pages[chat]
	if state.exhausted {
		return result, nil
	}
	stamp, valid := number(before["t"])
	if !valid || stamp < 0 {
		return result, nil
	}
	// A full cache can still have a hole after reconnect. Continue from
	// the last verified boundary, never from a possibly stale cached row.
	if state.loaded && state.oldest > 0 {
		if int64(len(rows)) >= take {
			if oldest, ok := number(rows[len(rows)-1]["time"]); ok && oldest >= state.oldest {
				return result, nil
			}
		}
		if stamp > state.oldest {
			stamp = state.oldest
		}
	}
	if err := c.fetchPage(chat, stamp, take); err != nil {
		// Returning a short cache hit would incorrectly signal end of history.
		return nil, err
	}
	return read()
}

func (c *Client) fetchPage(id string, from, take int64) error {
	chat, valid := number(id)
	if !valid {
		return errors.New("Invalid MAX chat")
	}
	// Include one overlap row for servers using an inclusive timestamp.
	limit := min(max(take+1, 2), 100)
	start := from
	if start < 0 {
		start = time.Now().UnixMilli()
	}
	result, err := c.w.invoke(c.ctx, 49, fields{
		"chatId": chat, "forward": 0, "backward": limit, "backwardTime": 0, "forwardTime": 0,
		"getChat": false, "from": start, "itemType": "REGULAR", "getMessages": true, "interactive": false,
	})
	if err != nil {
		return err
	}
	if result["error"] != nil {
		return errors.New("MAX history unavailable")
	}
	// A live message can also be present in this history response. Apply
	// pending notifications first, so the historical copy cannot hide unread.
	c.drainEvents()
	c.ingestContacts(result)
	items := list(result["messages"])
	rows := make([]fields, 0, len(items))
	advanced := false
	oldest := start
	for _, raw := range items {
		m, remote := unwrapMessage(object(raw))
		if remote != "" && remote != id {
			continue
		}
		stamp, ok := number(m["time"])
		mid := identifier(m["id"])
		if !ok || stamp < 0 || mid == "" {
			continue
		}
		if from < 0 || stamp < from {
			advanced = true
			oldest = min(oldest, stamp)
		}
		if text(m["status"]) == "REMOVED" {
			rows = append(rows, fields{"id": mid, "_removed": true})
		} else {
			rows = append(rows, c.messageRow(id, m, false))
		}
	}
	if err := c.history.PutPage(id, rows); err != nil {
		return err
	}
	state := c.pages[id]
	if from < 0 {
		state.loaded = true
		state.retry = time.Time{}
		state.autoRetry = false
	}
	if from < 0 || !state.loaded || from == state.oldest {
		state.oldest = oldest
		state.exhausted = int64(len(items)) < limit || !advanced
	}
	c.pages[id] = state
	c.updated = time.Now()
	return nil
}
