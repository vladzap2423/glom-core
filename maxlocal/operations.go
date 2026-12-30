package maxlocal

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/vladzap2423/glom-core/internal/phone"
)

var commands = []string{"edit", "deleteMessage", "forward", "pin"}

func (c *Client) Call(op string, input map[string]any) (any, error) {
	// Waiting for changes must leave the provider loop free to write history.
	if c.ctx.Err() != nil {
		return nil, errors.New("MAX account closed")
	}
	switch op {
	case "outbox", "enqueue", "cancelQueued", "resolveQueued":
		if c.restored && op != "outbox" {
			return nil, errors.New("RESTORED_READ_ONLY")
		}
		if op == "enqueue" {
			if _, err := c.chat(input); err != nil {
				return nil, err
			}
		}
		return c.history.Outbox(op, input)
	case "chats":
		result, err := c.history.Call(op, input)
		if err == nil && flag(input["contactDetails"]) && c.mu.TryLock() {
			defer c.mu.Unlock()
			rows, _ := result.([]map[string]any)
			for _, row := range rows {
				chat := c.chats[text(row["id"])]
				peer := c.dialogPeer(chat)
				// Locally opened dialogs can precede the MAX chat snapshot.
				// Recover only known peers, never override an explicit group.
				if chat == nil {
					candidate := c.dialogPeer(fields{"type": "DIALOG", "id": row["id"]})
					if candidate != "" && candidate != "0" && c.contacts[candidate] != nil {
						peer = candidate
					}
				}
				row["personal"] = peer != ""
				if peer != "" {
					if phone := identifier(c.contacts[peer]["phone"]); phone != "" && phone != "0" {
						row["contactPhone"] = phone
					}
				}
			}
		}
		return result, err
	case "changes", "draft", "saveDraft", "setLocalName":
		return c.history.Call(op, input)
	}
	// Never queue a local read behind a network round trip. The loop
	// will refresh the most recently opened conversation when free.
	if op == "messages" && (input["before"] == nil || flag(input["localOnly"]) || text(input["query"]) != "") || op == "search" {
		if !c.mu.TryLock() {
			result, err := c.history.CallWithNames(op, input, func(id, fallback string) string {
				if name, ok := c.cachedNames.Load(id); ok {
					return name.(string)
				}
				return fallback
			})
			if err == nil && op == "messages" && input["before"] == nil && !flag(input["localOnly"]) && text(input["query"]) == "" && text(input["fileKind"]) == "" {
				select {
				case <-c.openChat:
				default:
				}
				select {
				case c.openChat <- text(input["key"]):
				default:
				}
			}
			return result, err
		}
	} else {
		c.mu.Lock()
	}
	if op == "avatar" {
		raw, err := c.prepareAvatar(input)
		c.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return c.assetResult(raw)
	}
	defer c.mu.Unlock()
	if c.closed || c.ctx.Err() != nil {
		return nil, errors.New("MAX account closed")
	}
	switch op {
	case "accountPhone":
		// Phone is populated only from the authenticated profile.contact object.
		// Account IDs are intentionally never used as a fallback.
		if c.session.Account != "" && c.session.Phone != "" {
			if normalized, err := phone.Normalize(c.session.Phone); err == nil {
				return fields{"phone": normalized}, nil
			}
		}
		return fields{}, nil
	case "lookupContact", "addContact":
		return c.contactAction(op, input), nil
	case "auth":
		return c.auth(input)
	case "messages":
		return c.messages(input)
	case "search":
		return c.history.CallWithNames(op, input, c.resolveAuthor)
	case "status":
		label := text(c.state["note"])
		if problem := text(c.state["error"]); problem != "" {
			label = problem
		}
		if label == "" {
			label = "Не подключён"
		}
		var stamp any
		if !c.updated.IsZero() {
			stamp = c.updated.UnixMilli()
		}
		return []fields{{"source": source, "label": label, "time": stamp, "connected": c.ready && c.w != nil, "disconnect": c.lastDisconnect, "heartbeat": c.ready && c.pingConfirmed}}, nil
	case "download":
		if c.ready && c.w != nil {
			c.drainEvents()
		}
		cid, err := c.chat(input)
		if err != nil {
			return nil, err
		}
		return c.download(cid, input)
	case "capabilities":
		if _, err := c.chat(input); err != nil {
			return nil, err
		}
		return slices.Clone(commands), nil
	case "markRead":
		if !flag(input["remote"]) {
			return c.history.Call(op, input)
		}
	}
	if !c.ready || c.w == nil {
		if op == "markRead" {
			return nil, errors.New("MAX_READ_CONNECTION")
		}
		return nil, errors.New("OFFLINE")
	}
	cid, err := c.chat(input)
	if err != nil {
		return nil, err
	}
	switch op {
	case "send":
		return c.send(cid, input, nil)
	case "markRead":
		return c.markRead(cid, text(input["lastId"]))
	case "react":
		mid, err := c.message(cid, input["id"])
		if err != nil {
			return nil, err
		}
		emoji := text(input["emoji"])
		if strings.TrimSpace(emoji) == "" || len(emoji) > 24 {
			return nil, errors.New("Invalid reaction")
		}
		result, err := c.w.invoke(c.ctx, 178, fields{"chatId": cid, "messageId": mid, "reaction": fields{"reactionType": "EMOJI", "id": emoji}})
		if err != nil {
			return nil, err
		}
		if result["error"] != nil && result["error"] != "" {
			return nil, errors.New("MAX_REACTION_REJECTED")
		}
		return c.saveReaction(identifier(cid), identifier(mid), emoji, result)
	case "command":
		return c.command(cid, object(input["request"]))
	case "upload":
		return c.upload(cid, input)
	default:
		return nil, errors.New("Unsupported MAX operation")
	}
}

func (c *Client) chat(input fields) (int64, error) {
	id, err := c.history.ChatID(text(input["key"]))
	chat, ok := number(id)
	if err != nil || !ok {
		return 0, errors.New("Unknown MAX chat")
	}
	if _, err = c.history.Call("draft", fields{"key": text(input["key"])}); err != nil {
		return 0, errors.New("Unknown MAX chat")
	}
	return chat, nil
}

func (c *Client) message(chat int64, value any) (int64, error) {
	id := text(value)
	mid, ok := number(id)
	if !ok || mid == 0 || identifier(mid) != id {
		return 0, errors.New("Invalid MAX message")
	}
	if _, err := c.history.Get(identifier(chat), id); err != nil {
		return 0, errors.New("Unknown MAX message")
	}
	return mid, nil
}

func (c *Client) nextCID() int64 {
	c.lastCID = max(time.Now().UnixMilli(), c.lastCID+1)
	return c.lastCID
}

func (c *Client) send(chat int64, input fields, attachments []fields) (fields, error) {
	return c.sendContext(c.ctx, chat, input, attachments)
}

func (c *Client) sendContext(ctx context.Context, chat int64, input fields, attachments []fields) (fields, error) {
	body := strings.TrimSpace(text(input["text"]))
	if attachments == nil {
		attachments = []fields{}
	}
	if utf8.RuneCountInString(body) > 4000 || (body == "" && len(attachments) == 0) {
		return nil, errors.New("Invalid MAX message")
	}
	message := fields{"cid": c.nextCID(), "text": body, "elements": []any{}, "attaches": attachments}
	if reply := text(input["reply"]); reply != "" {
		id, err := c.message(chat, reply)
		if err != nil {
			return nil, err
		}
		message["link"] = fields{"type": "REPLY", "messageId": id}
	}
	result, err := c.w.invoke(ctx, 64, fields{"chatId": chat, "message": message, "notify": true})
	if err != nil {
		return nil, err
	}
	id, err := c.recordReceipt(chat, result)
	if err != nil {
		return nil, err
	}
	c.updated = time.Now()
	return fields{"note": "MAX принял сообщение", "receipt": "accepted", "id": id}, nil
}

func (c *Client) recordReceipt(chat int64, result fields) (string, error) {
	m, remote := unwrapMessage(result)
	sender := identifier(m["sender"])
	if (remote != "" && remote != identifier(chat)) || (sender != "" && sender != c.session.Account) {
		return "", errors.New("Unexpected MAX message receipt")
	}
	id, err := c.putMessage(identifier(chat), m)
	if err != nil {
		return "", errors.New("MAX did not confirm the message")
	}
	return id, nil
}

func (c *Client) command(chat int64, input fields) (any, error) {
	op := text(input["op"])
	if !slices.Contains(commands, op) {
		return nil, errors.New("Unsupported MAX command")
	}
	id, err := c.message(chat, input["id"])
	if err != nil {
		if op == "forward" {
			return nil, errors.New("MAX_FORWARD_SOURCE")
		}
		return nil, err
	}
	note := fields{"note": "MAX принял команду"}
	switch op {
	case "edit":
		body := strings.TrimSpace(text(input["text"]))
		if body == "" || utf8.RuneCountInString(body) > 4000 {
			return nil, errors.New("Invalid edit")
		}
		current, err := c.history.Get(identifier(chat), text(input["id"]))
		if err != nil || current["author"] != "Вы" || len(list(current["files"])) > 0 {
			return nil, errors.New("Only outgoing text messages can be edited")
		}
		result, err := c.w.invoke(c.ctx, 67, fields{"chatId": chat, "messageId": id, "text": body, "elements": []any{}, "attachments": []any{}})
		if err != nil {
			return nil, err
		}
		edited, _ := unwrapMessage(result)
		if identifier(edited["id"]) != identifier(id) {
			return nil, errors.New("Unconfirmed MAX edit")
		}
		_, err = c.recordReceipt(chat, result)
		return note, err
	case "deleteMessage":
		_, err := c.w.invoke(c.ctx, 66, fields{"chatId": chat, "messageIds": []int64{id}, "forMe": false})
		if err != nil {
			return nil, err
		}
		return note, c.history.Delete(identifier(chat), identifier(id))
	case "pin":
		_, err := c.w.invoke(c.ctx, 55, fields{"chatId": chat, "pinMessageId": id, "notifyPin": false})
		return note, err
	case "forward":
		target, err := c.chat(fields{"key": input["to"]})
		if err != nil {
			return nil, errors.New("MAX_FORWARD_TARGET")
		}
		result, err := c.w.invoke(c.ctx, 64, fields{"chatId": target, "notify": true,
			"message": fields{"cid": c.nextCID(), "text": "", "elements": []any{}, "attaches": []any{}, "link": fields{
				"type": "FORWARD", "chatId": chat, "messageId": id,
			}},
		})
		if err != nil {
			var rejection apiError
			if errors.As(err, &rejection) {
				// Do not return raw server text or retry an uncertain send.
				reason := strings.ToUpper(strings.NewReplacer(".", "_", "-", "_").Replace(rejection.code))
				switch {
				case rejectionCode(rejection) == "MAX_LIMIT":
					return nil, errors.New("MAX_LIMIT")
				case strings.Contains(reason, "NOT_FOUND"), strings.Contains(reason, "NOT_EXIST"):
					return nil, errors.New("MAX_FORWARD_MISSING")
				case strings.Contains(reason, "FORBIDDEN"), strings.Contains(reason, "DENIED"), strings.Contains(reason, "NOT_ALLOWED"):
					return nil, errors.New("MAX_FORWARD_DENIED")
				case strings.Contains(reason, "INVALID"), strings.Contains(reason, "BAD_REQUEST"), strings.Contains(reason, "BAD_PARAM"):
					return nil, errors.New("MAX_FORWARD_FORMAT")
				}
				return nil, errors.New("MAX_FORWARD_REJECTED")
			}
			return nil, errors.New("SEND_UNCONFIRMED")
		}
		// A sparse receipt still identifies the new message. Keep the
		// original's local display fields, not its author or delivery state.
		m, remote := unwrapMessage(result)
		link := object(m["link"])
		if m == nil || (remote != "" && remote != identifier(target)) || (identifier(m["sender"]) != "" && identifier(m["sender"]) != c.session.Account) {
			return nil, errors.New("SEND_UNCONFIRMED")
		}
		mid := identifier(m["id"])
		if mid == "" {
			return nil, errors.New("SEND_UNCONFIRMED")
		}
		if text(m["text"]) == "" && len(list(m["attaches"])) == 0 && object(link["message"]) == nil && (link == nil || text(link["type"]) == "FORWARD") {
			original, e := c.history.Get(identifier(chat), identifier(id))
			if e != nil {
				return nil, errors.New("SEND_UNCONFIRMED")
			}
			m["link"] = fields{"type": "FORWARD", "message": fields{"text": original["body"]}}
			if _, ok := number(m["time"]); !ok || text(m["status"]) == "REMOVED" {
				return nil, errors.New("SEND_UNCONFIRMED")
			}
			row := c.messageRow(identifier(target), m, false)
			row["files"], row["_attachments"] = original["files"], original["_attachments"]
			err = c.history.Put(identifier(target), row)
		} else {
			_, err = c.recordReceipt(target, result)
		}
		if err != nil {
			return nil, errors.New("SEND_UNCONFIRMED")
		}
		c.updated = time.Now()
		return fields{"note": "MAX принял пересылку", "receipt": "accepted", "id": mid}, nil
	}
	return nil, errors.New("Unsupported MAX command")
}

func (c *Client) Watch(ctx context.Context, in map[string]any) (any, error) {
	return c.history.Watch(ctx, in)
}

func (c *Client) dispatchQueued() (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ctx.Err() != nil || c.closed || c.restored || !c.ready || c.w == nil || c.session.Account == "" {
		return false, nil
	}
	return c.history.DispatchNext(func(in fields) (any, error) {
		chat, err := c.chat(in)
		if err != nil {
			return nil, err
		}
		return c.send(chat, in, nil)
	})
}
