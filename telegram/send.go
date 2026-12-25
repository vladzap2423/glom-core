package telegram

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/vladzap2423/pingvela-core/core"
)

var unconfirmed = errors.New("SEND_UNCONFIRMED")
var failed = errors.New("SEND_FAILED")

func formatted(body string) obj {
	return obj{"@type": "formattedText", "text": body, "entities": []any{}}
}
func textContent(body string) (obj, error) {
	if len(body) > 12000 || strings.TrimSpace(body) == "" || len(utf16.Encode([]rune(body))) > 4000 {
		return nil, invalid
	}
	return obj{"@type": "inputMessageText", "text": formatted(body)}, nil
}
func (c *Client) sendText(ctx context.Context, chat int64, in obj) (any, error) {
	content, err := textContent(str(in["text"]))
	if err != nil {
		return nil, err
	}
	return c.send(ctx, chat, in, content)
}
func (c *Client) send(ctx context.Context, chat int64, in, content obj) (any, error) {
	params := obj{"chat_id": chat, "input_message_content": content}
	if in["reply"] != nil {
		id, err := parseID(in["reply"])
		if err != nil {
			return nil, err
		}
		params["reply_to"] = obj{"@type": "inputMessageReplyToMessage", "message_id": id}
	}
	return c.submit(ctx, "sendMessage", chat, params)
}

// TDLib may emit the final event before the goroutine waiting for the
// provisional response resumes. Buffer only during outstanding submissions.
func (c *Client) confirm(chat int64, event obj) {
	key := [2]int64{chat, integer(event["old_message_id"])}
	c.mu.Lock()
	defer c.mu.Unlock()
	if ch := c.pending[key]; ch != nil {
		select {
		case ch <- event:
		default:
		}
	} else if c.inFlight > 0 && len(c.early) < 256 {
		c.early[key] = event
	}
}
func (c *Client) submit(ctx context.Context, method string, chat int64, args obj) (any, error) {
	if !c.authorized() {
		return nil, unauthorized
	}
	c.mu.Lock()
	c.inFlight++
	c.mu.Unlock()
	var key [2]int64
	defer func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.inFlight--
		delete(c.pending, key)
		if c.inFlight == 0 {
			clear(c.early)
		}
	}()
	msg, err := c.td.Do(ctx, method, args)
	if err != nil {
		if ctx.Err() != nil {
			return nil, unconfirmed
		}
		return nil, err
	}
	if method == "forwardMessages" {
		messages := list(msg["messages"])
		if len(messages) != 1 {
			return nil, failed
		}
		msg = object(messages[0])
	}
	if integer(msg["chat_id"]) != chat || integer(msg["id"]) <= 0 {
		return nil, unconfirmed
	}
	if msg["sending_state"] != nil {
		if typ(msg["sending_state"]) != "messageSendingStatePending" {
			return nil, failed
		}
		key = [2]int64{chat, integer(msg["id"])}
		ch := make(chan obj, 1)
		c.mu.Lock()
		event := c.early[key]
		delete(c.early, key)
		if event == nil {
			c.pending[key] = ch
		}
		c.mu.Unlock()
		if event == nil {
			select {
			case event = <-ch:
			case <-ctx.Done():
				return nil, unconfirmed
			case <-c.ctx.Done():
				return nil, unconfirmed
			}
		}
		if typ(event) != "updateMessageSendSucceeded" || event["error"] != nil {
			return nil, failed
		}
		msg = object(event["message"])
		if integer(msg["chat_id"]) != chat || integer(msg["id"]) <= 0 || msg["sending_state"] != nil {
			return nil, unconfirmed
		}
	}
	c.store.Signal(core.Messages, dec(chat))
	return obj{"id": dec(integer(msg["id"])), "receipt": "accepted", "note": "Telegram принял сообщение"}, nil
}

func (c *Client) verifyOwner(ctx context.Context) error {
	if !c.authorized() {
		return unauthorized
	}
	me, err := c.td.Do(ctx, "getMe", nil)
	if err != nil {
		return err
	}
	id := integer(me["id"])
	if id <= 0 {
		return unauthorized
	}
	return c.store.BindOwner(dec(id))
}
func (c *Client) queue(ctx context.Context, op string, in obj) (any, error) {
	if err := c.verifyOwner(ctx); err != nil {
		return nil, err
	}
	if op == "enqueue" {
		r, err := c.scope.Outgoing(in)
		if err != nil {
			return nil, err
		}
		chat, err := c.chat(in["key"])
		if err != nil {
			return nil, err
		}
		if _, err = c.getChat(ctx, chat); err != nil {
			return nil, err
		}
		// Keep only routing identifiers here. Message bodies stay in TDLib.
		if err = c.store.ChatPlaceholder(r.Chat, "", 0); err != nil {
			return nil, err
		}
		if r.Reply != "" {
			id, err := parseID(r.Reply)
			if err != nil {
				return nil, err
			}
			if _, e := c.store.Get(r.Chat, r.Reply); e != nil {
				msg, e := c.td.Do(ctx, "getMessage", obj{"chat_id": chat, "message_id": id})
				if e != nil || integer(msg["chat_id"]) != chat || integer(msg["id"]) != id || msg["self_destruct_type"] != nil {
					return nil, notFound
				}
				if e = c.store.Put(r.Chat, obj{"id": r.Reply, "time": int64(0)}); e != nil {
					return nil, e
				}
			}
		}
	}
	return c.store.Outbox(op, in)
}
func (c *Client) dispatch() (bool, error) {
	c.queueMu.Lock()
	defer c.queueMu.Unlock()
	if !c.online() || c.ctx.Err() != nil {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(c.ctx, 90*time.Second)
	defer cancel()
	if err := c.verifyOwner(ctx); err != nil {
		if err.Error() == "ACCOUNT_CHANGED" {
			return false, nil
		}
		return false, err
	}
	return c.store.DispatchNext(func(in obj) (any, error) {
		id, err := c.chat(in["key"])
		if err != nil {
			return nil, err
		}
		if _, err = c.getChat(ctx, id); err != nil {
			return nil, err
		}
		return c.sendText(ctx, id, in)
	})
}
