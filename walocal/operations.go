package walocal

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf16"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

var (
	invalid    = errors.New("INVALID_INPUT")
	phoneInput = regexp.MustCompile(`^\+?[0-9]{3,15}$`)
	commands   = []string{"edit", "deleteMessage", "pin", "forward", "typing", "sendLocation", "sendContact"}
)

func str(v any) string { s, _ := v.(string); return s }

func (c *Client) destination(input map[string]any) (types.JID, error) {
	scoped, err := c.history.ChatID(str(input["key"]))
	if err != nil {
		return types.EmptyJID, err
	}
	jid, err := types.ParseJID(scoped)
	if err != nil || jid.String() != scoped || !supportedChat(jid) {
		return types.EmptyJID, invalid
	}
	return jid, nil
}

func (c *Client) stored(jid types.JID, id string) (map[string]any, error) {
	if id == "" || len(id) > 512 {
		return nil, invalid
	}
	return c.history.Get(jid.String(), id)
}

func original(item map[string]any) (*waE2E.Message, error) {
	content, err := base64.StdEncoding.DecodeString(str(item["_proto"]))
	if err != nil || len(content) == 0 {
		return nil, errors.New("NOT_FOUND")
	}
	message := &waE2E.Message{}
	if err := proto.Unmarshal(content, message); err != nil {
		return nil, err
	}
	return message, nil
}

func (c *Client) reply(jid types.JID, input map[string]any) (*waE2E.ContextInfo, error) {
	if input["reply"] == nil {
		return nil, nil
	}
	id := str(input["reply"])
	item, err := c.stored(jid, id)
	if err != nil {
		return nil, err
	}
	message, err := original(item)
	if err != nil {
		return nil, err
	}
	return &waE2E.ContextInfo{StanzaID: proto.String(id), Participant: proto.String(str(item["_sender"])), QuotedMessage: message}, nil
}

func textMessage(text string, reply *waE2E.ContextInfo) (*waE2E.Message, error) {
	if strings.TrimSpace(text) == "" || len(utf16.Encode([]rune(text))) > 4000 {
		return nil, invalid
	}
	if reply == nil {
		return &waE2E.Message{Conversation: proto.String(text)}, nil
	}
	return &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String(text), ContextInfo: reply}}, nil
}

func (c *Client) Call(op string, input map[string]any) (any, error) {
	if c.ctx.Err() != nil {
		return nil, errors.New("CLOSED")
	}
	if op == "accountPhone" {
		return c.accountPhone(), nil
	}
	if key := str(input["peerKey"]); key != "" {
		jid, err := c.destination(input)
		if err != nil {
			return nil, err
		}
		peer := c.peerAddress(jid)
		if peer.IsEmpty() || key != c.history.Key(peer.String()) {
			return nil, errors.New("CHANGED_CHAT")
		}
		if op == "messages" {
			return c.history.WhatsAppMessages(input, c.names(true), peer.String())
		}
		// Address operations on existing messages to their original conversation.
		var id string
		switch op {
		case "react", "download":
			id = str(input["id"])
		case "command":
			req, _ := input["request"].(map[string]any)
			id = str(req["id"])
		case "send", "upload":
			id = str(input["reply"])
		case "requestHistory":
			id = str(input["lastId"])
		}
		if id != "" {
			if _, err := c.stored(jid, id); errors.Is(err, sql.ErrNoRows) {
				if _, err := c.stored(peer, id); err == nil {
					input["key"] = key
				}
			}
		}
	}
	switch op {
	case "outbox", "enqueue", "cancelQueued", "resolveQueued":
		if c.restored && op != "outbox" {
			return nil, errors.New("RESTORED_READ_ONLY")
		}
		if op == "enqueue" {
			if _, err := c.destination(input); err != nil {
				return nil, err
			}
		}
		return c.history.Outbox(op, input)
	case "chats", "search":
		rows, err := c.history.CallWithNames(op, input, c.names(op != "chats"))
		if err == nil && op == "chats" && input["pairAddresses"] == true {
			for _, row := range rows.([]map[string]any) {
				if peer := c.peerAddress(personalJID(str(row["id"]))); !peer.IsEmpty() {
					row["peerKey"] = c.history.Key(peer.String())
				}
			}
		}
		return rows, err
	case "changes":
		return c.history.Call(op, input)
	case "messages", "draft", "saveDraft", "setLocalName", "capabilities":
		if _, err := c.destination(input); err != nil {
			return nil, err
		}
		if op == "messages" {
			return c.history.CallWithNames(op, input, c.names(op != "chats"))
		}
		if op == "capabilities" {
			return append([]string(nil), commands...), nil
		}
		return c.history.Call(op, input)
	case "markRead":
		if _, err := c.destination(input); err != nil {
			return nil, err
		}
		if input["remote"] != true {
			return c.history.Call(op, input)
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.ctx.Err() != nil {
		return nil, errors.New("CLOSED")
	}
	if op == "download" {
		jid, err := c.destination(input)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(c.ctx, 45*time.Second)
		defer cancel()
		return c.download(ctx, jid, input)
	}
	if c.restored && op == "status" {
		return []map[string]any{{"source": source, "label": "Offline", "time": nil}}, nil
	}
	if op == "requestHistory" {
		if c.wa == nil || !c.wa.IsConnected() || !c.wa.IsLoggedIn() {
			return historyFailure("offline"), nil
		}
		return c.requestHistory(input, c.wa), nil
	}
	if c.wa == nil {
		return nil, errors.New("SESSION_UNAVAILABLE")
	}
	ctx, cancel := context.WithTimeout(c.ctx, 45*time.Second)
	defer cancel()
	switch op {
	case "lookupContact", "addContact":
		return c.contactAction(ctx, op, input), nil
	case "auth":
		fields, _ := input["fields"].(map[string]any)
		return c.auth(ctx, str(input["op"]), fields)
	case "status":
		state := "Disconnected"
		connected := c.wa.IsLoggedIn()
		if connected {
			state = "Connected"
		}
		c.stateMu.Lock()
		defer c.stateMu.Unlock()
		if c.restoreIssue != "" && state == "Disconnected" {
			state = c.restoreIssue
		} else if c.syncError && state == "Connected" {
			state = "History sync failed"
		}
		var last any
		if c.lastSync > 0 {
			last = c.lastSync
		}
		return []map[string]any{{"source": source, "label": state, "time": last, "connected": connected}}, nil
	case "send", "markRead", "react", "avatar", "upload", "command":
	default:
		return nil, errors.New("UNSUPPORTED")
	}

	jid, err := c.destination(input)
	if err != nil {
		return nil, err
	}
	if !c.wa.IsLoggedIn() {
		return nil, errors.New("NOT_AUTHORIZED")
	}
	switch op {
	case "send":
		return c.sendText(ctx, jid, input)
	case "markRead":
		return c.sendReads(ctx, jid, input["lastId"], c.wa.MarkRead)
	case "react":
		id, emoji := str(input["id"]), str(input["emoji"])
		item, err := c.stored(jid, id)
		if err != nil {
			return nil, err
		}
		if _, ok := input["emoji"].(string); !ok || len(emoji) > 128 {
			return nil, invalid
		}
		sender, err := types.ParseJID(str(item["_sender"]))
		if err != nil {
			return nil, err
		}
		reaction := c.wa.BuildReaction(jid, sender, id, emoji)
		if _, err := c.wa.SendMessage(ctx, jid, reaction); err != nil {
			return nil, err
		}
		c.messageMu.Lock()
		defer c.messageMu.Unlock()
		err = c.applyReactionLocked(jid, id, c.ownJID(), emoji, reaction.GetReactionMessage().GetSenderTimestampMS())
		if err != nil {
			c.stateMu.Lock()
			c.syncError = true
			c.stateMu.Unlock()
		}
		if err == nil {
			if stored, e := c.stored(jid, id); e == nil {
				return map[string]any{"note": "Accepted", "reactions": stored["reactions"]}, nil
			}
		}
		return map[string]any{"note": "Accepted"}, nil
	case "avatar":
		return c.avatar(ctx, jid)
	case "upload":
		return c.upload(ctx, jid, input)
	case "command":
		request, ok := input["request"].(map[string]any)
		if !ok {
			return nil, invalid
		}
		return c.command(ctx, jid, request)
	default:
		return nil, errors.New("UNSUPPORTED")
	}
}

func decimal(input any, min, max float64) (float64, error) {
	var number float64
	switch value := input.(type) {
	case float64:
		number = value
	case int:
		number = float64(value)
	case int64:
		number = float64(value)
	default:
		return 0, invalid
	}
	if !(number >= min && number <= max) {
		return 0, invalid
	}
	return number, nil
}

func (c *Client) command(ctx context.Context, jid types.JID, input map[string]any) (any, error) {
	switch str(input["op"]) {
	case "pin":
		message, err := c.pinMessage(jid, str(input["id"]), time.Now())
		if err != nil {
			return nil, err
		}
		_, err = c.wa.SendMessage(ctx, jid, message)
		return map[string]any{"note": "Accepted"}, err
	case "forward":
		destination, message, err := c.forwardMessage(jid, str(input["id"]), str(input["to"]))
		if err != nil {
			return nil, err
		}
		return c.recordSent(ctx, destination, message)
	case "typing":
		err := c.wa.SendChatPresence(ctx, jid, types.ChatPresenceComposing, types.ChatPresenceMediaText)
		return map[string]any{"note": "Accepted"}, err
	case "sendLocation":
		lat, err := decimal(input["latitude"], -90, 90)
		if err != nil {
			return nil, err
		}
		lon, err := decimal(input["longitude"], -180, 180)
		if err != nil {
			return nil, err
		}
		return c.recordSent(ctx, jid, &waE2E.Message{LocationMessage: &waE2E.LocationMessage{
			DegreesLatitude: proto.Float64(lat), DegreesLongitude: proto.Float64(lon),
		}})
	case "sendContact":
		name, phone := strings.TrimSpace(str(input["name"])), str(input["phone"])
		if name == "" || len(utf16.Encode([]rune(name))) > 128 || strings.ContainsAny(name, "\r\n") || !phoneInput.MatchString(phone) {
			return nil, invalid
		}
		escaped := strings.NewReplacer("\\", "\\\\", ";", "\\;", ",", "\\,").Replace(name)
		card := fmt.Sprintf("BEGIN:VCARD\r\nVERSION:3.0\r\nFN:%s\r\nTEL;TYPE=CELL:%s\r\nEND:VCARD", escaped, phone)
		return c.recordSent(ctx, jid, &waE2E.Message{ContactMessage: &waE2E.ContactMessage{
			DisplayName: proto.String(name), Vcard: proto.String(card),
		}})
	case "edit":
		id := str(input["id"])
		item, err := c.stored(jid, id)
		if err != nil {
			return nil, err
		}
		if item["_own"] != true {
			return nil, invalid
		}
		previous, err := original(item)
		if err != nil || (previous.GetConversation() == "" && previous.GetExtendedTextMessage() == nil) {
			return nil, invalid
		}
		message, err := textMessage(str(input["text"]), replyInfo(previous))
		if err != nil {
			return nil, err
		}
		edit := c.wa.BuildEdit(jid, id, message)
		revision := edit.GetEditedMessage().GetMessage().GetProtocolMessage().GetTimestampMS()
		if _, err = c.wa.SendMessage(ctx, jid, edit); err != nil {
			return nil, err
		}
		data, err := proto.Marshal(message)
		if err != nil {
			return nil, err
		}
		c.messageMu.Lock()
		defer c.messageMu.Unlock()
		item, err = c.stored(jid, id)
		if err != nil {
			return nil, err
		}
		if editTime(item) >= revision {
			return map[string]any{"note": "Accepted"}, nil
		}
		item["body"], item["_proto"], item["_editedAt"] = plainText(message), base64.StdEncoding.EncodeToString(data), revision
		return map[string]any{"note": "Accepted"}, c.history.Put(jid.String(), item)
	case "deleteMessage":
		id := str(input["id"])
		item, err := c.stored(jid, id)
		if err != nil {
			return nil, err
		}
		if item["_own"] != true {
			return nil, invalid
		}
		if _, err = c.wa.SendMessage(ctx, jid, c.wa.BuildRevoke(jid, types.EmptyJID, id)); err != nil {
			return nil, err
		}
		return map[string]any{"note": "Accepted"}, c.history.Delete(jid.String(), id)
	default:
		return nil, errors.New("UNSUPPORTED")
	}
}

func (c *Client) Watch(ctx context.Context, in map[string]any) (any, error) {
	return c.history.Watch(ctx, in)
}

func (c *Client) sendText(ctx context.Context, jid types.JID, input map[string]any) (any, error) {
	reply, err := c.reply(jid, input)
	if err != nil {
		return nil, err
	}
	message, err := textMessage(str(input["text"]), reply)
	if err != nil {
		return nil, err
	}
	return c.recordSent(ctx, jid, message)
}

func (c *Client) dispatchQueued() (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ctx.Err() != nil || c.closed || c.restored || c.wa == nil || !c.wa.IsConnected() || !c.wa.IsLoggedIn() || c.ownJID().IsEmpty() {
		return false, nil
	}
	return c.history.DispatchNext(func(in map[string]any) (any, error) {
		jid, err := c.destination(in)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(c.ctx, 45*time.Second)
		defer cancel()
		return c.sendText(ctx, jid, in)
	})
}
