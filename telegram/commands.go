package telegram

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"unicode"

	"github.com/vladzap2423/pingvela-core/core"
	"github.com/vladzap2423/pingvela-core/internal/contact"
	"github.com/vladzap2423/pingvela-core/internal/phone"
)

var usernameRE = regexp.MustCompile("^[a-zA-Z0-9_]{3,32}$")

func (c *Client) contact(ctx context.Context, op string, in obj) (any, error) {
	username := strings.TrimPrefix(strings.TrimSpace(str(in["username"])), "@")
	name := strings.TrimSpace(str(in["name"]))
	if len([]rune(name)) > 80 || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return nil, invalid
	}
	var user obj
	var err error
	var number, identity string
	if username != "" {
		if str(in["phone"]) != "" || !usernameRE.MatchString(username) {
			return nil, invalid
		}
		identity = strings.ToLower(username)
		var row obj
		row, err = c.td.Do(ctx, "searchPublicChat", obj{"username": username})
		if err == nil {
			if typ(row["type"]) != "chatTypePrivate" {
				return contact.Fail("CONTACT_UNAVAILABLE"), nil
			}
			user, err = c.td.Do(ctx, "getUser", obj{"user_id": integer(object(row["type"])["user_id"])})
		}
	} else {
		number, err = phone.Normalize(str(in["phone"]))
		if err != nil {
			return contact.Fail("INVALID_PHONE"), nil
		}
		identity = number
		user, err = c.td.Do(ctx, "searchUserByPhoneNumber", obj{"phone_number": number, "only_local": false})
	}
	if err != nil {
		switch err.Error() {
		case "NOT_FOUND", "USERNAME_NOT_OCCUPIED", "PHONE_NUMBER_INVALID":
			return contact.Fail("CONTACT_UNAVAILABLE"), nil
		}
		return nil, err
	}
	id := integer(user["id"])
	if id <= 0 || typ(user["type"]) == "userTypeDeleted" {
		return contact.Fail("CONTACT_UNAVAILABLE"), nil
	}
	ref := contact.Request{Phone: identity}.Reference(c.scope.Key(dec(id)))
	title := userName(user)
	if title == "" {
		title = identity
	}
	if op == "lookupContact" {
		return obj{"ok": true, "contactId": ref, "title": title}, nil
	}
	if op == "addContact" {
		if ref != str(in["contactId"]) {
			return contact.Fail("CONTACT_CHANGED"), nil
		}
		if name == "" {
			name = title
		}
		_, err = c.td.Do(ctx, "addContact", obj{"user_id": id, "share_phone_number": false, "contact": obj{"@type": "importedContact", "phone_number": number, "first_name": name, "last_name": ""}})
		if err != nil {
			return nil, err
		}
	}
	chat, err := c.td.Do(ctx, "createPrivateChat", obj{"user_id": id, "force": true})
	if err != nil {
		return nil, err
	}
	if integer(object(chat["type"])["user_id"]) != id {
		return contact.Fail("CONTACT_CHANGED"), nil
	}
	c.store.Signal(core.Chat, dec(integer(chat["id"])))
	row := c.chatRow(chat)
	row["contactId"] = ref
	row["ok"] = true
	return row, nil
}
func (c *Client) command(ctx context.Context, chat int64, operation string, in obj) (any, error) {
	if _, err := c.getChat(ctx, chat); err != nil {
		return nil, err
	}
	req := object(in["request"])
	op := str(req["op"])
	if operation == "react" {
		req = in
		op = "react"
	}
	fields := obj{"chat_id": chat}
	method := ""
	if op == "sendLocation" {
		lat, ok := req["latitude"].(float64)
		lon, ok2 := req["longitude"].(float64)
		if !ok || !ok2 || lat < -90 || lat > 90 || lon < -180 || lon > 180 {
			return nil, invalid
		}
		return c.send(ctx, chat, nil, obj{"@type": "inputMessageLocation", "location": obj{"@type": "location", "latitude": lat, "longitude": lon}})
	}
	if op == "sendContact" {
		n, err := phone.Normalize(str(req["phone"]))
		name := strings.TrimSpace(str(req["name"]))
		if err != nil || name == "" || len([]rune(name)) > 128 {
			return nil, invalid
		}
		return c.send(ctx, chat, nil, obj{"@type": "inputMessageContact", "contact": obj{"@type": "contact", "phone_number": n, "first_name": name}})
	}
	id, err := parseID(req["id"])
	if err != nil && op != "typing" {
		return nil, err
	}
	switch op {
	case "forward":
		to, err := c.chat(req["to"])
		if err != nil {
			return nil, err
		}
		if _, err = c.getChat(ctx, to); err != nil {
			return nil, err
		}
		return c.submit(ctx, "forwardMessages", to, obj{"chat_id": to, "from_chat_id": chat, "message_ids": []int64{id}})
	case "typing":
		method = "sendChatAction"
		fields["action"] = obj{"@type": "chatActionTyping"}
	case "pin":
		method = "pinChatMessage"
		fields["message_id"] = id
		fields["disable_notification"] = true
	case "edit":
		content, err := textContent(str(req["text"]))
		if err != nil {
			return nil, err
		}
		method = "editMessageText"
		fields["message_id"] = id
		fields["input_message_content"] = content
	case "deleteMessage":
		method = "deleteMessages"
		fields["message_ids"] = []int64{id}
		fields["revoke"] = true
	case "react":
		emoji := strings.TrimSpace(str(req["emoji"]))
		if emoji == "" || len([]rune(emoji)) > 32 {
			return nil, invalid
		}
		method = "addMessageReaction"
		if in["remove"] == true {
			method = "removeMessageReaction"
		}
		fields["message_id"] = id
		fields["reaction_type"] = obj{"@type": "reactionTypeEmoji", "emoji": emoji}
	default:
		return nil, unsupported
	}
	res, err := c.td.Do(ctx, method, fields)
	if err != nil {
		return nil, err
	}
	if op == "edit" && (integer(res["id"]) != id || integer(res["chat_id"]) != chat) {
		return nil, errors.New("EDIT_FAILED")
	}
	if op != "typing" {
		c.store.Signal(core.Messages, dec(chat))
	}
	return obj{"note": "Готово"}, nil
}
