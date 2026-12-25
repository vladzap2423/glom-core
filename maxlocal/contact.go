package maxlocal

import (
	"errors"
	"github.com/vladzap2423/pingvela-core/internal/contact"
	"strings"
)

func contactError(err error, lookup bool) fields {
	var reject apiError
	if errors.As(err, &reject) {
		if rejectionCode(reject) == "MAX_LIMIT" {
			return contact.Fail("CONTACT_LIMIT")
		}
		if lookup {
			return contact.Fail("CONTACT_UNAVAILABLE")
		}
		return contact.Fail("CONTACT_REJECTED")
	}
	return contact.Fail("CONTACT_OFFLINE")
}

// Execute only explicit single-number lookups. ADD requires a second user action.
func (c *Client) contactAction(op string, input fields) fields {
	req, code := contact.Parse(op, input)
	if code != "" {
		return contact.Fail(code)
	}
	self, ok := number(c.session.Account)
	if !c.ready || c.w == nil || c.restored || !ok || self <= 0 {
		return contact.Fail("CONTACT_OFFLINE")
	}
	result, err := c.w.invoke(c.ctx, 46, fields{"phone": req.Phone})
	if err != nil {
		return contactError(err, true)
	}
	if result["error"] != nil && result["error"] != "" {
		return contactError(apiError{code: text(result["error"])}, true)
	}
	user := object(result["contact"])
	uid, ok := number(user["id"])
	if !ok || uid <= 0 || uid == self {
		return contact.Fail("CONTACT_UNAVAILABLE")
	}
	if pn := identifier(user["phone"]); pn != "" && pn != "0" && strings.TrimPrefix(pn, "+") != req.Phone[1:] {
		return contact.Fail("CONTACT_CHANGED")
	}
	ref := req.Reference(c.history.Key(identifier(uid)))
	title := contactName(user)
	if title == "" {
		title = req.Phone
	}
	if !req.Add {
		return fields{"ok": true, "contactId": ref, "title": title}
	}
	if req.Expected != ref {
		return contact.Fail("CONTACT_CHANGED")
	}
	dialog := identifier(self ^ uid)
	if known := c.chats[dialog]; known != nil && c.dialogPeer(known) != identifier(uid) {
		return contact.Fail("CONTACT_CHANGED")
	}
	result, err = c.w.invoke(c.ctx, 34, fields{"contactId": uid, "action": "ADD"})
	if err != nil {
		return contactError(err, false)
	}
	if result["error"] != nil && result["error"] != "" {
		return contactError(apiError{code: text(result["error"])}, false)
	}
	updated := object(result["contact"])
	if identifier(updated["id"]) != identifier(uid) {
		return contact.Fail("CONTACT_REJECTED")
	}
	c.putContact(user)
	c.putContact(updated)
	if name := contactName(c.contacts[identifier(uid)]); name != "" {
		title = name
	}
	if err := c.history.OpenContact(dialog, title, req.Name); err != nil {
		return contact.Fail("CONTACT_STORAGE")
	}
	if req.Name != "" {
		title = req.Name
	}
	return fields{"ok": true, "title": title, "key": c.history.Key(dialog), "contactId": ref}
}
