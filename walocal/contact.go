package walocal

import (
	"context"
	"errors"
	"strings"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"github.com/vladzap2423/pingvela-core/internal/contact"
)

func (c *Client) contactAction(ctx context.Context, op string, input contact.Result) contact.Result {
	req, code := contact.Parse(op, input)
	if code != "" {
		return contact.Fail(code)
	}
	if c.wa == nil || c.restored || !c.wa.IsLoggedIn() {
		return contact.Fail("CONTACT_OFFLINE")
	}
	matches, err := c.wa.IsOnWhatsApp(ctx, []string{req.Phone})
	switch {
	case errors.Is(err, whatsmeow.ErrIQRateOverLimit), errors.Is(err, whatsmeow.ErrIQResourceLimit):
		return contact.Fail("CONTACT_LIMIT")
	case errors.Is(err, whatsmeow.ErrIQForbidden), errors.Is(err, whatsmeow.ErrIQNotAllowed):
		return contact.Fail("CONTACT_REJECTED")
	case err != nil:
		return contact.Fail("CONTACT_OFFLINE")
	case len(matches) != 1 || !matches[0].IsIn:
		return contact.Fail("CONTACT_UNAVAILABLE")
	}
	return c.confirmContact(ctx, req, matches[0])
}

func (c *Client) confirmContact(ctx context.Context, req contact.Request, match types.IsOnWhatsAppResponse) contact.Result {
	jid := match.JID
	if !match.IsIn || !supportedChat(jid) || jid.Server == types.GroupServer {
		return contact.Fail("CONTACT_UNAVAILABLE")
	}
	if match.Query != "" && strings.TrimPrefix(match.Query, "+") != req.Phone[1:] {
		return contact.Fail("CONTACT_CHANGED")
	}
	pn := match.PhoneNumber
	if jid.Server == types.DefaultUserServer {
		pn = jid
	}
	if !pn.IsEmpty() && (pn.Server != types.DefaultUserServer || pn.User != req.Phone[1:]) {
		return contact.Fail("CONTACT_CHANGED")
	}
	if pn.IsEmpty() && match.Query == "" {
		return contact.Fail("CONTACT_UNAVAILABLE")
	}
	c.stateMu.Lock()
	d := c.directory
	c.stateMu.Unlock()
	if jid.Server == types.DefaultUserServer && d.lids != nil {
		if lid, err := d.lids.GetLIDForPN(ctx, jid); err == nil && supportedChat(lid) && lid.Server == types.HiddenUserServer {
			jid = lid
		}
	}
	// The service can switch addressing modes. Prefer an existing conversation.
	dest := jid.String()
	if !pn.IsEmpty() && jid != pn {
		if _, err := c.history.Call("draft", contact.Result{"key": c.history.Key(dest)}); err != nil {
			if _, err = c.history.Call("draft", contact.Result{"key": c.history.Key(pn.String())}); err == nil {
				dest = pn.String()
			}
		}
	}
	ref := req.Reference(c.history.Key(jid.String()))
	title := d.lookup(ctx, jid).name
	if title == "" && match.VerifiedName != nil && match.VerifiedName.Details != nil {
		title = match.VerifiedName.Details.GetVerifiedName()
	}
	if title == "" {
		title = req.Phone
	}
	if !req.Add {
		return contact.Result{"ok": true, "title": title, "contactId": ref}
	}
	if ref != req.Expected {
		return contact.Fail("CONTACT_CHANGED")
	}
	if err := c.history.OpenContact(dest, title, req.Name); err != nil {
		return contact.Fail("CONTACT_STORAGE")
	}
	if req.Name != "" {
		title = req.Name
	}
	return contact.Result{"ok": true, "contactId": ref, "title": title, "key": c.history.Key(dest)}
}
