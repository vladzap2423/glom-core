package walocal

import (
	"context"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/types"
)

func personalJID(raw string) types.JID {
	j, err := types.ParseJID(raw)
	if err != nil || j.User == "" || (j.Server != types.DefaultUserServer && j.Server != types.HiddenUserServer) {
		return types.EmptyJID
	}
	return j.ToNonAD()
}

// The linked device can receive inline contacts and profile names in
// conversation chunks as well as dedicated PUSH_NAME syncs. Fill gaps only:
// an older history chunk must not replace a newer saved name.
func (c *Client) syncNames(ctx context.Context, data *waHistorySync.HistorySync) error {
	c.stateMu.Lock()
	d := c.directory
	c.stateMu.Unlock()
	if d.contacts == nil {
		return nil
	}
	remember := func(j types.JID, name string) error {
		if j.IsEmpty() {
			return nil
		}
		name = cleanName(name, j.User, "")
		if name == "" {
			return nil
		}
		old, err := d.contacts.GetContact(ctx, j)
		if err != nil || cleanName(old.PushName, j.User, "") != "" {
			return err
		}
		_, _, err = d.contacts.PutPushName(ctx, j, name)
		return err
	}
	for _, v := range data.GetInlineContacts() {
		pn, lid := personalJID(v.GetPnJID()), personalJID(v.GetLidJID())
		if pn.Server == types.DefaultUserServer && lid.Server == types.HiddenUserServer && d.lids != nil {
			if err := d.lids.PutLIDMapping(ctx, lid, pn); err != nil {
				return err
			}
		}
		j := pn
		if j.IsEmpty() {
			j = lid
		}
		if j.IsEmpty() {
			continue
		}
		full, given := cleanName(v.GetFullName(), pn.User, lid.User), cleanName(v.GetFirstName(), pn.User, lid.User)
		if full == "" && given == "" {
			if err := remember(j, v.GetUsername()); err != nil {
				return err
			}
			continue
		}
		old, err := d.contacts.GetContact(ctx, j)
		if err != nil {
			return err
		}
		if old.FullName == "" && old.FirstName == "" {
			if err = d.contacts.PutContactName(ctx, j, given, full); err != nil {
				return err
			}
		}
	}
	for _, v := range data.GetPushnames() {
		if err := remember(personalJID(v.GetID()), v.GetPushname()); err != nil {
			return err
		}
	}
	for _, chat := range data.GetConversations() {
		for _, m := range chat.GetMessages() {
			msg := m.GetMessage()
			if msg.GetKey().GetFromMe() || msg.GetPushName() == "" {
				continue
			}
			j := personalJID(chat.GetID())
			if j.IsEmpty() {
				j = personalJID(first(msg.GetParticipant(), msg.GetKey().GetParticipant()))
			}
			if err := remember(j, msg.GetPushName()); err != nil {
				return err
			}
		}
	}
	return nil
}
