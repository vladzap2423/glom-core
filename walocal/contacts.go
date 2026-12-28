package walocal

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

// The two stores are scoped to this linked device. Never derive a phone
// number from the digits of a LID, or change the address used for delivery.
type directory struct {
	contacts store.ContactStore
	lids     store.LIDStore
}

func deviceDirectory(d *store.Device) directory {
	if d == nil || d.GetJID().IsEmpty() {
		return directory{}
	}
	return directory{d.Contacts, d.LIDs}
}

type identity struct{ name, phone, redacted, other string }

func (d directory) lookup(ctx context.Context, j types.JID) identity {
	var other types.JID
	if d.lids != nil {
		if j.Server == types.HiddenUserServer {
			other, _ = d.lids.GetPNForLID(ctx, j)
		} else {
			other, _ = d.lids.GetLIDForPN(ctx, j)
		}
	}
	var a, b types.ContactInfo
	if d.contacts != nil {
		a, _ = d.contacts.GetContact(ctx, j)
		if !other.IsEmpty() {
			b, _ = d.contacts.GetContact(ctx, other)
		}
	}
	var phone string
	if j.Server == types.DefaultUserServer {
		phone = j.User
	} else if other.Server == types.DefaultUserServer {
		phone = other.User
	}
	var name string
	for _, candidate := range []string{a.FullName, b.FullName, a.FirstName, b.FirstName, a.BusinessName, b.BusinessName, a.PushName, b.PushName} {
		if n := cleanName(candidate, j.User, other.User); n != "" {
			name = n
			break
		}
	}
	return identity{name, phone, first(a.RedactedPhone, b.RedactedPhone), other.User}
}

func cleanName(value, user, alt string) string {
	v := strings.TrimSpace(value)
	if v == "" || v == "-" || v == "Без имени" || v == user || v == alt || v == "+"+user || v == "+"+alt {
		return ""
	}
	for _, s := range []string{"@lid", "@s.whatsapp.net", "@g.us"} {
		if strings.HasSuffix(strings.ToLower(v), s) {
			return ""
		}
	}
	return v
}

func (c *Client) names(includeAuthors bool) func(string, string) string {
	c.stateMu.Lock()
	d := c.directory
	c.stateMu.Unlock()
	var aliases, titles map[string]string
	if includeAuthors {
		aliases, titles = c.history.WhatsAppNames()
	}
	cache := make(map[types.JID]identity)
	return func(raw, stored string) string {
		j, err := types.ParseJID(raw)
		if err != nil || j.User == "" {
			return stored
		}
		j = j.ToNonAD()
		if j.Server == types.GroupServer {
			if stored == "" || stored == raw {
				return "Группа WhatsApp"
			}
			return stored
		}
		if !supportedChat(j) {
			return stored
		}
		info, ok := cache[j]
		if !ok {
			info = d.lookup(c.ctx, j)
			cache[j] = info
		}
		alt := ""
		if info.other != "" {
			server := types.DefaultUserServer
			if j.Server == types.DefaultUserServer {
				server = types.HiddenUserServer
			}
			alt = types.NewJID(info.other, server).String()
		}
		if alias := first(aliases[j.String()], aliases[alt]); alias != "" {
			return alias
		}
		if info.name != "" {
			return info.name
		}
		for _, value := range []string{titles[j.String()], titles[alt], stored} {
			if n := cleanName(value, j.User, info.other); n != "" && n != "+"+info.phone {
				return n
			}
		}
		if info.phone != "" && strings.Trim(info.phone, "0123456789") == "" {
			return "+" + info.phone
		}
		if info.redacted != "" {
			return info.redacted
		}
		if n := cleanName(stored, j.User, info.other); n != "" {
			return n
		}
		sum := sha256.Sum256([]byte(j.String()))
		return fmt.Sprintf("Участник · %X", sum[:2])
	}
}

// Only the linked device's reciprocal mapping is evidence of a shared address.
func (c *Client) peerAddress(j types.JID) types.JID {
	c.stateMu.Lock()
	lids := c.directory.lids
	c.stateMu.Unlock()
	if lids == nil || !supportedChat(j) || j.Server == types.GroupServer {
		return types.EmptyJID
	}
	lookup, reverse := lids.GetLIDForPN, lids.GetPNForLID
	server := types.HiddenUserServer
	if j.Server == types.HiddenUserServer {
		lookup, reverse = reverse, lookup
		server = types.DefaultUserServer
	}
	peer, err := lookup(c.ctx, j)
	if err != nil || peer.Server != server || !supportedChat(peer) {
		return types.EmptyJID
	}
	if back, err := reverse(c.ctx, peer); err != nil || back != j {
		return types.EmptyJID
	}
	return peer
}
