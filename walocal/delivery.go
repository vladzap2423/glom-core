package walocal

import (
	"database/sql"
	"errors"

	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

type receiptKey struct{ account, chat, id string }

func strongerDelivery(old, new string) string {
	for _, s := range []string{"read", "read_some", "delivered", "delivered_some", "accepted"} {
		if old == s || new == s {
			return s
		}
	}
	return ""
}

func webDelivery(msg *waWeb.WebMessageInfo) string {
	switch msg.GetStatus() {
	case waWeb.WebMessageInfo_SERVER_ACK:
		return "accepted"
	case waWeb.WebMessageInfo_DELIVERY_ACK:
		return "delivered"
	case waWeb.WebMessageInfo_READ, waWeb.WebMessageInfo_PLAYED:
		return "read"
	}
	return ""
}

func (c *Client) advanceLocked(chat, id string, item map[string]any, delivery string) error {
	if item["_own"] != true {
		return nil
	}
	old := str(item["_delivery"])
	next := strongerDelivery(old, delivery)
	if next == old {
		return nil
	}
	item["_delivery"] = next
	return c.history.Put(chat, item)
}

func (c *Client) storeReceipt(evt *events.Receipt) error {
	chat := evt.Chat.ToNonAD()
	if evt.IsFromMe || !supportedChat(chat) || len(evt.MessageIDs) == 0 {
		return nil
	}
	var delivery string
	switch evt.Type {
	case types.ReceiptTypeDelivered:
		delivery = "delivered"
	case types.ReceiptTypeRead, types.ReceiptTypePlayed:
		delivery = "read"
	default:
		return nil
	}
	c.stateMu.Lock()
	lids := c.directory.lids
	own := c.own.ToNonAD()
	c.stateMu.Unlock()
	sender := evt.Sender.ToNonAD()
	if !own.IsEmpty() && (sender == own || evt.SenderAlt.ToNonAD() == own) {
		return nil
	}
	if chat.Server == types.GroupServer {
		// A live group receipt confirms only that participant.
		if sender.User == "" {
			return nil
		}
		if lids != nil && sender.Server == types.HiddenUserServer && !own.IsEmpty() {
			if lid, err := lids.GetLIDForPN(c.ctx, own); err == nil && lid == sender {
				return nil
			}
		}
		delivery += "_some"
	}
	chats := []string{chat.String()}
	if lids != nil && chat.Server != types.GroupServer {
		var other types.JID
		if chat.Server == types.HiddenUserServer {
			other, _ = lids.GetPNForLID(c.ctx, chat)
		} else {
			other, _ = lids.GetLIDForPN(c.ctx, chat)
		}
		if other.User != "" && supportedChat(other) && other.Server != types.GroupServer && other != chat {
			chats = append(chats, other.String())
		}
	}
	c.messageMu.Lock()
	defer c.messageMu.Unlock()
	for _, id := range evt.MessageIDs {
		if id == "" || len(id) > 256 {
			continue
		}
		found := false
		for _, jid := range chats {
			item, err := c.history.Get(jid, id)
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return err
			}
			found = true
			if err = c.advanceLocked(jid, id, item, delivery); err != nil {
				return err
			}
		}
		if found {
			continue
		}
		// A receipt can win the race with SendMessage's acknowledgement.
		// Bound this per-account cache. Unknown IDs never create history rows.
		if c.pendingReceipts == nil {
			c.pendingReceipts = make(map[receiptKey]string)
		}
		for _, jid := range chats {
			k := receiptKey{own.String(), jid, id}
			if _, exists := c.pendingReceipts[k]; !exists && len(c.pendingReceipts) >= 512 {
				for victim := range c.pendingReceipts {
					delete(c.pendingReceipts, victim)
					break
				}
			}
			c.pendingReceipts[k] = strongerDelivery(c.pendingReceipts[k], delivery)
		}
	}
	return nil
}
