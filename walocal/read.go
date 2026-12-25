package walocal

import (
	"context"
	"time"

	"go.mau.fi/whatsmeow/types"
)

type sendReceipt func(context.Context, []types.MessageID, time.Time, types.JID, types.JID, ...types.ReceiptType) error

func (c *Client) sendReads(ctx context.Context, jid types.JID, last any, send sendReceipt) (any, error) {
	targets, count, err := c.history.ReadTargets(jid.String(), last)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	for raw, ids := range targets {
		sender := types.EmptyJID
		if jid.Server == types.GroupServer {
			sender, err = types.ParseJID(raw)
			if err != nil || sender.User == "" || (sender.Server != types.DefaultUserServer && sender.Server != types.HiddenUserServer) {
				return nil, invalid
			}
		}
		for len(ids) > 0 {
			n := min(len(ids), 100)
			if err := send(ctx, ids[:n], now, jid, sender); err != nil {
				return nil, err
			}
			ids = ids[n:]
		}
	}
	return c.history.ConfirmRead(jid.String(), last, count)
}
