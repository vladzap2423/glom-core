package walocal

import (
	"context"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

type historyRequester interface {
	BuildHistorySyncRequest(*types.MessageInfo, int) *waE2E.Message
	SendPeerMessage(context.Context, *waE2E.Message) (whatsmeow.SendResponse, error)
}

func historyFailure(reason string) map[string]any {
	return map[string]any{"ok": false, "error": reason}
}

// requestHistory runs under mu only on explicit request. The acknowledgement
// means that the request was accepted, not that the primary phone has a page.
// HistorySync_ON_DEMAND arrives independently through the normal event handler.
func (c *Client) requestHistory(input map[string]any, peer historyRequester) map[string]any {
	jid, err := c.destination(input)
	id := str(input["lastId"])
	if err != nil || id == "" || len(id) > 512 {
		return historyFailure("invalid_cursor")
	}
	oldest, err := c.history.Oldest(jid.String())
	stamp, _ := oldest["time"].(float64)
	own, known := oldest["_own"].(bool)
	if err != nil || str(oldest["id"]) != id || stamp < 1000 || !known {
		return historyFailure("invalid_cursor")
	}
	now := time.Now()
	key := receiptKey{c.ownJID().String(), jid.String(), id}
	if now.Before(c.historyRequests[key]) {
		return historyFailure("cooldown")
	}
	for k, until := range c.historyRequests {
		if !now.Before(until) {
			delete(c.historyRequests, k)
		}
	}
	if c.historyRequests == nil {
		c.historyRequests = make(map[receiptKey]time.Time)
	}
	info := &types.MessageInfo{MessageSource: types.MessageSource{Chat: jid, IsFromMe: own, IsGroup: jid.Server == types.GroupServer}, ID: id, Timestamp: time.UnixMilli(int64(stamp))}
	ctx, cancel := context.WithTimeout(c.ctx, 12*time.Second)
	defer cancel()
	_, err = peer.SendPeerMessage(ctx, peer.BuildHistorySyncRequest(info, 50))
	if err != nil {
		c.historyRequests[key] = time.Now().Add(5 * time.Second)
		return historyFailure("request_failed")
	}
	c.historyRequests[key] = time.Now().Add(30 * time.Second)
	return map[string]any{"ok": true}
}
