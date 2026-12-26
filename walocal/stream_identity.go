package walocal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"go.mau.fi/whatsmeow/proto/waE2E"
)

func (c *Client) StreamOwner(ctx context.Context) (string, error) {
	owner := c.ownJID()
	if ctx.Err() != nil || owner.IsEmpty() {
		return "", errors.New("NOT_AUTHORIZED")
	}
	return owner.String(), nil
}
func (c *Client) StreamRevision(ctx context.Context, in map[string]any) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	jid, err := c.streamDestination(ctx, in)
	if err != nil {
		return "", err
	}
	row, err := c.stored(jid, str(in["id"]))
	if err != nil {
		return "", err
	}
	msg, err := original(row)
	if err != nil {
		return "", err
	}
	part := attachment(msg).part
	if part == nil || msg.GetImageMessage().GetViewOnce() || msg.GetVideoMessage().GetViewOnce() || msg.GetAudioMessage().GetViewOnce() {
		return "", errors.New("NOT_FOUND")
	}
	if p, ok := part.(interface{ GetContextInfo() *waE2E.ContextInfo }); ok && p.GetContextInfo().GetExpiration() > 0 {
		return "", nil
	}
	sum := sha256.Sum256([]byte(str(row["_proto"])))
	return hex.EncodeToString(sum[:]), nil
}
