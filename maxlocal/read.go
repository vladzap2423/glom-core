package maxlocal

import (
	"errors"
	"time"
)

// Expose only fixed categories to the bridge. Server details can include private data.
func readFailure(err error) error {
	var reject apiError
	var transport wireFailure
	switch {
	case errors.As(err, &reject):
		if rejectionCode(reject) == "MAX_LIMIT" {
			return errors.New("MAX_READ_LIMIT")
		}
		return errors.New("MAX_READ_REJECTED")
	case errors.As(err, &transport):
		switch transport {
		case wireClosed, wireTimeout, wireWrite:
			return errors.New("MAX_READ_CONNECTION")
		}
		return errors.New("MAX_READ_RESPONSE")
	default:
		return errors.New("MAX_READ_STORAGE")
	}
}

func (c *Client) markRead(cid int64, last string) (any, error) {
	c.drainEvents()
	// A signed ID is valid here only when it matches the server message at
	// the head of this account's chat. Never mark a newer unseen message.
	mid, ok := number(last)
	if !ok || mid == 0 || identifier(mid) != last {
		return nil, errors.New("MAX_READ_ID")
	}
	chat := identifier(cid)
	count, err := c.history.ReadHead(chat, last)
	if err != nil {
		if err.Error() == "CHANGED_CHAT" {
			return nil, err
		}
		return nil, readFailure(err)
	}
	reply, err := c.w.invoke(c.ctx, 50, fields{"type": "READ_MESSAGE", "chatId": cid, "messageId": mid, "mark": time.Now().UnixMilli()})
	if err != nil {
		var failure wireFailure
		if errors.As(err, &failure) && c.session.Token != "" {
			// Publish offline before the UI reload. The same still-visible
			// message becomes eligible for acknowledgement on reconnect.
			c.connectionLost()
		}
		return nil, readFailure(err)
	}
	if code := reply["error"]; code != nil && code != "" {
		return nil, readFailure(apiError{code: text(code)})
	}
	c.drainEvents()
	result, err := c.history.ConfirmRead(chat, last, count)
	if err != nil && err.Error() != "CHANGED_CHAT" {
		return nil, readFailure(err)
	}
	return result, err
}
