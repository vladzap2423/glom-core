package maxlocal

import (
	"context"
	"errors"
)

func (c *Client) StreamOwner(ctx context.Context) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ctx.Err() != nil || c.closed || c.session.Account == "" {
		return "", errors.New("NOT_AUTHORIZED")
	}
	return c.session.Account, nil
}
func (c *Client) StreamRevision(ctx context.Context, in fields) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	c.drainEvents()
	chat, err := c.chat(in)
	if err != nil {
		return "", err
	}
	ref, err := c.reference(chat, in)
	if err != nil {
		return "", err
	}
	return resumeKey(c.session.Account, ref), nil
}
