package maxlocal

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
)

var _ core.StreamProvider = (*Client)(nil)

// Bind both the session cancellation and the lifetime of this MAX client.
func (c *Client) streamContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(c.ctx, cancel)
	return ctx, func() { stop(); cancel() }
}

func (c *Client) streamReady(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.restored {
		return errors.New("RESTORED_READ_ONLY")
	}
	if c.closed || c.ctx.Err() != nil {
		return errors.New("MAX account closed")
	}
	if !c.ready || c.w == nil || c.session.Account == "" {
		return errors.New("OFFLINE")
	}
	return nil
}

func (c *Client) UploadStream(parent context.Context, in map[string]any, src core.StreamFile, size int64) (any, error) {
	if size > core.StreamLimit {
		return nil, core.ErrMediaTooLarge
	}
	if size <= 0 || src == nil {
		return nil, core.ErrInvalidMedia
	}
	ctx, cancel := c.streamContext(parent)
	defer cancel()
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.streamReady(ctx); err != nil {
		return nil, err
	}
	c.drainEvents()
	chat, err := c.chat(in)
	if err != nil {
		return nil, err
	}
	return c.uploadMedia(ctx, chat, in, src, size)
}

func (c *Client) DownloadStream(parent context.Context, in map[string]any, dst core.StreamFile) error {
	if dst == nil {
		return core.ErrInvalidMedia
	}
	ctx, cancel := c.streamContext(parent)
	defer cancel()
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.streamReady(ctx); err != nil {
		return err
	}
	c.drainEvents()
	chat, err := c.chat(in)
	if err != nil {
		return err
	}
	r, err := c.reference(chat, in)
	if err != nil {
		return err
	}
	raw, err := c.downloadURL(ctx, chat, r.mid, r.ref)
	if err != nil {
		return err
	}
	client, account, w := c.assetClient(streamHTTP), c.session.Account, c.w
	c.mu.Unlock()
	sink, resumable := dst.(core.ResumeSink)
	if resumable {
		err = resumeAsset(ctx, client, raw, sink, resumeKey(account, r))
	} else {
		err = freshAsset(ctx, client, raw, dst)
	}
	c.mu.Lock()
	if err == nil {
		err = c.checkTransfer(ctx, w, account)
	}
	if err == nil {
		err = c.checkReference(r)
	}
	if err != nil && !resumable {
		c.mu.Unlock()
		_ = dst.Truncate(0)
		c.mu.Lock()
	}
	return err
}

func freshAsset(ctx context.Context, client *http.Client, raw string, dst core.StreamFile) error {
	if err := dst.Truncate(0); err != nil {
		return err
	}
	if _, err := dst.Seek(0, io.SeekStart); err != nil {
		return err
	}
	return transferAsset(ctx, client, http.MethodGet, raw, nil, 0, nil, dst, core.StreamLimit)
}

func (c *Client) checkTransfer(ctx context.Context, w *wire, account string) error {
	if err := c.streamReady(ctx); err != nil {
		return err
	}
	if c.w != w || c.session.Account != account {
		return errors.New("MAX session changed")
	}
	select {
	case <-w.done:
		return errors.New("MAX disconnected")
	default:
		return nil
	}
}

// An upload confirmation can arrive before the HTTP response. Register before
// releasing mu so the normal event loop can continue handling sync and pings.
type attachmentID struct {
	wire *wire
	key  string
	id   int64
}

func (c *Client) postMedia(ctx context.Context, raw string, body io.Reader, size int64, headers map[string]string, id attachmentID) ([]byte, error) {
	var confirmed chan struct{}
	if id.key != "" {
		if c.confirmations == nil {
			c.confirmations = make(map[attachmentID]chan struct{})
		}
		if c.confirmations[id] != nil {
			return nil, errors.New("Duplicate MAX upload ID")
		}
		confirmed = make(chan struct{}, 1)
		c.confirmations[id] = confirmed
		defer delete(c.confirmations, id)
	}
	var result bytes.Buffer
	client, account, w := c.assetClient(streamHTTP), c.session.Account, c.w
	c.mu.Unlock()
	err := transferAsset(ctx, client, http.MethodPost, raw, body, size, headers, &result, 1<<20)
	if err == nil && confirmed != nil {
		timer := time.NewTimer(45 * time.Second)
		defer timer.Stop()
		select {
		case <-confirmed:
		case <-ctx.Done():
			err = ctx.Err()
		case <-w.done:
			err = errors.New("MAX disconnected")
		case <-timer.C:
			err = errors.New("MAX upload confirmation timed out")
		}
	}
	c.mu.Lock()
	if err != nil {
		return nil, err
	}
	if err := c.checkTransfer(ctx, w, account); err != nil {
		return nil, err
	}
	c.drainEvents()
	return result.Bytes(), nil
}
