// Package bridge is the only public gomobile surface. Provider state belongs to one slot.
package bridge

import (
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/google/uuid"

	"github.com/vladzap2423/pingvela-core/core"
	"github.com/vladzap2423/pingvela-core/internal/sqlfile"
	"github.com/vladzap2423/pingvela-core/internal/transfer"
	"github.com/vladzap2423/pingvela-core/telegram"
)

type Client struct {
	session *core.Session
	once    sync.Once
	path    string
	lock    *os.File
	streams *transfer.Manager
}

var openSlots sync.Map

func Open(source, dir, slot string, key []byte) (*Client, error) {
	if source != "MAX" && source != "WhatsApp" && source != "Telegram" {
		return nil, errors.New("INVALID_CONFIG")
	}
	return openProfile(source, dir, slot, key, nil)
}

// OpenTelegram loads the application's trusted, platform-specific TDLib.
// Never take a library path from a message, remote client or MCP tool.
func OpenTelegram(dir, slot string, key []byte, tdlibPath string, apiID int64, apiHash string) (*Client, error) {
	cfg := &telegram.Config{Library: tdlibPath, APIID: apiID, APIHash: apiHash}
	if !cfg.Valid() {
		return nil, errors.New("INVALID_CONFIG")
	}
	return openProfile("Telegram", dir, slot, key, cfg)
}
func openProfile(source, dir, slot string, key []byte, tg *telegram.Config) (*Client, error) {
	u, e := uuid.Parse(slot)
	if e != nil || !strings.EqualFold(slot, u.String()) || len(key) != 32 || !filepath.IsAbs(dir) {
		return nil, errors.New("INVALID_CONFIG")
	}
	if source == "WhatsApp" && !hasWhatsApp {
		return nil, errors.New("PROVIDER_DISABLED")
	}
	slot = u.String()
	path := filepath.Join(dir, slot)
	if e = os.MkdirAll(path, 0700); e != nil {
		return nil, errors.New("STORAGE_ERROR")
	}
	if path, e = filepath.EvalSymlinks(path); e != nil {
		return nil, errors.New("STORAGE_ERROR")
	}
	if _, loaded := openSlots.LoadOrStore(path, true); loaded {
		return nil, errors.New("BUSY")
	}
	lock, e := sqlfile.LockProfile(path)
	if e != nil {
		openSlots.Delete(path)
		return nil, e
	}
	_, markerErr := os.Lstat(filepath.Join(path, ".restored"))
	if markerErr != nil && !errors.Is(markerErr, os.ErrNotExist) {
		lock.Close()
		openSlots.Delete(path)
		return nil, errors.New("STORAGE_ERROR")
	}
	restored := markerErr == nil
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("pingvela/mobile/v1/" + source + "/" + slot))
	var p core.Provider
	if source == "Telegram" {
		switch {
		case restored && tg == nil:
			p, e = telegram.NewRestored(path, slot, key)
		case restored:
			e = errors.New("RESTORED_READ_ONLY")
		case tg == nil:
			e = errors.New("INVALID_CONFIG")
		default:
			p, e = telegram.New(path, slot, key, *tg)
		}
	} else {
		p, e = create(source, path, slot, mac.Sum(nil), restored)
	}
	if e != nil {
		lock.Close()
		openSlots.Delete(path)
		if source == "Telegram" {
			return nil, e
		}
		return nil, errors.New("OPEN_FAILED")
	}
	var streams *transfer.Manager
	scope := core.Scope{Source: source, Slot: slot}
	if restored {
		streams, e = transfer.New(p, scope, path)
	} else {
		streams, e = transfer.NewPersistent(p, scope, path, key)
	}
	if e != nil {
		p.Close()
		lock.Close()
		openSlots.Delete(path)
		return nil, e
	}
	return &Client{session: core.NewSession(streams, restored), path: path, lock: lock, streams: streams}, nil
}
func (c *Client) Call(op, inputJSON string) (string, error) {
	return c.session.Call(op, inputJSON)
}
func (c *Client) Close() error {
	var err error
	c.once.Do(func() {
		c.streams.Stop()
		err = errors.Join(c.session.Close(), c.lock.Close())
		openSlots.Delete(c.path)
	})
	return err
}

// WriteChunk and ReadChunk avoid Base64 on mobile bindings. Allocate a
// handle via Call first. A handle belongs only to the client which issued it.
func (c *Client) WriteChunk(id string, offset int64, data []byte) (int64, error) {
	return c.streams.WriteChunk(id, offset, data)
}
func (c *Client) ReadChunk(id string, offset int64) ([]byte, error) {
	return c.streams.ReadChunk(id, offset)
}
