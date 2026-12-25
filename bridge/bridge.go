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
)

type Client struct {
	session *core.Session
	once    sync.Once
	path    string
}

var openSlots sync.Map

func Open(source, dir, slot string, key []byte) (*Client, error) {
	u, e := uuid.Parse(slot)
	if e != nil || !strings.EqualFold(slot, u.String()) || len(key) != 32 || !filepath.IsAbs(dir) || (source != "MAX" && source != "WhatsApp") {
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
	_, markerErr := os.Lstat(filepath.Join(path, ".restored"))
	if markerErr != nil && !errors.Is(markerErr, os.ErrNotExist) {
		openSlots.Delete(path)
		return nil, errors.New("STORAGE_ERROR")
	}
	restored := markerErr == nil
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("pingvela/mobile/v1/" + source + "/" + slot))
	p, e := create(source, path, slot, mac.Sum(nil), restored)
	if e != nil {
		openSlots.Delete(path)
		return nil, errors.New("OPEN_FAILED")
	}
	return &Client{session: core.NewSession(p, restored), path: path}, nil
}
func (c *Client) Call(op, inputJSON string) (string, error) {
	return c.session.Call(op, inputJSON)
}
func (c *Client) Close() error {
	var err error
	c.once.Do(func() {
		err = c.session.Close()
		openSlots.Delete(c.path)
	})
	return err
}
