// Package telegram adapts TDLib to the same local provider contract as MAX and WhatsApp.
package telegram

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
	"github.com/vladzap2423/pingvela-core/history"
)

const source = "Telegram"

type obj = map[string]any
type Config struct {
	Library string
	APIID   int64
	APIHash string
}

func (c Config) Valid() bool {
	if !filepath.IsAbs(c.Library) || strings.ContainsRune(c.Library, 0) || c.APIID <= 0 || c.APIID > 2147483647 || len(c.APIHash) != 32 {
		return false
	}
	_, err := hex.DecodeString(c.APIHash)
	return err == nil
}

var invalid = errors.New("INVALID_INPUT")
var unauthorized = errors.New("NOT_AUTHORIZED")
var unsupported = errors.New("UNSUPPORTED")
var notFound = errors.New("NOT_FOUND")

func str(v any) string { x, _ := v.(string); return x }
func object(v any) obj { x, _ := v.(obj); return x }
func list(v any) []any { x, _ := v.([]any); return x }
func typ(v any) string { return str(object(v)["@type"]) }
func integer(v any) int64 {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int64:
		return x
	case float64:
		if x >= -(1<<53-1) && x < 1<<53 && float64(int64(x)) == x {
			return int64(x)
		}
	}
	return 0
}
func dec(n int64) string { return strconv.FormatInt(n, 10) }
func parseID(v any) (int64, error) {
	s := str(v)
	id, e := strconv.ParseInt(s, 10, 64)
	if e != nil || id <= 0 || id >= 1<<53 || dec(id) != s {
		return 0, invalid
	}
	return id, nil
}

type Client struct {
	td                    Transport
	dir, files            string
	scope                 core.Scope
	ctx                   context.Context
	cancel                context.CancelFunc
	store                 *history.Store
	media                 mediaState
	cache                 *localCache
	mu                    sync.Mutex
	authMu                sync.Mutex
	prefsMu               sync.Mutex
	queueMu               sync.Mutex
	worker                sync.WaitGroup
	authState, connection string
	authRevision          uint64
	lastAuth              obj
	locallyRead           map[int64]int64
	loading, fullyLoaded  bool
	inFlight              int
	early                 map[[2]int64]obj
	pending               map[[2]int64]chan obj
	once                  sync.Once
}

func newClient(dir, slot string, key []byte) (*Client, error) {
	if !filepath.IsAbs(dir) || slot == "" || len(key) != 32 {
		return nil, invalid
	}
	for _, path := range []string{dir, filepath.Join(dir, "database"), filepath.Join(dir, "files")} {
		if err := os.MkdirAll(path, 0700); err != nil {
			return nil, errors.New("STORAGE_ERROR")
		}
		info, err := os.Lstat(path)
		if err != nil || !info.IsDir() {
			return nil, errors.New("STORAGE_ERROR")
		}
	}
	h, err := history.Open(dir, slot, source, key)
	if err != nil {
		return nil, errors.New("STORAGE_ERROR")
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Client{scope: core.Scope{Source: source, Slot: slot}, dir: dir, files: filepath.Join(dir, "files"), ctx: ctx, cancel: cancel,
		store: h, locallyRead: map[int64]int64{}, early: map[[2]int64]obj{}, pending: map[[2]int64]chan obj{}}, nil
}
func New(dir, slot string, key []byte, cfg Config) (*Client, error) {
	if !cfg.Valid() {
		return nil, errors.New("INVALID_CONFIG")
	}
	c, err := newClient(dir, slot, key)
	if err != nil {
		return nil, err
	}
	if err = c.prepareCache(key); err != nil {
		c.Close()
		return nil, err
	}
	c.td, err = OpenTDJSON(cfg.Library, c.update)
	if err != nil {
		c.Close()
		return nil, err
	}
	if err = c.initialize(cfg, key); err != nil {
		c.Close()
		return nil, err
	}
	c.worker.Go(func() { c.store.RunOutbox(c.ctx, c.dispatch) })
	return c, nil
}
func (c *Client) initialize(cfg Config, key []byte) error {
	state, err := c.td.Do(c.ctx, "getAuthorizationState", nil)
	if err != nil {
		return err
	}
	if typ(state) != "authorizationStateWaitTdlibParameters" {
		return errors.New("TELEGRAM_INIT")
	}
	_, err = c.td.Do(c.ctx, "setTdlibParameters", obj{
		"database_directory": filepath.Join(c.dir, "database"), "files_directory": c.files, "database_encryption_key": base64.StdEncoding.EncodeToString(key),
		"use_file_database": true, "use_chat_info_database": true, "use_message_database": true, "use_secret_chats": false,
		"api_id": cfg.APIID, "api_hash": cfg.APIHash, "system_language_code": "ru", "device_model": "PingVela", "system_version": runtime.GOOS, "application_version": "1.0.0-dev"})
	if err != nil {
		return err
	}
	_, err = c.getState()
	return err
}
func (c *Client) Close() error {
	var err error
	c.once.Do(func() {
		c.cancel()
		if c.td != nil {
			err = c.td.Close()
		}
		c.worker.Wait()
		if c.cache != nil {
			err = errors.Join(err, c.cleanWorkspace())
		}
		err = errors.Join(err, c.store.Close())
	})
	return err
}
func (c *Client) chat(key any) (int64, error) {
	s, err := c.scope.ChatID(str(key))
	if err != nil {
		return 0, invalid
	}
	id, e := strconv.ParseInt(s, 10, 64)
	if e != nil || id == 0 || id <= -(1<<53) || id >= 1<<53 || dec(id) != s {
		return 0, invalid
	}
	return id, nil
}
func (c *Client) authorized() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ctx.Err() == nil && c.authState == "authorizationStateReady"
}
func (c *Client) online() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.authState == "authorizationStateReady" && (c.connection == "connectionStateReady" || c.connection == "connectionStateUpdating")
}
func (c *Client) Watch(ctx context.Context, in obj) (any, error) { return c.store.Watch(ctx, in) }

// Called only in receive order. No blocking round trips from the receive loop.
func (c *Client) update(event obj) {
	t := typ(event)
	id := integer(event["chat_id"])
	kind := core.Chat
	switch t {
	case "updateFileGenerationStart", "updateFileGenerationStop":
		c.mediaUpdate(event)
		return
	case "updateAuthorizationState", "updateConnectionState":
		c.mu.Lock()
		if t == "updateAuthorizationState" {
			c.authRevision++
			c.lastAuth = object(event["authorization_state"])
			c.authState = typ(c.lastAuth)
		} else {
			c.connection = typ(event["state"])
		}
		c.mu.Unlock()
		c.store.ConnectionChanged()
		if c.online() {
			c.store.WakeOutbox()
		}
		return
	case "updateNewChat":
		id = integer(object(event["chat"])["id"])
	case "updateMessageSendSucceeded", "updateMessageSendFailed", "updateNewMessage":
		id = integer(object(event["message"])["chat_id"])
		kind = core.Messages
		if t != "updateNewMessage" {
			c.confirm(id, event)
		}
	case "updateDeleteMessages", "updateMessageContent", "updateChatHasProtectedContent":
		if c.cache != nil && id != 0 {
			c.invalidate(id, event)
		}
		kind = core.Messages
	case "updateMessageEdited", "updateMessageInteractionInfo":
		kind = core.Messages
	case "updateChatReadInbox", "updateChatReadOutbox":
		kind = core.Read
	case "updateChatLastMessage":
		c.mu.Lock()
		if integer(object(event["last_message"])["id"]) != c.locallyRead[id] {
			delete(c.locallyRead, id)
		}
		c.mu.Unlock()
	case "updateChatTitle", "updateChatPhoto", "updateChatPosition", "updateChatDraftMessage":
	case "updateUser":
		c.store.NamesChanged()
		return
	default:
		return
	}
	if id != 0 {
		c.store.Signal(kind, dec(id))
	}
}

func (c *Client) Call(op string, in obj) (any, error) {
	if c.ctx.Err() != nil {
		return nil, core.ErrClosed
	}
	switch op {
	case "auth":
		return c.auth(in)
	case "status":
		label := "Требуется вход"
		online := c.online()
		if online {
			label = "Подключено"
		} else if c.authorized() {
			label = "Нет связи"
		}
		return []obj{{"source": source, "label": label, "connected": online, "time": nil}}, nil
	case "changes":
		return c.Watch(c.ctx, in)
	case "chats":
		if !c.authorized() {
			return []obj{}, nil
		}
	case "accountPhone":
		if !c.authorized() {
			return obj{}, nil
		}
		me, err := c.td.Do(c.ctx, "getMe", nil)
		if err != nil {
			return nil, err
		}
		if n := str(me["phone_number"]); n != "" {
			return obj{"phone": "+" + strings.TrimPrefix(n, "+")}, nil
		}
		return obj{}, nil
	}
	if !c.authorized() {
		return nil, unauthorized
	}
	ctx, cancel := context.WithTimeout(c.ctx, 90*time.Second)
	defer cancel()
	if c.cache != nil {
		if err := c.verifyOwner(ctx); err != nil {
			return nil, err
		}
	}
	switch op {
	case "outbox", "enqueue", "cancelQueued", "resolveQueued":
		return c.queue(ctx, op, in)
	case "chats":
		return c.chats(ctx, in)
	case "search":
		return c.search(ctx, in)
	case "lookupContact", "addContact", "startChat":
		return c.contact(ctx, op, in)
	}
	chat, err := c.chat(in["key"])
	if err != nil {
		return nil, err
	}
	switch op {
	case "capabilities":
		return []string{"edit", "deleteMessage", "pin", "typing", "forward", "sendLocation", "sendContact"}, nil
	case "messages":
		return c.messages(ctx, chat, in)
	case "draft", "saveDraft", "setLocalName":
		return c.preferences(ctx, chat, op, in)
	case "markRead":
		return c.markRead(ctx, chat, in)
	case "upload", "download", "avatar":
		return c.mediaCall(ctx, op, in)
	case "send":
		if _, err = c.getChat(ctx, chat); err != nil {
			return nil, err
		}
		return c.sendText(ctx, chat, in)
	case "command", "react":
		return c.command(ctx, chat, op, in)
	}
	return nil, unsupported
}
