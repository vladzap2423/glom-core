// Package walocal runs a WhatsApp linked device without a companion Node process.
package walocal

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"github.com/vladzap2423/glom-core/internal/sqlfile"
	"sync"
	"time"

	_ "github.com/mutecomm/go-sqlcipher/v4"
	qrcode "github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"github.com/vladzap2423/glom-core/history"
	"github.com/vladzap2423/glom-core/internal/mediacache"
)

const source = "WhatsApp"

type Client struct {
	directory       directory
	restoreStarted  bool
	restoreIssue    string
	ctx             context.Context
	cancel          context.CancelFunc
	mu              sync.Mutex
	stateMu         sync.Mutex
	messageMu       sync.Mutex
	pendingReceipts map[receiptKey]string    // guarded by messageMu
	historyRequests map[receiptKey]time.Time // guarded by mu
	closed          bool
	restored        bool
	handler         uint32
	session         *sqlstore.Container
	wa              *whatsmeow.Client
	history         *history.Store
	media           *mediacache.Cache
	deviceStop      context.CancelFunc
	pairStop        context.CancelFunc
	pairDone        chan struct{}
	qr              string
	pairError       string
	pairingCode     string
	refresh         chan struct{}
	phoneMode       bool
	phoneForm       bool
	lastSync        int64
	syncError       bool
	own             types.JID
	loggedOut       bool
}

func openSession(ctx context.Context, dir, slot string, key []byte) (*sqlstore.Container, error) {
	if slot == "" || len(key) != 32 {
		return nil, errors.New("INVALID_CONFIG")
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	name := fmt.Sprintf("whatsapp-%x.db", sha256.Sum256([]byte(slot)))
	address := sqlfile.URL(filepath.Join(root, name))
	query := address.Query()
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("pingvela/whatsapp/session/v1/" + slot))
	query.Set("_pragma_key", "x'"+hex.EncodeToString(mac.Sum(nil))+"'")
	query.Set("_foreign_keys", "on")
	query.Set("_busy_timeout", "5000")
	address.RawQuery = query.Encode()
	db, err := sql.Open("sqlite3", address.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	var cipher string
	if err := db.QueryRowContext(ctx, "PRAGMA cipher_version").Scan(&cipher); err != nil || cipher == "" {
		db.Close()
		return nil, errors.New("SQLCIPHER_UNAVAILABLE")
	}
	if _, err := db.ExecContext(ctx, "PRAGMA temp_store=MEMORY; PRAGMA secure_delete=ON"); err != nil {
		db.Close()
		return nil, err
	}
	container := sqlstore.NewWithDB(db, "sqlite3", nil)
	if err := container.Upgrade(ctx); err != nil {
		container.Close()
		return nil, fmt.Errorf("open WhatsApp session: %w", err)
	}
	return container, nil
}

func NewRestored(dir, slot string, key []byte) (*Client, error) {
	hist, err := history.Open(dir, slot, source, key)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Client{ctx: ctx, cancel: cancel, restored: true, history: hist, media: mediacache.New(dir, slot, source, key)}, nil
}

func New(dir, slot string, key []byte) (*Client, error) {
	if dir == "" {
		return nil, errors.New("INVALID_CONFIG")
	}
	ctx, cancel := context.WithCancel(context.Background())
	startup, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	container, err := openSession(startup, dir, slot, key)
	if err != nil {
		cancel()
		return nil, err
	}
	hist, err := history.Open(dir, slot, source, key)
	if err != nil {
		cancel()
		container.Close()
		return nil, err
	}
	c := &Client{ctx: ctx, cancel: cancel, session: container, history: hist, media: mediacache.New(dir, slot, source, key)}
	if err := c.newDevice(startup); err != nil {
		c.Close()
		return nil, err
	}
	go c.history.RunOutbox(c.ctx, c.dispatchQueued)
	return c, nil
}

func (c *Client) newDevice(ctx context.Context) error {
	device, err := c.session.GetFirstDevice(ctx)
	if err != nil {
		return err
	}
	c.bindDevice(device)
	return nil
}

func (c *Client) bindDevice(device *store.Device) {
	wa := whatsmeow.NewClient(device, nil)
	configureRegistration(wa)
	wa.BackgroundEventCtx, c.deviceStop = context.WithCancel(c.ctx)
	// Only linked devices can recover without a new pairing challenge.
	wa.InitialAutoReconnect = !device.GetJID().IsEmpty()
	c.restoreStarted = false
	// Delay protocol acknowledgement until messages reach encrypted storage.
	wa.ManualHistorySyncDownload = true
	wa.DisableManualHistorySyncReceipt = true
	wa.SynchronousAck = true
	wa.EnableDecryptedEventBuffer = true
	wa.SetMediaHTTPClient(&http.Client{Transport: cappedMediaTransport{}})
	dialer := &http.Client{Timeout: 20 * time.Second}
	wa.SetPreLoginHTTPClient(dialer)
	wa.SetWebsocketHTTPClient(dialer)
	c.stateMu.Lock()
	c.restoreIssue = ""
	c.directory = deviceDirectory(device)
	c.own = device.GetJID()
	c.loggedOut = false
	c.stateMu.Unlock()
	c.wa = wa
	c.handler = wa.AddEventHandlerWithSuccessStatus(func(event any) bool { return c.onEvent(wa, event) })
}

func (c *Client) stopPairing() {
	if c.pairStop != nil {
		c.pairStop()
		<-c.pairDone
		c.pairStop = nil
		c.pairDone = nil
	}
}

func (c *Client) pairing(number string) error {
	if c.wa.IsConnected() {
		return nil
	}
	c.stopPairing()
	c.stateMu.Lock()
	c.qr, c.pairError, c.pairingCode = "", "", ""
	c.phoneMode, c.phoneForm = number != "", false
	c.refresh = nil
	if c.phoneMode {
		c.refresh = make(chan struct{}, 1)
	}
	loggedOut, own := c.loggedOut, c.own
	c.stateMu.Unlock()
	if loggedOut {
		c.deviceStop()
		c.wa.Disconnect()
		c.wa.RemoveEventHandler(c.handler)
		c.bindDevice(c.session.NewDevice())
	}
	if loggedOut || own.IsEmpty() {
		if err := c.media.Purge(); err != nil {
			return err
		}
		// A new pairing may use a different WhatsApp account in this slot.
		if err := c.history.Clear(); err != nil {
			return err
		}
		pairCtx, cancel := context.WithCancel(c.ctx)
		channel, err := c.wa.GetQRChannel(pairCtx)
		if err != nil {
			cancel()
			return err
		}
		c.pairStop = cancel
		c.pairDone = make(chan struct{})
		if number == "" {
			go c.consumeQR(pairCtx, channel, c.pairDone)
		} else {
			go c.consumePhone(pairCtx, channel, c.pairDone, number, c.wa.PairPhone)
		}
	}
	if err := c.wa.Connect(); err != nil {
		c.stopPairing()
		if number != "" {
			c.stateMu.Lock()
			c.pairError = "WA_CONNECT"
			c.stateMu.Unlock()
			return nil
		}
		return err
	}
	return nil
}

func (c *Client) consumeQR(ctx context.Context, items <-chan whatsmeow.QRChannelItem, done chan struct{}) {
	defer close(done)
	for {
		select {
		case <-ctx.Done():
			return
		case item, ok := <-items:
			if !ok {
				return
			}
			code, failure := "", ""
			switch item.Event {
			case whatsmeow.QRChannelEventCode:
				image, err := qrcode.Encode(item.Code, qrcode.Medium, 256)
				if err != nil {
					failure = "QR_ENCODING_FAILED"
				} else {
					code = "data:image/png;base64," + base64.StdEncoding.EncodeToString(image)
				}
			case whatsmeow.QRChannelSuccess.Event:
			default:
				failure = "PAIRING_" + item.Event
			}
			c.stateMu.Lock()
			c.qr, c.pairError = code, failure
			c.stateMu.Unlock()
		}
	}
}

func (c *Client) auth(ctx context.Context, op string, fields map[string]any) (any, error) {
	switch op {
	case "begin", "", "answer":
		if op == "begin" && str(fields["method"]) == "restore" {
			return c.restoreLinked(), nil
		}
		if err := c.beginAuth(fields); err != nil {
			return nil, err
		}
	case "poll":
	case "forget":
		if err := c.media.Purge(); err != nil {
			return nil, err
		}
		c.stopPairing()
		c.stateMu.Lock()
		own := c.own
		c.stateMu.Unlock()
		if !own.IsEmpty() {
			if err := c.wa.Logout(ctx); err != nil {
				return nil, err
			}
		}
		c.deviceStop()
		c.wa.Disconnect()
		c.wa.RemoveEventHandler(c.handler)
		c.bindDevice(c.session.NewDevice())
		if err := c.history.Clear(); err != nil {
			return nil, err
		}
		c.stateMu.Lock()
		c.qr, c.pairError, c.lastSync, c.syncError = "", "", 0, false
		c.pairingCode, c.phoneMode, c.phoneForm = "", false, false
		c.stateMu.Unlock()
	default:
		return nil, errors.New("INVALID_INPUT")
	}
	return c.authState(), nil
}

// restoreLinked runs under mu and never requests a QR, clears history or
// starts a pairing. Let local readers proceed while the first dial is pending.
func (c *Client) restoreLinked() map[string]any {
	c.stateMu.Lock()
	linked := !c.own.IsEmpty() && !c.loggedOut
	c.stateMu.Unlock()
	if !linked {
		return map[string]any{"source": source, "step": "phone", "canQr": true}
	}
	if c.wa.IsLoggedIn() {
		return c.authState()
	}
	if !c.restoreStarted {
		c.restoreStarted = true
		wa := c.wa
		go func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.closed || c.ctx.Err() != nil || c.wa != wa {
				return
			}
			if err := wa.Connect(); err != nil && !errors.Is(err, whatsmeow.ErrAlreadyConnected) {
				c.restoreStarted = false
				c.stateMu.Lock()
				c.restoreIssue = "WA_CONNECT"
				c.stateMu.Unlock()
				c.history.NamesChanged()
			}
		}()
	}
	return map[string]any{"source": source, "step": "offline", "wait": true}
}

func (c *Client) authState() map[string]any {
	reply := map[string]any{"source": source, "canQr": true, "wait": false, "step": "disconnected"}
	if c.wa.IsLoggedIn() {
		reply["step"] = "ready"
		return reply
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.pairError != "" {
		reply["error"] = c.pairError
		if c.phoneMode {
			reply["step"], reply["note"] = "phone", phoneNote(c.pairError)
			return reply
		}
	}
	if c.phoneForm {
		reply["step"] = "phone"
	} else if c.phoneMode && c.pairError == "" {
		reply["step"], reply["wait"] = "connecting", true
		if c.pairingCode != "" {
			reply["step"], reply["pairingCode"] = "wa-link", c.pairingCode
		}
	} else if c.qr != "" {
		reply["qr"], reply["step"], reply["wait"] = c.qr, "qr", true
	} else if c.wa.IsConnected() {
		reply["step"], reply["wait"] = "connecting", true
	}
	return reply
}

func (c *Client) Close() error {
	c.cancel()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	c.stopPairing()
	if c.wa != nil {
		c.deviceStop()
		c.wa.Disconnect()
		c.wa.RemoveEventHandler(c.handler)
	}
	if c.session == nil {
		return c.history.Close()
	}
	return errors.Join(c.history.Close(), c.session.Close())
}
