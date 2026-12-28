package maxlocal

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	qrcode "github.com/skip2/go-qrcode"
	"github.com/vladzap2423/glom-core/history"
	"github.com/vladzap2423/glom-core/internal/mediacache"
)

const source = "MAX"

type session struct {
	Device  string
	Token   string
	Account string
	Phone   string
}

type loginFlow struct {
	start, phone          bool
	track, passwordTrack  string
	smsToken, verifyPhone string
	codePhone             string
	resendAt              time.Time
	resendDelay           time.Duration
	codeLength            int
	expires, poll         time.Time
	interval              time.Duration
}

type Client struct {
	mu             sync.Mutex
	ctx            context.Context
	cancel         context.CancelFunc
	done           chan struct{}
	history        *history.Store
	media          *mediacache.Cache
	vault          string
	aead           cipher.AEAD
	mediaHTTP      *http.Client
	confirmations  map[attachmentID]chan struct{}
	address        string
	session        session
	flow           loginFlow
	state          fields
	w              *wire
	ready          bool
	closed         bool
	restored       bool
	retry, ping    time.Time
	failures       int
	onlineSince    time.Time
	pingMissed     bool
	pingConfirmed  bool
	lastDisconnect string
	lastCID        int64
	updated        time.Time
	contacts       map[string]fields
	cachedNames    sync.Map // immutable strings readable during network calls
	missingNames   map[string]nameLookup
	namesAfter     time.Time
	chats          map[string]fields
	marker         int64
	markerRetry    time.Time
	activeChat     string
	preload        preloadQueue
	wakeEvents     chan struct{}
	wakeHistory    chan struct{}
	openChat       chan string
	pages          map[string]historyPage
	syncAt         time.Time
}

func New(dir, slot string, key []byte) (*Client, error) {
	return newClient(dir, slot, key, endpoint)
}

func NewRestored(dir, slot string, key []byte) (*Client, error) {
	return openClient(dir, slot, key, endpoint, true)
}

func newClient(dir, slot string, key []byte, address string) (*Client, error) {
	return openClient(dir, slot, key, address, false)
}

func openClient(dir, slot string, key []byte, address string, restored bool) (*Client, error) {
	if len(key) != 32 || slot == "" {
		return nil, errors.New("Invalid MAX account key")
	}
	h := hmac.New(sha256.New, key)
	h.Write([]byte("pingvela MAX session v1\x00" + slot))
	block, err := aes.NewCipher(h.Sum(nil))
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	pathKey := sha256.Sum256([]byte(slot))
	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{
		wakeEvents: make(chan struct{}, 1), wakeHistory: make(chan struct{}, 1), openChat: make(chan string, 1), ctx: ctx, cancel: cancel, restored: restored, done: make(chan struct{}), aead: aead,
		vault: filepath.Join(dir, fmt.Sprintf("max-%x.session", pathKey)),
		media: mediacache.New(dir, slot, source, key), address: address, state: fields{"source": source}, contacts: map[string]fields{}, chats: map[string]fields{},
	}
	if !restored {
		if err = c.load(); err != nil {
			cancel()
			return nil, err
		}
	}
	c.history, err = history.Open(dir, slot, source, key)
	if err != nil {
		cancel()
		return nil, err
	}
	if restored {
		close(c.done)
	} else {
		go c.loop()
		go c.history.RunOutbox(c.ctx, c.dispatchQueued)
	}
	return c, nil
}

func (c *Client) load() error {
	raw, err := os.ReadFile(c.vault)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	size := c.aead.NonceSize()
	if len(raw) < size+c.aead.Overhead() || len(raw) > 1<<20 {
		return errors.New("Invalid MAX session")
	}
	plain, err := c.aead.Open(nil, raw[:size], raw[size:], nil)
	if err != nil {
		return errors.New("MAX session authentication failed")
	}
	clearLater := func() { clear(plain) }
	defer clearLater()
	if err := json.Unmarshal(plain, &c.session); err != nil ||
		c.session.Device == "" || c.session.Token == "" || c.session.Account == "" {
		return errors.New("Invalid MAX session")
	}
	c.state = fields{"source": source, "wait": true, "note": "Подключение MAX…"}
	return nil
}

func (c *Client) save(next session) error {
	plain, err := json.Marshal(next)
	if err != nil {
		return err
	}
	defer func() { clear(plain) }()
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	sealed := c.aead.Seal(nonce, nonce, plain, nil)
	file, err := os.CreateTemp(filepath.Dir(c.vault), ".max-session-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err = file.Write(sealed); err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(file.Name(), c.vault)
}

func (c *Client) Close() error {
	c.cancel()
	<-c.done
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	return c.history.Close()
}

func object(v any) fields { value, _ := v.(map[string]any); return value }
func list(v any) []any    { value, _ := v.([]any); return value }
func text(v any) string   { value, _ := v.(string); return value }
func flag(v any) bool     { value, _ := v.(bool); return value }

func number(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint64:
		return int64(n), n <= math.MaxInt64
	case float64:
		return int64(n), n >= -1<<53 && n <= 1<<53 && math.Trunc(n) == n
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	case string:
		i, err := strconv.ParseInt(n, 10, 64)
		return i, err == nil
	default:
		return 0, false
	}
}

func identifier(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	if n, ok := number(v); ok {
		return strconv.FormatInt(n, 10)
	}
	return ""
}

func (c *Client) closeWire() {
	if c.w != nil {
		c.w.conn.Close()
		c.w = nil
	}
	c.ready = false
	c.marker = 0
	c.markerRetry = time.Time{}
	c.pages = nil
	c.preload = preloadQueue{}
}

func (c *Client) loop() {
	defer close(c.done)
	timer := time.NewTicker(300 * time.Millisecond)
	defer timer.Stop()
	for {
		select {
		case <-c.wakeEvents:
			c.mu.Lock()
			if c.ready && c.w != nil {
				c.drainEvents()
			}
			c.mu.Unlock()
		case key := <-c.openChat:
			c.mu.Lock()
			if id, err := c.chat(fields{"key": key}); err == nil {
				c.scheduleLatest(identifier(id))
			}
			c.mu.Unlock()
		case <-c.wakeHistory:
			c.mu.Lock()
			if c.ready && c.w != nil {
				c.refreshActive()
			}
			c.mu.Unlock()
		case <-timer.C:
			if c.mu.TryLock() {
				c.tick()
				c.mu.Unlock()
			}
		case <-c.ctx.Done():
			c.mu.Lock()
			c.closeWire()
			c.mu.Unlock()
			return
		}
	}
}

// App suspension can close an idle socket while the user reads a code.
// Keep the challenge only in memory. Reconnect on submission without
// requesting another code or replaying a previously submitted answer.
func (c *Client) connectionLost() {
	if c.flow.passwordTrack != "" || (c.flow.phone && (c.flow.verifyPhone != "" || c.flow.smsToken != "")) {
		c.closeWire()
		return
	}
	c.failed()
}

func (c *Client) failed() {
	c.lastDisconnect = "CONNECT"
	if c.w != nil {
		c.lastDisconnect = "CLOSED"
		select {
		case <-c.w.done:
			c.lastDisconnect = string(c.w.failure)
			if c.w.lastOp != 0 {
				c.lastDisconnect = "OP" + strconv.Itoa(int(c.w.lastOp)) + "_" + c.lastDisconnect
			}
		default:
		}
		if c.w.lastRequestFailure != "" {
			c.lastDisconnect = c.w.lastRequestFailure
		}
		select {
		case <-c.w.done:
			if c.w.closeKind != "" && strings.HasSuffix(c.lastDisconnect, "CLOSED") {
				c.lastDisconnect += "_" + c.w.closeKind
			}
		default:
		}
	}
	if c.ready && time.Since(c.onlineSince) >= time.Minute {
		c.failures = 0
	}
	c.closeWire()
	c.flow = loginFlow{}
	if c.session.Token == "" {
		c.state = fields{"source": source, "error": "Не удалось подключиться к MAX"}
		return
	}
	c.failures++
	c.retry = time.Now().Add(time.Duration(1<<min(c.failures, 6)) * time.Second)
	c.state = fields{"source": source, "wait": true, "note": "Восстановление связи с MAX…"}
	if c.history != nil {
		c.history.ConnectionChanged()
	}
}

func (c *Client) tick() {
	now := time.Now()
	if c.w != nil {
		select {
		case <-c.w.done:
			c.connectionLost()
			return
		default:
		}
	}
	if c.w == nil {
		if c.session.Token != "" && !now.Before(c.retry) {
			if err := c.handshake(); err != nil {
				c.failed()
				return
			}
			if err := c.login(c.session.Token); err != nil {
				if errors.Is(err, accountChanged) {
					return
				}
				var reject apiError
				if errors.As(err, &reject) &&
					(strings.Contains(reject.code, "FAIL_LOGIN_TOKEN") || strings.Contains(reject.code, "FAIL_LOGOUT_ALL")) {
					c.closeWire()
					c.retry = now.Add(15 * time.Minute)
					c.state = fields{"source": source, "error": "Сессия истекла. Удалите её перед повторным входом."}
					return
				}
				c.failed()
			}
			return
		}
		if c.flow.start {
			c.flow.start = false
			if err := c.begin(); err != nil {
				c.failed()
			}
		}
		return
	}
	if !now.Before(c.ping) {
		_, err := c.w.invoke(c.ctx, 1, fields{"interactive": false})
		if !c.acceptHeartbeat(time.Now(), err) {
			return
		}
	}
	c.drainEvents()
	if c.flow.track != "" && !now.Before(c.flow.poll) {
		if err := c.pollQR(); err != nil {
			c.failed()
		}
	}
	if c.ready && c.w != nil && c.w.missed.Swap(false) && c.marker == 0 {
		c.marker = now.UnixMilli()
	}
	if c.ready && c.w != nil && !c.pingMissed && !now.Before(c.syncAt) {
		if page := c.pages[c.activeChat]; page.autoRetry && !page.loaded && !now.Before(page.retry) {
			c.refreshActive()
			return
		}
		c.syncOne()
	}
}

// A single missing heartbeat does not prove that the event stream is down.
// Release the client lock between attempts and retire the first sequence.
func (c *Client) acceptHeartbeat(now time.Time, err error) bool {
	if err == wireTimeout && !c.pingMissed {
		c.pingMissed = true
		c.ping = now.Add(2 * time.Second)
		return false
	}
	if err != nil {
		c.connectionLost()
		return false
	}
	c.pingMissed = false
	c.pingConfirmed = true
	c.ping = now.Add(25 * time.Second)
	return true
}

func (c *Client) drainEvents() {
	for i := 0; c.w != nil && i < cap(c.w.events); i++ {
		select {
		case f := <-c.w.events:
			if c.ready {
				c.event(f)
			}
		default:
			return
		}
	}
}

var accountChanged = errors.New("MAX session account changed")

func (c *Client) reset() error {
	if err := c.media.Purge(); err != nil {
		return err
	}
	c.closeWire()
	c.flow = loginFlow{}
	c.session = session{}
	c.activeChat = ""
	c.failures = 0
	c.lastDisconnect = ""
	c.contacts = map[string]fields{}
	c.cachedNames.Clear()
	c.missingNames = nil
	c.chats = map[string]fields{}
	c.updated = time.Time{}
	c.state = fields{"source": source}
	// Clear history before removing the authenticated account marker so an
	// interrupted reset cannot leave another account's data in a fresh slot.
	if err := c.history.Clear(); err != nil {
		return err
	}
	if err := os.Remove(c.vault); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (c *Client) handshake() error {
	if c.session.Device == "" {
		var device [16]byte
		if _, err := rand.Read(device[:]); err != nil {
			return err
		}
		device[6], device[8] = (device[6]&15)|64, (device[8]&63)|128
		c.session.Device = fmt.Sprintf("%x-%x-%x-%x-%x", device[:4], device[4:6], device[6:8], device[8:10], device[10:])
	}
	w, err := connectWithWake(c.ctx, c.address, c.wakeEvents)
	if err != nil {
		return err
	}
	c.w = w
	c.pingMissed, c.pingConfirmed = false, false
	c.ping = time.Now().Add(25 * time.Second)
	_, err = w.invoke(c.ctx, 6, fields{"deviceId": c.session.Device, "userAgent": fields{
		"deviceType": "WEB", "locale": "ru", "deviceLocale": "ru", "osVersion": "Linux",
		"deviceName": "Chrome", "headerUserAgent": headerUA, "appVersion": "26.8.4",
		"screen": "1080x1920 1.0x", "timezone": "Europe/Moscow",
	}})
	return err
}

func (c *Client) clearUnpairedHistory() error {
	if err := c.media.Purge(); err != nil {
		return err
	}
	if c.history != nil {
		if err := c.history.Clear(); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) begin() error {
	if err := c.clearUnpairedHistory(); err != nil {
		return err
	}
	if err := c.handshake(); err != nil {
		return err
	}
	result, err := c.w.invoke(c.ctx, 288, fields{})
	if err != nil {
		return err
	}
	track, link := text(result["trackId"]), text(result["qrLink"])
	expires, _ := number(result["expiresAt"])
	interval, _ := number(result["pollingInterval"])
	if track == "" || len(link) < 8 || len(link) > 2048 || expires <= time.Now().UnixMilli() {
		return errors.New("Invalid MAX QR response")
	}
	data, err := qrcode.Encode(link, qrcode.Medium, 320)
	if err != nil {
		return err
	}
	now := time.Now()
	c.flow = loginFlow{track: track, poll: now, expires: time.UnixMilli(expires),
		interval: time.Duration(max(750, min(interval, 10000))) * time.Millisecond}
	c.state = fields{"source": source, "wait": true, "qr": "data:image/png;base64," + base64.StdEncoding.EncodeToString(data),
		"note": "Отсканируйте QR-код в приложении MAX"}
	return nil
}

func (c *Client) pollQR() error {
	if !time.Now().Before(c.flow.expires) {
		c.closeWire()
		c.flow = loginFlow{}
		c.state = fields{"source": source, "error": "QR-код MAX истёк"}
		return nil
	}
	payload := fields{"trackId": c.flow.track}
	c.flow.poll = time.Now().Add(c.flow.interval)
	result, err := c.w.invoke(c.ctx, 289, payload)
	if err != nil || !flag(object(result["status"])["loginAvailable"]) {
		return err
	}
	result, err = c.w.invoke(c.ctx, 291, payload)
	if err != nil {
		return err
	}
	challenge := text(object(result["passwordChallenge"])["trackId"])
	if token := tokenFrom(result); token != "" {
		if err := c.login(token); err != nil {
			c.state = c.passwordFailure(sessionFailureCode(err))
		}
		return nil
	}
	if challenge == "" {
		return errors.New("Unconfirmed MAX login")
	}
	c.requirePassword(challenge)
	return nil
}

func (c *Client) requirePassword(challenge string) {
	c.flow = loginFlow{phone: c.flow.phone, passwordTrack: challenge}
	c.state = fields{
		"source": source, "step": "max-password",
		"fields": []fields{{"id": "password", "label": "Пароль MAX"}},
	}
}

func tokenFrom(result fields) string {
	return text(object(object(result["tokenAttrs"])["LOGIN"])["token"])
}

func (c *Client) login(token string) error {
	request := fields{
		"token": token, "chatsCount": 40, "interactive": true,
		"chatsSync": -1, "contactsSync": -1, "presenceSync": -1, "draftsSync": -1,
	}
	result, err := c.loginRequest(19, request)
	var failure wireFailure
	if errors.As(err, &failure) && c.ctx.Err() == nil {
		// Retry only the session bootstrap, on a fresh socket bound to the
		// same device. Remaining chats are fetched by syncOne via opcode 53.
		c.closeWire()
		if err = c.handshake(); err != nil {
			return &loginError{"RECONNECT", err}
		}
		request["chatsCount"] = 1
		result, err = c.loginRequest(19, request)
	}
	if err != nil {
		return err
	}
	account, err := c.resolveLogin(result)
	if err != nil {
		return err
	}
	if c.session.Account != "" && c.session.Account != account {
		if err := c.reset(); err != nil {
			c.state = fields{"source": source, "error": "Не удалось очистить данные предыдущего аккаунта MAX"}
			return accountChanged
		}
		c.state = fields{"source": source, "error": "Аккаунт MAX изменился. Войдите заново."}
		return accountChanged
	}
	if rotated := text(result["token"]); rotated != "" {
		token = rotated
	}
	next := session{Device: c.session.Device, Token: token, Account: account, Phone: sessionProfilePhone(result, account, c.session)}
	if next != c.session {
		if err := c.save(next); err != nil {
			return sessionSaveFailed
		}
		c.session = next
	}
	// Every connection needs its own catch-up, including chats seen before disconnect.
	c.chats = map[string]fields{}
	c.flow = loginFlow{}
	c.missingNames = nil
	c.namesAfter = time.Time{}
	c.ingestContacts(result)
	c.preload = preloadQueue{}
	for _, chat := range list(result["chats"]) {
		c.preload.offer(object(chat))
		c.putChat(object(chat))
	}
	for chatID, messages := range object(result["messages"]) {
		for _, message := range list(messages) {
			_, _ = c.putMessage(chatID, object(message))
		}
	}
	c.onlineSince = time.Now()
	c.ready, c.updated = true, c.onlineSince
	// Give each new connection time to receive changes before preloading.
	// On reconnect, service the open chat first and wait for a stable link.
	c.preload.next = c.onlineSince.Add(3 * time.Second)
	if c.failures > 0 {
		c.preload.next = c.onlineSince.Add(time.Minute)
	}
	if c.failures >= 2 {
		c.preload = preloadQueue{attempted: preloadLimit}
	}
	c.state = fields{"source": source, "step": "ready", "note": "MAX подключён"}
	c.marker, c.syncAt = time.Now().UnixMilli(), time.Now()
	c.pages = make(map[string]historyPage)
	c.history.ConnectionChanged()
	c.history.WakeOutbox()
	if c.activeChat != "" {
		if c.failures >= 2 && strings.HasPrefix(c.lastDisconnect, "OP49_") {
			// Do not immediately repeat the same failed history query at every login.
			c.pages[c.activeChat] = historyPage{retry: time.Now().Add(time.Minute), autoRetry: true}
		}
		c.scheduleLatest(c.activeChat)
	}
	return nil
}

func (c *Client) auth(input fields) (any, error) {
	switch text(input["op"]) {
	case "begin":
		parameters := object(input["fields"])
		switch text(parameters["method"]) {
		case "cancel":
			c.cancelUnpaired()
			return c.state, nil
		case "phone":
			return c.beginPhone(text(parameters["phone"])), nil
		case "", "qr":
			if c.flow.phone {
				c.cancelUnpaired()
			}
		default:
			return nil, errors.New("Unknown MAX authentication method")
		}
		if !c.ready && c.w == nil && !c.flow.start {
			c.flow.start = c.session.Token == ""
			c.retry = time.Time{}
			c.state = fields{"source": source, "wait": true, "note": "Подключение MAX…"}
		}
	case "answer":
		parameters := object(input["fields"])
		_, resend := parameters["resend"]
		if resend {
			if len(parameters) != 1 || text(parameters["resend"]) != "true" ||
				c.flow.smsToken == "" || c.flow.codePhone == "" || text(c.state["step"]) != "max-code" {
				return nil, errors.New("Invalid MAX resend request")
			}
			if remaining, known := number(c.state["requestCountLeft"]); known && remaining == 0 {
				return c.codeFailure("MAX_LIMIT"), nil
			}
			if time.Now().Before(c.flow.resendAt) {
				return c.codeFailure("MAX_WAIT"), nil
			}
		}
		if c.flow.phone || c.flow.passwordTrack != "" {
			if c.w != nil {
				select {
				case <-c.w.done:
					c.connectionLost()
				default:
				}
			}
			if c.w == nil {
				if err := c.handshake(); err != nil {
					c.closeWire()
					if c.flow.verifyPhone != "" {
						c.cancelUnpaired()
						return phoneFailure("MAX_CONNECT"), nil
					}
					if c.flow.smsToken != "" {
						return c.codeFailure("MAX_CONNECT"), nil
					}
					return fields{"source": source, "step": c.state["step"], "error": "MAX_CONNECT", "note": "Соединение с MAX прервано. Проверьте сеть и повторите подтверждение."}, nil
				}
			}
		}
		if c.flow.verifyPhone != "" {
			return c.finishVerification(text(parameters["captchaToken"])), nil
		}
		if resend {
			return c.requestCode(c.flow.codePhone, "", true), nil
		}
		if c.flow.smsToken != "" {
			if err := c.answerCode(text(parameters["code"])); err != nil {
				return nil, err
			}
			return c.state, nil
		}
		password := text(parameters["password"])
		if password == "" || len(password) > 1024 {
			return nil, errors.New("Invalid MAX password length")
		}
		return c.answerPassword(password), nil
	case "forget":
		if err := c.reset(); err != nil {
			return nil, err
		}
		return fields{"source": source, "note": "Сессия удалена локально"}, nil
	case "poll":
		if c.flow.smsToken != "" {
			return c.codeState(), nil
		}
	default:
		return nil, errors.New("Unknown MAX authentication operation")
	}
	return c.state, nil
}
