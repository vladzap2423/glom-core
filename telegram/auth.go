package telegram

import (
	"encoding/base64"
	"errors"
	"strings"

	qrcode "github.com/skip2/go-qrcode"

	"github.com/vladzap2423/pingvela-core/internal/phone"
)

func (c *Client) getState() (obj, error) {
	c.mu.Lock()
	revision := c.authRevision
	c.mu.Unlock()
	state, err := c.td.Do(c.ctx, "getAuthorizationState", nil)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if revision != c.authRevision && c.lastAuth != nil {
		// Re-query once after interleaving. An update can precede or follow the answer.
		revision = c.authRevision
		c.mu.Unlock()
		state, err = c.td.Do(c.ctx, "getAuthorizationState", nil)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		if c.authRevision != revision {
			state = c.lastAuth
		}
	}
	changed := c.authState != typ(state)
	c.authState = typ(state)
	c.mu.Unlock()
	if changed && c.online() {
		c.store.WakeOutbox()
	}
	return state, nil
}
func form(state obj) (obj, error) {
	r := obj{"source": source, "wait": false}
	field := func(step, id, label string) { r["step"] = step; r["fields"] = []obj{{"id": id, "label": label}} }
	switch typ(state) {
	case "authorizationStateWaitTdlibParameters":
		r["step"] = "connecting"
		r["wait"] = true
	case "authorizationStateReady":
		r["step"] = "ready"
	case "authorizationStateWaitPhoneNumber":
		field("phone", "phone", "Телефон")
		r["canQr"] = true
	case "authorizationStateWaitCode":
		field("code", "code", "Код из Telegram")
	case "authorizationStateWaitEmailAddress":
		field("email", "email", "Электронная почта")
	case "authorizationStateWaitEmailCode":
		field("emailCode", "code", "Код из письма")
	case "authorizationStateWaitPassword":
		field("password", "password", "Облачный пароль")
	case "authorizationStateWaitOtherDeviceConfirmation":
		r["step"] = "qr"
		r["wait"] = true
		link := str(state["link"])
		if !strings.HasPrefix(link, "tg://login?token=") || len(link) <= len("tg://login?token=") || len(link) > 2048 {
			return nil, invalid
		}
		png, err := qrcode.Encode(link, qrcode.Medium, 320)
		if err != nil {
			return nil, invalid
		}
		r["qr"] = "data:image/png;base64," + base64.StdEncoding.EncodeToString(png)
	case "authorizationStateClosed", "authorizationStateClosing", "authorizationStateLoggingOut":
		return nil, errTDClosed
	default:
		return nil, errors.New("TELEGRAM_AUTH_UNSUPPORTED")
	}
	r["stage"] = r["step"]
	return r, nil
}
func (c *Client) auth(in obj) (any, error) {
	if !c.authMu.TryLock() {
		return nil, errors.New("BUSY")
	}
	defer c.authMu.Unlock()
	op := str(in["op"])
	switch op {
	case "logout", "forget":
		c.queueMu.Lock()
		defer c.queueMu.Unlock()
		if _, err := c.td.Do(c.ctx, "logOut", nil); err != nil {
			return nil, err
		}
		c.mu.Lock()
		c.authState = "authorizationStateLoggingOut"
		c.mu.Unlock()
		if c.cache != nil {
			c.cache.mirror.Lock()
			defer c.cache.mirror.Unlock()
		}
		if err := c.store.Clear(); err != nil {
			return nil, err
		}
		if c.cache != nil {
			if err := c.cache.Purge(); err != nil {
				return nil, errStorage
			}
		}
		return obj{"source": source, "wait": true}, nil
	case "", "begin", "answer", "poll", "state":
	default:
		return nil, invalid
	}
	state, err := c.getState()
	if err != nil {
		return nil, err
	}
	result, err := form(state)
	if err != nil || (op != "begin" && op != "answer") {
		return result, err
	}
	fields := object(in["fields"])
	method := ""
	args := obj{}
	// TDLib persists pending challenges across restarts. An explicit new login
	// can replace a pending challenge, but restoring with an empty phone must
	// resume it without requesting a new code.
	step := result["step"]
	qr := fields["method"] == "qr" || fields["qr"] == "true"
	raw := str(fields["phone"])
	canRestart := op == "begin" && (step == "code" || step == "emailCode" || step == "email" || step == "password")
	switch {
	case step == "phone" || canRestart && (qr || raw != ""):
		if qr {
			method = "requestQrCodeAuthentication"
			args["other_user_ids"] = []int64{}
		} else if raw != "" {
			n, err := phone.Normalize(raw)
			if err != nil {
				result["error"] = "TELEGRAM_PHONE_INVALID"
				return result, nil
			}
			method = "setAuthenticationPhoneNumber"
			args["phone_number"] = n
		}
	case step == "code" || step == "emailCode":
		if code := strings.TrimSpace(str(fields["code"])); code != "" && len(code) <= 128 {
			method = "checkAuthenticationCode"
			args["code"] = code
			if step == "emailCode" {
				method = "checkAuthenticationEmailCode"
				args["code"] = obj{"@type": "emailAddressAuthenticationCode", "code": code}
			}
		}
	case step == "email":
		if email := strings.TrimSpace(str(fields["email"])); email != "" && len(email) <= 254 {
			method = "setAuthenticationEmailAddress"
			args["email_address"] = email
		}
	case step == "password":
		if password := str(fields["password"]); password != "" && len(password) <= 2048 {
			method = "checkAuthenticationPassword"
			args["password"] = password
		}
	}
	if method == "" {
		return result, nil
	}
	c.mu.Lock()
	revision := c.authRevision
	c.mu.Unlock()
	if _, err = c.td.Do(c.ctx, method, args); err != nil {
		// Expiration or confirmation on another device can change the challenge
		// even if this request failed. Never ask for a stale code again.
		c.mu.Lock()
		latest, changed := c.lastAuth, revision != c.authRevision
		c.mu.Unlock()
		if changed && latest != nil {
			next, formErr := form(latest)
			if formErr != nil {
				return nil, formErr
			}
			if next["step"] == "ready" {
				return next, nil
			}
			result = next
		}
		result["error"] = err.Error()
		return result, nil
	}
	state, err = c.getState()
	if err != nil {
		return nil, err
	}
	return form(state)
}
