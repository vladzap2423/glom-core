package walocal

import (
	"context"
	"errors"
	"regexp"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"github.com/vladzap2423/pingvela-core/internal/phone"
)

var validLinkCode = regexp.MustCompile(`^[123456789ABCDEFGHJKLMNPQRSTVWXYZ]{4}-[123456789ABCDEFGHJKLMNPQRSTVWXYZ]{4}$`)

// accountPhone returns the linked device's own confirmed phone number. The
// persisted device JID is available offline; LID-only identities are omitted.
func (c *Client) accountPhone() map[string]any {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	jid := c.own.ToNonAD()
	number, err := phone.Normalize(jid.User)
	if c.loggedOut || jid.IsEmpty() || jid.Server != types.DefaultUserServer || err != nil || number != "+"+jid.User {
		return map[string]any{}
	}
	return map[string]any{"phone": number}
}

type requestLink func(context.Context, string, bool, whatsmeow.PairClientType, string) (string, error)

// beginAuth runs under mu. A phone form alone never starts a pairing request.
// Preserve the established linked device, even during its reconnect window.
func (c *Client) beginAuth(fields map[string]any) error {
	method := str(fields["method"])
	if method != "" && method != "qr" && method != "phone" && method != "cancel" {
		return invalid
	}
	c.stateMu.Lock()
	paired := !c.own.IsEmpty() && !c.loggedOut
	pending := c.phoneMode && c.pairError == ""
	c.stateMu.Unlock()
	if paired || c.wa.IsLoggedIn() {
		if method == "cancel" {
			return nil
		}
		return c.pairing("")
	}
	var number string
	if method == "phone" && str(fields["phone"]) != "" {
		var err error
		number, err = phone.Normalize(str(fields["phone"]))
		if err != nil {
			return err
		}
		if pending && c.pairStop != nil {
			return nil
		}
	}
	form := method == "cancel" || (method == "phone" && number == "")
	if c.pairStop != nil {
		if !form && number == "" && !c.phoneModeActive() && c.wa.IsConnected() {
			return nil
		}
		// A cancelled QR channel can close its socket asynchronously. Never reuse
		// that client for a second method or a late notification.
		c.stopPairing()
		c.wa.Disconnect()
		c.wa.RemoveEventHandler(c.handler)
		c.deviceStop()
		if err := c.newDevice(c.ctx); err != nil {
			return err
		}
		if !c.wa.Store.GetJID().IsEmpty() {
			return c.pairing("")
		}
	}
	if form {
		c.stateMu.Lock()
		c.phoneForm, c.phoneMode = true, false
		c.pairingCode, c.qr, c.pairError = "", "", ""
		c.stateMu.Unlock()
		return nil
	}
	return c.pairing(number)
}

func (c *Client) phoneModeActive() bool {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return c.phoneMode
}

// Keep protocol errors and their raw nodes (which can include private data)
// inside the provider. Only stable categories cross the mobile bridge.
func linkFailure(err error) string {
	var iq *whatsmeow.IQError
	if errors.As(err, &iq) {
		switch iq.Code {
		case 419, 429:
			return "WA_LIMIT"
		case 400, 404, 406:
			return "WA_REQUEST"
		case 401, 403, 405, 423:
			return "WA_REJECTED"
		case 500, 503:
			return "WA_UNAVAILABLE"
		}
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, whatsmeow.ErrIQTimedOut) || errors.Is(err, whatsmeow.ErrIQDisconnected) {
		return "WA_CONNECT"
	}
	return "WA_PAIRING"
}

func phoneNote(code string) string {
	switch code {
	case "WA_LIMIT":
		return "WhatsApp ограничил число запросов. Подождите перед следующей попыткой."
	case "WA_REQUEST":
		return "WhatsApp не принял запрос. Проверьте номер и код страны."
	case "WA_REJECTED":
		return "WhatsApp отклонил привязку. Проверьте связанные устройства в основном приложении."
	case "WA_UNAVAILABLE":
		return "Сервис привязки WhatsApp временно недоступен."
	case "WA_CONNECT":
		return "Соединение с WhatsApp не установлено или прервано."
	case "WA_OUTDATED":
		return "WhatsApp требует обновления клиента PingVela."
	case "PAIRING_EXPIRED":
		return "Код привязки истёк. Запросите новый код."
	case "WA_RESPONSE":
		return "WhatsApp вернул неожиданный ответ. Попробуйте вход по QR-коду."
	default:
		return "WhatsApp не завершил привязку. Попробуйте вход по QR-коду."
	}
}

// Wait for the first QR before requesting a link. The primary phone can ask
// for a replacement code inside the same attempt, without another push.
// The number lives only in this goroutine until the attempt terminates.
func (c *Client) consumePhone(ctx context.Context, items <-chan whatsmeow.QRChannelItem, done chan struct{}, number string, request requestLink) {
	defer close(done)
	c.stateMu.Lock()
	refresh := c.refresh
	c.stateMu.Unlock()
	issued := false
	for {
		var code, failure string
		var issue bool
		select {
		case <-ctx.Done():
			return
		case <-refresh:
			if !issued {
				continue
			}
			issue = true
		case item, ok := <-items:
			switch {
			case !ok || item.Event == whatsmeow.QRChannelTimeout.Event:
				if issued {
					failure = "PAIRING_EXPIRED"
				} else {
					failure = "WA_CONNECT"
				}
			case item.Event == whatsmeow.QRChannelEventCode:
				if issued {
					continue
				}
				issue = true
			case item.Event == whatsmeow.QRChannelSuccess.Event:
			case item.Event == whatsmeow.QRChannelClientOutdated.Event:
				failure = "WA_OUTDATED"
			default:
				failure = linkFailure(item.Error)
			}
		}
		if ctx.Err() != nil {
			return
		}
		if issue {
			c.stateMu.Lock()
			active := c.phoneMode && c.own.IsEmpty() && c.pairError == ""
			c.stateMu.Unlock()
			if !active {
				return
			}
			timeout, cancel := context.WithTimeout(ctx, 20*time.Second)
			var err error
			code, err = request(timeout, number, !issued, whatsmeow.PairClientChrome, "Chrome (Mac OS)")
			cancel()
			issued = true
			if err != nil {
				code, failure = "", linkFailure(err)
			} else if !validLinkCode.MatchString(code) {
				code, failure = "", "WA_RESPONSE"
			}
		}
		c.stateMu.Lock()
		active := ctx.Err() == nil && c.phoneMode && c.own.IsEmpty() && c.pairError == ""
		if active {
			c.pairingCode, c.pairError = code, failure
		}
		c.stateMu.Unlock()
		if !active || code == "" {
			return
		}
	}
}
