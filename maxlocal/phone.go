package maxlocal

import (
	"errors"
	"maps"
	"net/url"
	"strings"
	"time"
	"unicode"

	"github.com/vladzap2423/glom-core/internal/phone"
)

func (c *Client) cancelUnpaired() {
	if c.session.Token != "" || c.ready {
		return
	}
	c.closeWire()
	c.flow = loginFlow{}
	c.state = fields{
		"source": source, "step": "phone",
		"fields": []fields{{"id": "phone", "label": "Номер телефона"}},
	}
}

// Only fixed codes and local messages cross the native bridge. Provider
// messages can contain phone numbers or other private challenge data.
func phoneFailure(code string) fields {
	note := map[string]string{
		"MAX_WAIT":           "Дождитесь окончания таймера перед повторным запросом.",
		"MAX_NUMBER":         "Проверьте номер и код страны.",
		"MAX_STORAGE":        "Не удалось подготовить локальный профиль. Проверьте свободное место.",
		"MAX_CONNECT":        "Не удалось установить соединение с MAX. Проверьте доступ к сети.",
		"MAX_INTERRUPTED":    "Связь с MAX прервалась при запросе кода. Перед повтором проверьте, пришёл ли код.",
		"MAX_LIMIT":          "MAX ограничил запросы кода. Подождите перед следующей попыткой.",
		"MAX_PASSWORD_SETUP": "Проверьте настройки пароля для входа в официальном MAX на основном устройстве.",
		"MAX_REJECTED":       "MAX отклонил запрос кода. Если вы уже вошли в MAX, проверьте, установлен ли пароль для входа, и откройте чат «Коды подтверждения». Можно использовать QR-код.",
		"MAX_UPDATE":         "MAX требует обновления клиента. Войдите по QR-коду, если он доступен.",
		"MAX_VERIFY":         "MAX не подтвердил проверку. Начните вход заново или используйте QR-код.",
		"MAX_UNAVAILABLE":    "Вход по номеру сейчас недоступен. Попробуйте вход по QR-коду.",
		"MAX_RESPONSE":       "MAX прислал неожиданный ответ на запрос кода. Попробуйте вход по QR-коду.",
	}[code]
	return fields{"source": source, "step": "phone", "canQr": true, "error": code, "note": note}
}

func rejectionCode(reject apiError) string {
	key, _, _ := strings.Cut(reject.code, ":")
	switch strings.ToUpper(strings.ReplaceAll(key, ".", "_")) {
	case "RATE_LIMIT", "LIMIT_EXCEEDED", "TOO_MANY_REQUESTS", "FLOOD_WAIT", "PHONE_LIMIT", "LIMIT":
		return "MAX_LIMIT"
	case "INVALID_PHONE", "PHONE_INVALID", "PHONE_NUMBER_INVALID", "INVALID_PHONE_NUMBER":
		return "MAX_NUMBER"
	case "PASSWORD_REQUIRED", "PASSWORD_SETUP_REQUIRED", "PASSWORD_NOT_SET":
		return "MAX_PASSWORD_SETUP"
	}
	// Some service responses have a generic error key and a more
	// specific machine-readable reason in the message. Never echo it.
	reason := strings.ToUpper(strings.NewReplacer(".", "_", "-", "_").Replace(reject.code))
	for _, rule := range []struct {
		code    string
		markers []string
	}{
		{"MAX_LIMIT", []string{"TOO_MANY", "FLOOD", "RATE_LIMIT", "LIMIT_EXCEEDED", "СЛИШКОМ МНОГО"}},
		{"MAX_PASSWORD_SETUP", []string{"PASSWORD_REQUIRED", "PASSWORD_NOT_SET", "SET_PASSWORD", "УСТАНОВИТЕ ПАРОЛЬ"}},
		{"MAX_UPDATE", []string{"CLIENT_OUTDATED", "VERSION_OUTDATED", "VERSION_TOO_OLD"}},
		{"MAX_VERIFY", []string{"CAPTCHA", "ADDITIONAL_VERIFICATION"}},
		{"MAX_UNAVAILABLE", []string{"AUTH_DISABLED", "AUTH_UNAVAILABLE", "UNSUPPORTED_METHOD"}},
	} {
		for _, marker := range rule.markers {
			if strings.Contains(reason, marker) {
				return rule.code
			}
		}
	}
	return "MAX_REJECTED"
}

func (c *Client) beginPhone(raw string) fields {
	// The provider loop already restores saved sessions. Leave the existing
	// connection and its reconnect backoff alone.
	if c.session.Token != "" || c.ready {
		return c.state
	}
	if raw == "" {
		c.cancelUnpaired()
		return c.state
	}
	rawPhone, err := phone.Normalize(raw)
	if err != nil {
		return phoneFailure("MAX_NUMBER")
	}
	// Duplicate submissions must not request another code or drop the timer.
	// Changing the number requires cancelling. Only answer can request a resend.
	if c.flow.phone {
		if c.flow.smsToken != "" {
			return c.codeState()
		}
		return c.state
	}
	c.cancelUnpaired()
	if err := c.clearUnpairedHistory(); err != nil {
		return phoneFailure("MAX_STORAGE")
	}
	if err := c.handshake(); err != nil {
		c.failed()
		return phoneFailure("MAX_CONNECT")
	}
	result, err := c.w.invoke(c.ctx, 224, fields{"source": "auth", "identifier": rawPhone})
	if err != nil {
		c.cancelUnpaired()
		var reject apiError
		if errors.As(err, &reject) {
			return phoneFailure(rejectionCode(reject))
		}
		return phoneFailure("MAX_INTERRUPTED")
	}
	if code := text(result["error"]); code != "" {
		c.cancelUnpaired()
		return phoneFailure(rejectionCode(apiError{code: code}))
	}
	link := text(result["link"])
	if !validVerificationURL(link) {
		c.cancelUnpaired()
		return phoneFailure("MAX_RESPONSE")
	}
	c.flow = loginFlow{phone: true, verifyPhone: rawPhone}
	c.state = fields{"source": source, "step": "max-verify", "verificationUrl": link, "canQr": true}
	return c.state
}

func validVerificationURL(link string) bool {
	if len(link) > 16384 {
		return false
	}
	u, err := url.Parse(link)
	if err != nil || u.Scheme != "https" || u.User != nil || (u.Host != "id.vk.ru" && u.Host != "id.vk.com") || u.EscapedPath() != "/not_robot_captcha" || u.Fragment != "" {
		return false
	}
	q, err := url.ParseQuery(u.RawQuery)
	return err == nil && len(q["session_token"]) == 1 && q.Get("session_token") != "" && len(q["domain"]) == 1 && q.Get("domain") == "web.max.ru"
}

// Consume this challenge once. Never send or replay an SMS request without
// a verification result supplied by the interactive provider widget.
func (c *Client) finishVerification(proof string) fields {
	if proof == "" || len(proof) > 16384 || strings.ContainsAny(proof, " \r\n\t") || c.w == nil || c.flow.verifyPhone == "" {
		c.cancelUnpaired()
		return phoneFailure("MAX_VERIFY")
	}
	numberToVerify := c.flow.verifyPhone
	c.flow = loginFlow{}
	c.state = fields{"source": source}
	return c.requestCode(numberToVerify, proof, false)
}

// Keep the original authentication attempt until MAX accepts a replacement.
// The server owns the number and token for this flow. A resend must never
// take a new number from the caller or replay the interactive verification.
func (c *Client) requestCode(phoneNumber, proof string, resend bool) fields {
	body := fields{"phone": phoneNumber, "language": "ru"}
	if resend {
		body["type"] = "RESEND"
		// An interrupted call may already have reached the provider.
		c.flow.resendAt = time.Now().Add(c.flow.resendDelay)
	} else {
		body["type"], body["captchaToken"] = "START_AUTH", proof
	}
	result, err := c.w.invoke(c.ctx, 17, body)
	problem := ""
	if err != nil {
		var reject apiError
		if errors.As(err, &reject) {
			problem = rejectionCode(reject)
		} else {
			problem = "MAX_INTERRUPTED"
		}
	} else if result["error"] != nil && result["error"] != "" {
		problem = rejectionCode(apiError{code: text(result["error"])})
	} else if !c.acceptCodeRequest(phoneNumber, result, resend) {
		problem = "MAX_RESPONSE"
	}
	if problem == "" {
		return c.codeState()
	}
	if resend {
		if problem == "MAX_LIMIT" {
			c.state = maps.Clone(c.state)
			c.state["requestCountLeft"] = 0
		}
		return c.codeFailure(problem)
	}
	c.cancelUnpaired()
	return phoneFailure(problem)
}

// Providers have returned both seconds and milliseconds. Keep a conservative
// minimum when no useful timer is supplied. Never shorten the longest wait.
func resendDelay(result fields) time.Duration {
	delay := time.Minute
	for _, key := range []string{"requestMaxDuration", "altActionDuration"} {
		n, ok := number(result[key])
		if !ok || n <= 0 {
			continue
		}
		if n < 1000 {
			n *= 1000
		}
		delay = max(delay, time.Duration(min(n, int64(86400000)))*time.Millisecond)
	}
	return delay
}

func (c *Client) acceptCodeRequest(phoneNumber string, result fields, resend bool) bool {
	token := text(result["token"])
	if token == "" || len(token) > 4096 || strings.IndexFunc(token, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) >= 0 {
		return false
	}
	length, ok := number(result["codeLength"])
	if !ok || length < 1 || length > 16 {
		return false
	}
	state := fields{
		"source": source, "step": "max-code", "codeLength": length, "resent": resend,
		"fields": []fields{{"id": "code", "label": "Код подтверждения"}},
	}
	if n, known := number(result["requestCountLeft"]); known && n >= 0 && n <= 10000 {
		state["requestCountLeft"] = n
	} else if previous, known := number(c.state["requestCountLeft"]); resend && known {
		state["requestCountLeft"] = max(int64(0), previous-1)
	}
	delay := resendDelay(result)
	c.flow = loginFlow{phone: true, smsToken: token, codePhone: phoneNumber, codeLength: int(length),
		resendDelay: delay, resendAt: time.Now().Add(delay)}
	c.state = state
	return true
}

func (c *Client) codeState() fields {
	s := maps.Clone(c.state)
	s["retryAfterMs"] = max(int64(0), time.Until(c.flow.resendAt).Milliseconds())
	return s
}

func (c *Client) codeFailure(code string) fields {
	s := c.codeState()
	s["error"], s["note"] = code, phoneFailure(code)["note"]
	return s
}

func (c *Client) answerCode(code string) error {
	code = strings.TrimSpace(code)
	if c.w == nil || code == "" || len(code) > 16 ||
		(c.flow.codeLength != 0 && len(code) != c.flow.codeLength) {
		return errors.New("Invalid MAX SMS code")
	}
	for i := range len(code) {
		if code[i] < '0' || code[i] > '9' {
			return errors.New("Invalid MAX SMS code")
		}
	}

	result, err := c.w.invoke(c.ctx, 18, fields{
		"token": c.flow.smsToken, "verifyCode": code, "authTokenType": "CHECK_CODE",
	})
	if err != nil {
		return err
	}
	if token := tokenFrom(result); token != "" {
		if err := c.login(token); err != nil {
			c.state = c.passwordFailure(sessionFailureCode(err))
			return nil
		}
		return nil
	}
	if challenge := text(object(result["passwordChallenge"])["trackId"]); challenge != "" {
		c.requirePassword(challenge)
		return nil
	}
	if text(object(object(result["tokenAttrs"])["REGISTER"])["token"]) != "" {
		c.cancelUnpaired()
		return errors.New("MAX account registration is unsupported")
	}
	return errors.New("MAX SMS code not accepted")
}
