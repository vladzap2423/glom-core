package maxlocal

import (
	"errors"
	"net/url"
	"strings"

	"github.com/vladzap2423/pingvela-core/internal/phone"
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
	// A repeated UI submission must not request another SMS. Changing the
	// number or explicitly resending requires cancelling this challenge first.
	if c.flow.phone {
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
	result, err := c.w.invoke(c.ctx, 17, fields{"phone": numberToVerify, "type": "START_AUTH", "language": "ru", "captchaToken": proof})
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
	token := text(result["token"])
	if token == "" || len(token) > 4096 {
		c.cancelUnpaired()
		return phoneFailure("MAX_RESPONSE")
	}
	c.flow = loginFlow{phone: true, smsToken: token}
	if length, ok := number(result["codeLength"]); ok && length >= 1 && length <= 16 {
		c.flow.codeLength = int(length)
	}
	c.state = fields{
		"source": source, "step": "max-code",
		"fields": []fields{{"id": "code", "label": "Код подтверждения"}},
	}
	return c.state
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
