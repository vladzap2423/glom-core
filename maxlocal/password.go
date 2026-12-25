package maxlocal

import (
	"errors"
	"strings"
)

// Return only local messages and stable codes. The server may include sensitive
// data in an error or in the surrounding response.
func (c *Client) passwordFailure(code string) fields {
	note := map[string]string{
		"MAX_PROFILE_MISSING":   "MAX не вернул профиль. Начните вход заново.",
		"MAX_PROFILE_ID":        "MAX вернул профиль без корректного идентификатора.",
		"MAX_PROFILE_CHANGED":   "Данные аккаунта не совпали. Откройте отдельный профиль.",
		"MAX_LOGIN_REJECTED":    "MAX отклонил открытие сеанса после подтверждения входа.",
		"MAX_LOGIN2_REJECTED":   "MAX отклонил дополнительный запрос профиля.",
		"MAX_LOGIN_CONNECTION":  "Не удалось получить ответ MAX при открытии сеанса. Проверьте сеть и повторите вход.",
		"MAX_LOGIN2_CONNECTION": "Не удалось получить вторую часть профиля MAX. Проверьте сеть и повторите вход.",
		"MAX_UPDATE":            "MAX требует обновления клиента.",
		"MAX_PASSWORD_INVALID":  "MAX отклонил пароль. Проверьте раскладку, регистр и пробелы.",
		"MAX_PASSWORD_LIMIT":    "MAX временно ограничил попытки входа. Подождите перед следующей попыткой.",
		"MAX_PASSWORD_EXPIRED":  "Время подтверждения MAX истекло. Начните вход заново.",
		"MAX_PASSWORD_REJECTED": "MAX отклонил запрос без уточнения причины. Попробуйте войти заново.",
		"MAX_PASSWORD_RESPONSE": "В ответе MAX нет данных для продолжения входа. Начните вход заново.",
		"MAX_PASSWORD_NETWORK":  "Связь с MAX прервалась во время проверки. Результат неизвестен. Начните вход заново.",
		"MAX_SESSION_OPEN":      "После проверки пароля не удалось открыть профиль MAX. Начните вход заново.",
		"MAX_SESSION_SAVE":      "Не удалось сохранить сеанс MAX на устройстве. Проверьте свободное место и доступ к файлам.",
	}[code]
	if note == "" {
		note = "Не удалось завершить подключение к MAX. Попробуйте позже."
		switch {
		case strings.Contains(code, "_DECODE"), strings.HasSuffix(code, "_PACKED"), strings.HasSuffix(code, "_FRAME"), strings.HasSuffix(code, "_MISMATCH"):
			note = "PingVela не удалось разобрать ответ MAX. Сохраните код ошибки."
		case strings.HasSuffix(code, "_SIZE"), strings.HasSuffix(code, "_QUEUE"):
			note = "Объём данных при входе в MAX превысил лимит приложения."
		case strings.HasSuffix(code, "_TIMEOUT"):
			note = "MAX не ответил вовремя. Попробуйте позже."
		case strings.HasSuffix(code, "_CLOSED"), strings.HasSuffix(code, "_WRITE"):
			note = "Соединение с MAX закрылось при загрузке профиля."
		}
	}
	step := "phone"
	if code == "MAX_PASSWORD_INVALID" {
		step = "max-password"
	} else {
		c.cancelUnpaired()
	}
	return fields{"source": source, "step": step, "canQr": true, "error": code, "note": note}
}

func passwordRejection(reject apiError) string {
	if rejectionCode(reject) == "MAX_LIMIT" {
		return "MAX_PASSWORD_LIMIT"
	}
	reason := strings.ToUpper(strings.NewReplacer(".", "_", "-", "_").Replace(reject.code))
	for _, marker := range []string{"EXPIRED", "TRACK_INVALID", "INVALID_TRACK", "TRACK_NOT_FOUND", "SESSION_NOT_FOUND", "ИСТЕК"} {
		if strings.Contains(reason, marker) {
			return "MAX_PASSWORD_EXPIRED"
		}
	}
	for _, marker := range []string{"INVALID_PASSWORD", "PASSWORD_INVALID", "WRONG_PASSWORD", "PASSWORD_WRONG", "INCORRECT_PASSWORD", "PASSWORD_INCORRECT", "НЕВЕРНЫЙ ПАРОЛЬ", "ПАРОЛЬ НЕВЕРНЫЙ"} {
		if strings.Contains(reason, marker) {
			return "MAX_PASSWORD_INVALID"
		}
	}
	return "MAX_PASSWORD_REJECTED"
}

var sessionSaveFailed = errors.New("MAX session save failed")

func (c *Client) answerPassword(password string) fields {
	if c.flow.passwordTrack == "" || c.w == nil {
		return c.passwordFailure("MAX_PASSWORD_EXPIRED")
	}
	result, err := c.w.invoke(c.ctx, 115, fields{"trackId": c.flow.passwordTrack, "password": password})
	if err != nil {
		var reject apiError
		if errors.As(err, &reject) {
			return c.passwordFailure(passwordRejection(reject))
		}
		return c.passwordFailure("MAX_PASSWORD_NETWORK")
	}
	if code := text(result["error"]); code != "" {
		return c.passwordFailure(passwordRejection(apiError{code: code + ":" + text(result["message"])}))
	}
	token := tokenFrom(result)
	if token == "" {
		return c.passwordFailure("MAX_PASSWORD_RESPONSE")
	}
	if err = c.login(token); err != nil {
		return c.passwordFailure(sessionFailureCode(err))
	}
	return c.state
}
