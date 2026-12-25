package maxlocal

import (
	"errors"

	"github.com/vladzap2423/pingvela-core/internal/phone"
)

func profilePhone(result fields) string {
	raw := identifier(object(object(result["profile"])["contact"])["phone"])
	phone, err := phone.Normalize(raw)
	if err != nil {
		return ""
	}
	return phone
}

func sessionProfilePhone(result fields, account string, current session) string {
	if value := profilePhone(result); value != "" {
		return value
	}
	if current.Account == account {
		if value, err := phone.Normalize(current.Phone); err == nil {
			return value
		}
	}
	return ""
}

const emptyConfigHash = "00000000-0000000000000000-00000000-0000000000000000-0000000000000000-0-0000000000000000-00000000"

var (
	errNoProfile       = errors.New("MAX profile missing")
	errProfileID       = errors.New("MAX profile id invalid")
	errProfileConflict = errors.New("MAX login profile mismatch")
)

// Keep server response details within the provider. Unwrap preserves the
// existing expired-token handling when reconnecting saved accounts.
type loginError struct {
	stage string
	cause error
}

func (e *loginError) Error() string { return "MAX login failed at " + e.stage }
func (e *loginError) Unwrap() error { return e.cause }

func (c *Client) loginRequest(op uint16, body fields) (fields, error) {
	result, err := c.w.invoke(c.ctx, op, body)
	if err == nil {
		if code := text(result["error"]); code != "" {
			err = apiError{code: code + ":" + text(result["message"])}
		}
	}
	if err != nil {
		stage := "LOGIN"
		if op == 8 {
			stage = "LOGIN2"
		}
		return nil, &loginError{stage, err}
	}
	return result, nil
}

func profileID(result fields) (string, error) {
	profile := object(result["profile"])
	if profile == nil {
		return "", errNoProfile
	}
	id, ok := number(object(profile["contact"])["id"])
	if !ok || id <= 0 {
		return "", errProfileID
	}
	return identifier(id), nil
}

// A split login moves some of the data into LOGIN2. Keep the first response
// for token rotation, chats and messages. Verify identity before any writes.
func (c *Client) resolveLogin(first fields) (string, error) {
	flags := object(first["login2Flags"])
	profile, contacts := flag(flags["profileEnabled"]), flag(flags["contactEnabled"])
	if !profile && !contacts && !flag(flags["configEnabled"]) {
		return profileID(first)
	}
	var hash any = emptyConfigHash
	raw := object(first["config"])["hash"]
	if s := text(raw); s != "" {
		hash = s
	} else if n, ok := number(raw); ok {
		hash = n
	}
	sync := int64(-1)
	if stamp, ok := number(first["time"]); contacts && ok {
		sync = stamp
	}
	second, err := c.loginRequest(8, fields{"needProfile": profile, "contactsSync": sync, "configHash": hash})
	if err != nil {
		return "", err
	}
	if profile && second["profile"] != nil {
		secondID, err := profileID(second)
		if err != nil {
			return "", err
		}
		if first["profile"] != nil {
			firstID, err := profileID(first)
			if err != nil {
				return "", err
			}
			if firstID != secondID {
				return "", errProfileConflict
			}
		}
		first["profile"] = second["profile"]
	}
	if contacts {
		if infos := list(second["contactInfos"]); len(infos) > 0 {
			first["contacts"] = append(list(first["contacts"]), infos...)
		}
	}
	return profileID(first)
}

func sessionFailureCode(err error) string {
	switch {
	case errors.Is(err, sessionSaveFailed):
		return "MAX_SESSION_SAVE"
	case errors.Is(err, errNoProfile):
		return "MAX_PROFILE_MISSING"
	case errors.Is(err, errProfileID):
		return "MAX_PROFILE_ID"
	case errors.Is(err, errProfileConflict), errors.Is(err, accountChanged):
		return "MAX_PROFILE_CHANGED"
	}
	var rpc *loginError
	if errors.As(err, &rpc) {
		var failure wireFailure
		if errors.As(err, &failure) {
			return "MAX_" + rpc.stage + "_" + string(failure)
		}
		var reject apiError
		if errors.As(err, &reject) {
			switch rejectionCode(reject) {
			case "MAX_LIMIT":
				return "MAX_PASSWORD_LIMIT"
			case "MAX_UPDATE":
				return "MAX_UPDATE"
			}
			return "MAX_" + rpc.stage + "_REJECTED"
		}
		return "MAX_" + rpc.stage + "_CONNECTION"
	}
	return "MAX_SESSION_OPEN"
}
