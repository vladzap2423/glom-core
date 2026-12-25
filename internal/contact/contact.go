// Package contact validates single-recipient requests for Direct providers.
package contact

import (
	"crypto/sha256"
	"encoding/hex"
	"github.com/vladzap2423/pingvela-core/internal/phone"
	"strings"
	"unicode"
)

type Result = map[string]any

func Fail(code string) Result { return Result{"ok": false, "error": code} }

type Request struct {
	Phone, Name, Expected string
	Add                   bool
}

func Parse(op string, input Result) (Request, string) {
	raw, _ := input["phone"].(string)
	normalized, err := phone.Normalize(raw)
	if err != nil {
		return Request{}, "INVALID_PHONE"
	}
	req := Request{Phone: normalized, Add: op == "addContact"}
	if req.Add {
		req.Expected, _ = input["contactId"].(string)
		if len(req.Expected) != 64 {
			return Request{}, "CONTACT_CHANGED"
		}
		if input["name"] != nil {
			name, ok := input["name"].(string)
			req.Name = strings.TrimSpace(name)
			if !ok || len([]rune(req.Name)) > 80 || strings.IndexFunc(req.Name, unicode.IsControl) >= 0 {
				return Request{}, "INVALID_NAME"
			}
		}
	}
	return req, ""
}

// Reference binds a confirmation to the resolved recipient and local account.
// It is not a bearer credential. Providers check the number again before saving.
func (r Request) Reference(scoped string) string {
	sum := sha256.Sum256([]byte(r.Phone + "\x00" + scoped))
	return hex.EncodeToString(sum[:])
}
