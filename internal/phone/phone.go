// Package phone validates international input without inferring the user's country.
package phone

import (
	"errors"
	"strings"
)

var invalid = errors.New("INVALID_PHONE")

func Normalize(raw string) (string, error) {
	if len(raw) > 64 {
		return "", invalid
	}
	raw = strings.TrimSpace(raw)
	var digits strings.Builder
	for i, r := range raw {
		switch {
		case r == '+' && i == 0:
		case r >= '0' && r <= '9':
			digits.WriteRune(r)
		case r == ' ' || r == '-' || r == '(' || r == ')' || r == '\u00a0':
		default:
			return "", invalid
		}
	}
	s := digits.String()
	if len(s) < 7 || len(s) > 15 || s[0] == '0' {
		return "", invalid
	}
	return "+" + s, nil
}
