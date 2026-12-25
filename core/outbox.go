package core

import (
	"errors"
	"strings"
	"unicode/utf16"
)

var ErrInvalidQueueInput = errors.New("INVALID_INPUT")

// OutgoingText is the immutable identity of a request within one profile.
type OutgoingText struct {
	ID, Chat, Text, Reply string
}

// Bound the same UTF-16 lengths as our JS and mobile SDKs, without allocating
// a second copy of an oversized input.
func validField(value string, limit int) bool {
	if len(value) > 3*limit || strings.TrimSpace(value) == "" || strings.ContainsRune(value, 0) {
		return false
	}
	for _, r := range value {
		limit -= utf16.RuneLen(r)
		if limit < 0 {
			return false
		}
	}
	return true
}

func ValidRequestID(value string) bool { return validField(value, 200) }

func (s Scope) Outgoing(in map[string]any) (OutgoingText, error) {
	var r OutgoingText
	key, _ := in["key"].(string)
	chat, err := s.ChatID(key)
	r.ID, _ = in["requestId"].(string)
	r.Text, _ = in["text"].(string)
	r.Reply, _ = in["reply"].(string)
	if err != nil || !ValidRequestID(r.ID) || !validField(r.Text, 4000) ||
		(in["reply"] != nil && !validField(r.Reply, 512)) {
		return OutgoingText{}, ErrInvalidQueueInput
	}
	r.Chat = chat
	return r, nil
}

// Only these transitions can be requested by clients. In particular, a
// resolution records the user's decision without sending the message again.
func QueueTransition(op string, in map[string]any) (from, to string, err error) {
	switch op {
	case "cancelQueued":
		return "queued", "cancelled", nil
	case "resolveQueued":
		delivered, ok := in["delivered"].(bool)
		if !ok {
			return "", "", ErrInvalidQueueInput
		}
		if delivered {
			return "uncertain", "sent", nil
		}
		return "uncertain", "cancelled", nil
	}
	return "", "", ErrInvalidQueueInput
}
