package walocal

import (
	"errors"
	"strings"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

func (c *Client) pinMessage(chat types.JID, id string, now time.Time) (*waE2E.Message, error) {
	item, err := c.stored(chat, id)
	if err != nil {
		return nil, err
	}
	sender, err := types.ParseJID(str(item["_sender"]))
	if err != nil || sender.IsEmpty() {
		return nil, invalid
	}
	if item["_own"] == true {
		sender = types.EmptyJID
	}
	return &waE2E.Message{
		PinInChatMessage: &waE2E.PinInChatMessage{
			Key:               c.wa.BuildMessageKey(chat, sender, id),
			Type:              waE2E.PinInChatMessage_PIN_FOR_ALL.Enum(),
			SenderTimestampMS: proto.Int64(now.UnixMilli()),
		},
		MessageContextInfo: &waE2E.MessageContextInfo{MessageAddOnDurationInSecs: proto.Uint32(86400)},
	}, nil
}

func (c *Client) forwardMessage(chat types.JID, id, destinationKey string) (types.JID, *waE2E.Message, error) {
	destination, err := c.destination(map[string]any{"key": destinationKey})
	if err != nil {
		return types.EmptyJID, nil, err
	}
	item, err := c.stored(chat, id)
	if err != nil {
		return types.EmptyJID, nil, err
	}
	message, err := original(item)
	if err != nil {
		return types.EmptyJID, nil, err
	}
	// Do not transfer quotes, mentions or the source chat's context.
	context := replyInfo(message)
	if context.GetExpiration() != 0 || message.GetImageMessage().GetViewOnce() || message.GetVideoMessage().GetViewOnce() || message.GetAudioMessage().GetViewOnce() {
		return types.EmptyJID, nil, errors.New("UNSUPPORTED_MESSAGE")
	}
	score := context.GetForwardingScore()
	if score < ^uint32(0) {
		score++
	}
	marker := &waE2E.ContextInfo{IsForwarded: proto.Bool(true), ForwardingScore: proto.Uint32(score)}
	forwarded := &waE2E.Message{}
	switch {
	case message.ImageMessage != nil:
		forwarded.ImageMessage = message.ImageMessage
		forwarded.ImageMessage.ContextInfo = marker
	case message.VideoMessage != nil:
		forwarded.VideoMessage = message.VideoMessage
		forwarded.VideoMessage.ContextInfo = marker
	case message.AudioMessage != nil:
		forwarded.AudioMessage = message.AudioMessage
		forwarded.AudioMessage.ContextInfo = marker
	case message.DocumentMessage != nil:
		forwarded.DocumentMessage = message.DocumentMessage
		forwarded.DocumentMessage.ContextInfo = marker
	default:
		body := first(message.GetConversation(), message.GetExtendedTextMessage().GetText())
		if strings.TrimSpace(body) == "" {
			return types.EmptyJID, nil, errors.New("UNSUPPORTED_MESSAGE")
		}
		forwarded.ExtendedTextMessage = &waE2E.ExtendedTextMessage{Text: proto.String(body), ContextInfo: marker}
	}
	return destination, forwarded, nil
}
