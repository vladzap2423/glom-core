package walocal

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
	"github.com/vladzap2423/glom-core/core"
)

func supportedChat(jid types.JID) bool {
	return jid.User != "" && jid == jid.ToNonAD() &&
		(jid.Server == types.DefaultUserServer || jid.Server == types.HiddenUserServer || jid.Server == types.GroupServer)
}

func (c *Client) onEvent(wa *whatsmeow.Client, event any) bool {
	if c.ctx.Err() != nil {
		return false
	}
	var err error
	switch evt := event.(type) {
	case *events.PairSuccess:
		c.stateMu.Lock()
		c.directory = deviceDirectory(wa.Store)
		c.own = evt.ID
		c.qr, c.pairError, c.pairingCode = "", "", ""
		c.phoneMode, c.phoneForm = false, false
		c.stateMu.Unlock()
		return true
	case *events.Connected:
		c.stateMu.Lock()
		c.restoreIssue = ""
		c.directory = deviceDirectory(wa.Store)
		c.qr, c.pairError, c.pairingCode = "", "", ""
		c.phoneMode, c.phoneForm = false, false
		c.stateMu.Unlock()
		c.history.NamesChanged()
		c.history.WakeOutbox()
		return true
	case *events.Disconnected:
		c.history.NamesChanged()
		return true
	case *events.PairCodeRefresh:
		c.stateMu.Lock()
		if c.phoneMode && c.own.IsEmpty() && c.pairError == "" && wa.BackgroundEventCtx.Err() == nil {
			c.pairingCode = ""
			if evt.ForceManualRefresh || c.refresh == nil {
				c.pairError = "PAIRING_EXPIRED"
			} else {
				select {
				case c.refresh <- struct{}{}:
				default:
				}
			}
		}
		c.stateMu.Unlock()
		return true
	case *events.LoggedOut:
		c.stateMu.Lock()
		c.qr, c.pairError, c.pairingCode = "", "LOGGED_OUT", ""
		c.phoneMode, c.phoneForm = false, false
		c.own = types.EmptyJID
		c.directory = directory{}
		c.loggedOut = true
		c.restoreIssue = "LOGGED_OUT"
		_ = c.media.Purge()
		c.stateMu.Unlock()
		c.messageMu.Lock()
		c.pendingReceipts = nil
		c.messageMu.Unlock()
		c.history.NamesChanged()
		return true
	case events.PermanentDisconnect:
		c.stateMu.Lock()
		switch evt.(type) {
		case *events.ClientOutdated:
			c.restoreIssue = "WA_OUTDATED"
		case *events.StreamReplaced:
			c.restoreIssue = "WA_REPLACED"
		case *events.TemporaryBan:
			c.restoreIssue = "WA_LIMIT"
		default:
			c.restoreIssue = "WA_REJECTED"
		}
		c.stateMu.Unlock()
		c.history.NamesChanged()
		return true
	case *events.Contact, *events.PushName, *events.BusinessName, *events.AppStateSyncComplete:
		c.history.NamesChanged()
		return true
	case *events.Receipt:
		err = c.storeReceipt(evt)
	case *events.Message:
		if notification := evt.Message.GetProtocolMessage().GetHistorySyncNotification(); notification != nil && evt.Info.IsFromMe && evt.Info.ID != "" {
			ctx, cancel := context.WithTimeout(wa.BackgroundEventCtx, 2*time.Minute)
			defer cancel()
			err = c.receiveHistorySync(ctx, wa, evt.Info.ID, notification)
		} else {
			err = c.storeMessage(evt, true)
		}
	case *events.HistorySync:
		err = c.storeHistorySync(c.ctx, wa, evt.Data)
	case *events.JoinedGroup:
		if supportedChat(evt.JID) {
			err = c.history.Chat(evt.JID.String(), evt.Name, -1)
		}
	case *events.GroupInfo:
		if evt.Name != nil && supportedChat(evt.JID) {
			err = c.history.Chat(evt.JID.String(), evt.Name.Name, -1)
		}
	default:
		return true
	}
	c.stateMu.Lock()
	c.syncError = err != nil
	if err == nil {
		c.lastSync = time.Now().UnixMilli()
	}
	c.stateMu.Unlock()
	return err == nil
}

type webMessageParser interface {
	ParseWebMessage(types.JID, *waWeb.WebMessageInfo) (*events.Message, error)
}

type historySyncPeer interface {
	webMessageParser
	DownloadHistorySync(context.Context, *waE2E.HistorySyncNotification, bool) (*waHistorySync.HistorySync, error)
	SendProtocolMessageReceipt(context.Context, types.MessageID, types.ReceiptType) error
	DeleteMedia(context.Context, whatsmeow.MediaType, string, []byte, string) error
}

func (c *Client) receiveHistorySync(ctx context.Context, wa historySyncPeer, id types.MessageID, notification *waE2E.HistorySyncNotification) error {
	data, err := wa.DownloadHistorySync(ctx, notification, true)
	if err != nil {
		return err
	}
	if err = c.storeHistorySync(ctx, wa, data); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = wa.SendProtocolMessageReceipt(ctx, id, types.ReceiptTypeHistorySync); err != nil {
		return err
	}
	// The receipt and remote cleanup happen only after all durable app writes.
	if notification.GetDirectPath() != "" && len(notification.GetFileEncSHA256()) > 0 && notification.GetEncHandle() != "" {
		_ = wa.DeleteMedia(ctx, whatsmeow.MediaHistory, notification.GetDirectPath(), notification.GetFileEncSHA256(), notification.GetEncHandle())
	}
	return nil
}

func (c *Client) storeHistorySync(ctx context.Context, wa webMessageParser, data *waHistorySync.HistorySync) error {
	var failure error
	if err := c.syncNames(ctx, data); err != nil {
		return err
	}
	if len(data.GetInlineContacts()) > 0 || len(data.GetConversations()) > 0 || len(data.GetPushnames()) > 0 || len(data.GetPhoneNumberToLidMappings()) > 0 {
		c.history.NamesChanged()
	}
	for _, conversation := range data.GetConversations() {
		if err := ctx.Err(); err != nil {
			return err
		}
		jid, err := types.ParseJID(conversation.GetID())
		if err != nil || !supportedChat(jid) {
			continue
		}
		title := first(conversation.GetDisplayName(), conversation.GetName())
		if jid.Server != types.GroupServer {
			title = first(cleanName(title, jid.User, ""), cleanName(conversation.GetName(), jid.User, ""), cleanName(conversation.GetUsername(), jid.User, ""))
			if title == "" && jid.Server == types.HiddenUserServer {
				if pn, e := types.ParseJID(conversation.GetPnJID()); e == nil && pn.Server == types.DefaultUserServer && pn.User != "" && strings.Trim(pn.User, "0123456789") == "" {
					title = "+" + pn.User
				}
			}
		}
		unread := int(conversation.GetUnreadCount())
		if conversation.UnreadCount == nil || data.GetSyncType() == waHistorySync.HistorySync_ON_DEMAND || data.GetSyncType() == waHistorySync.HistorySync_RECENT_CONVERSATIONS_ON_DEMAND {
			unread = -1
		}
		if err = c.history.Chat(jid.String(), title, unread); err != nil {
			return err
		}
		for _, entry := range conversation.GetMessages() {
			if err := ctx.Err(); err != nil {
				return err
			}
			// A history placeholder can reference an ID without message content.
			record := entry.GetMessage()
			if record.GetMessage() == nil {
				call := missedCall(record.GetMessageStubType())
				if call == nil {
					continue
				}
				record = proto.Clone(record).(*waWeb.WebMessageInfo)
				record.Message = call
			}
			message, err := wa.ParseWebMessage(jid, record)
			if err == nil {
				err = c.storeMessage(message, false)
			}
			if err != nil {
				failure = err
			}
		}
	}
	return failure
}

type mediaPart interface {
	whatsmeow.DownloadableMessage
	GetFileLength() uint64
	GetMimetype() string
}

type mediaDetails struct {
	part     mediaPart
	kind     string
	name     string
	duration uint32
}

func attachment(message *waE2E.Message) mediaDetails {
	switch {
	case message.GetImageMessage() != nil:
		return mediaDetails{part: message.GetImageMessage(), kind: "photo"}
	case message.GetVideoMessage() != nil:
		video := message.GetVideoMessage()
		return mediaDetails{part: video, kind: "video", duration: video.GetSeconds()}
	case message.GetAudioMessage() != nil:
		audio := message.GetAudioMessage()
		kind := "audio"
		if audio.GetPTT() {
			kind = "voice"
		}
		return mediaDetails{part: audio, kind: kind, duration: audio.GetSeconds()}
	case message.GetDocumentMessage() != nil:
		doc := message.GetDocumentMessage()
		return mediaDetails{part: doc, kind: "document", name: doc.GetFileName()}
	case message.GetStickerMessage() != nil:
		return mediaDetails{part: message.GetStickerMessage(), kind: "sticker"}
	default:
		return mediaDetails{}
	}
}

func first(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func plainText(message *waE2E.Message) string {
	if call := message.GetCallLogMesssage(); call != nil {
		kind := "AUDIO"
		if call.GetIsVideo() {
			kind = "VIDEO"
		}
		return core.CallLabel(kind, call.GetCallOutcome().String(), call.GetDurationSecs())
	}
	return first(message.GetConversation(), message.GetExtendedTextMessage().GetText(),
		message.GetImageMessage().GetCaption(), message.GetVideoMessage().GetCaption(),
		message.GetDocumentMessage().GetCaption(), message.GetContactMessage().GetDisplayName(),
		message.GetLocationMessage().GetName())
}

func replyInfo(msg *waE2E.Message) *waE2E.ContextInfo {
	switch {
	case msg.GetExtendedTextMessage() != nil:
		return msg.GetExtendedTextMessage().GetContextInfo()
	case msg.GetImageMessage() != nil:
		return msg.GetImageMessage().GetContextInfo()
	case msg.GetVideoMessage() != nil:
		return msg.GetVideoMessage().GetContextInfo()
	case msg.GetAudioMessage() != nil:
		return msg.GetAudioMessage().GetContextInfo()
	case msg.GetDocumentMessage() != nil:
		return msg.GetDocumentMessage().GetContextInfo()
	default:
		return nil
	}
}

// Live edits retain their ProtocolMessage after WhatsMeow unwraps the
// outer EditedMessage. History parsing may already unwrap the protocol.
func editProtocol(evt *events.Message) *waE2E.ProtocolMessage {
	if edit := evt.Message.GetProtocolMessage(); edit.GetType() == waE2E.ProtocolMessage_MESSAGE_EDIT {
		return edit
	}
	if edit := evt.RawMessage.GetEditedMessage().GetMessage().GetProtocolMessage(); edit.GetType() == waE2E.ProtocolMessage_MESSAGE_EDIT {
		return edit
	}
	return nil
}

func editTime(item map[string]any) int64 {
	millis, _ := item["_editedAt"].(float64)
	return int64(millis)
}

func (c *Client) storeMessage(evt *events.Message, live bool) error {
	if evt == nil {
		return nil
	}
	return c.storeWithDelivery(evt, live, webDelivery(evt.SourceWebMsg))
}

func (c *Client) storeWithDelivery(evt *events.Message, live bool, delivery string) error {
	if evt.Message == nil || evt.IsViewOnce || evt.IsEphemeral {
		return nil
	}
	msg, info := evt.Message, evt.Info
	if !supportedChat(info.Chat) || info.ID == "" || info.Timestamp.Unix() <= 0 {
		return nil
	}
	edit := editProtocol(evt)
	var revision int64
	if edit != nil {
		key := edit.GetKey()
		if key.GetID() == "" || (key.GetRemoteJID() != "" && key.GetRemoteJID() != info.Chat.String()) ||
			edit.GetEditedMessage() == nil {
			return nil
		}
		info.ID, msg = key.GetID(), edit.GetEditedMessage()
		revision = edit.GetTimestampMS()
	}
	isEdit := evt.IsEdit || edit != nil
	if isEdit && revision <= 0 {
		revision = info.Timestamp.UnixMilli()
	}
	c.messageMu.Lock()
	defer c.messageMu.Unlock()
	if reaction := msg.GetReactionMessage(); reaction != nil {
		key := reaction.GetKey()
		if key == nil || (key.GetRemoteJID() != "" && key.GetRemoteJID() != info.Chat.String()) {
			return nil
		}
		actor := info.Sender.ToNonAD()
		if info.IsFromMe {
			actor = c.ownJID()
		} else if info.SenderAlt.Server == types.DefaultUserServer && info.SenderAlt.User != "" {
			actor = info.SenderAlt.ToNonAD()
		}
		return c.applyReactionLocked(info.Chat, key.GetID(), actor, reaction.GetText(),
			reactionTime(reaction.GetSenderTimestampMS(), info.Timestamp))
	}
	if msg.GetImageMessage().GetViewOnce() || msg.GetVideoMessage().GetViewOnce() || msg.GetAudioMessage().GetViewOnce() {
		return nil
	}
	if protocol := msg.GetProtocolMessage(); protocol != nil && protocol.GetType() == waE2E.ProtocolMessage_REVOKE {
		key := protocol.GetKey()
		if key.GetID() == "" || (key.GetRemoteJID() != "" && key.GetRemoteJID() != info.Chat.String()) {
			return nil
		}
		return c.history.Delete(info.Chat.String(), key.GetID())
	}
	body := plainText(msg)
	part := attachment(msg)
	if strings.TrimSpace(body) == "" && part.kind == "" &&
		msg.GetLocationMessage() == nil && msg.GetContactMessage() == nil {
		return nil
	}
	files := []map[string]any{}
	if part.part != nil {
		files = append(files, map[string]any{"index": 0, "kind": part.kind, "name": part.name,
			"size": part.part.GetFileLength(), "duration": part.duration, "mimeType": part.part.GetMimetype(), "transient": replyInfo(msg).GetExpiration() > 0})
	}
	data, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	sender := info.Sender.ToNonAD().String()
	item := map[string]any{
		"id": info.ID, "time": info.Timestamp.UnixMilli(), "author": first(info.PushName, info.Sender.User), "body": body,
		"files": files, "reply": nil, "reactions": []any{},
		"_proto": base64.StdEncoding.EncodeToString(data), "_sender": sender, "_own": info.IsFromMe,
		"_unread": live && !info.IsFromMe && !isEdit,
	}
	if replyInfo(msg).GetIsForwarded() {
		item["forwarded"] = true
	}
	previous, err := c.history.Get(info.Chat.String(), info.ID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if last := editTime(previous); last > 0 && revision <= last {
		if info.IsFromMe && delivery != "" {
			return c.advanceLocked(info.Chat.String(), info.ID, previous, delivery)
		}
		return nil
	}
	if isEdit {
		item["_editedAt"] = revision
		if previous != nil {
			if priorOwn, ok := previous["_own"].(bool); ok && priorOwn != info.IsFromMe {
				return nil
			}
			item["time"], item["author"] = previous["time"], previous["author"]
			item["reply"], item["quote"] = previous["reply"], previous["quote"]
		}
	}
	state, _ := previous["_reactionState"].(map[string]any)
	if state == nil {
		state = map[string]any{}
	}
	for _, reaction := range evt.SourceWebMsg.GetReactions() {
		key := reaction.GetKey()
		if key == nil || (key.GetRemoteJID() != "" && key.GetRemoteJID() != info.Chat.String()) {
			continue
		}
		var actor types.JID
		switch {
		case key.GetFromMe():
			actor = c.ownJID()
		case info.Chat.Server != types.GroupServer:
			actor = info.Chat
		default:
			actor, _ = types.ParseJID(key.GetParticipant())
		}
		setReaction(state, actor.ToNonAD(), reaction.GetText(), reactionTime(reaction.GetSenderTimestampMS(), info.Timestamp))
	}
	if len(state) > 0 {
		item["_reactionState"], item["reactions"] = state, reactionCounts(state)
	}
	if context := replyInfo(msg); context.GetStanzaID() != "" {
		item["reply"] = context.GetStanzaID()
		if quoted := plainText(context.GetQuotedMessage()); quoted != "" {
			item["quote"] = map[string]string{"author": context.GetParticipant(), "body": quoted}
		}
	}
	title := ""
	if live && !info.IsGroup && !info.IsFromMe {
		title = cleanName(info.PushName, info.Sender.User, info.SenderAlt.User)
	}
	err = c.history.Chat(info.Chat.String(), title, -1)
	if err != nil {
		return err
	}
	key := receiptKey{c.ownJID().String(), info.Chat.String(), info.ID}
	if info.IsFromMe {
		delivery = strongerDelivery(str(previous["_delivery"]), delivery)
		delivery = strongerDelivery(delivery, c.pendingReceipts[key])
		if delivery != "" {
			item["_delivery"] = delivery
		}
	}
	if err = c.history.Put(info.Chat.String(), item); err == nil {
		delete(c.pendingReceipts, key)
	}
	return err
}

func (c *Client) recordSent(ctx context.Context, jid types.JID, message *waE2E.Message) (any, error) {
	resp, err := c.wa.SendMessage(ctx, jid, message)
	if err != nil {
		return nil, err
	}
	sender := c.ownJID()
	info := types.MessageInfo{
		MessageSource: types.MessageSource{
			Chat: jid, Sender: sender,
			IsFromMe: true, IsGroup: jid.Server == types.GroupServer,
		},
		ID: resp.ID, Timestamp: resp.Timestamp,
	}
	if err := c.storeWithDelivery(&events.Message{Info: info, Message: message}, false, "accepted"); err != nil {
		c.stateMu.Lock()
		c.syncError = true
		c.stateMu.Unlock()
	}
	return map[string]any{"note": "Accepted", "id": resp.ID, "receipt": "accepted"}, nil
}

func missedCall(stub waWeb.WebMessageInfo_StubType) *waE2E.Message {
	video := false
	switch stub {
	case waWeb.WebMessageInfo_CALL_MISSED_VIDEO, waWeb.WebMessageInfo_CALL_MISSED_GROUP_VIDEO:
		video = true
	case waWeb.WebMessageInfo_CALL_MISSED_VOICE, waWeb.WebMessageInfo_CALL_MISSED_GROUP_VOICE:
	default:
		return nil
	}
	return &waE2E.Message{CallLogMesssage: &waE2E.CallLogMessage{IsVideo: proto.Bool(video), CallOutcome: waE2E.CallLogMessage_MISSED.Enum()}}
}
