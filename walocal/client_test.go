package walocal

import (
	"bytes"
	"context"
	"go.mau.fi/whatsmeow"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

func TestEncryptedSessionReopen(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{7}, 32)
	container, err := openSession(context.Background(), dir, "slot", key)
	if err != nil {
		t.Fatal(err)
	}
	device := container.NewDevice()
	jid := types.NewJID("18005550000", types.DefaultUserServer)
	jid.Device = 7
	device.ID = &jid
	device.PushName = "session-key-marker-hidden"
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details:             []byte{10, 0},
		AccountSignature:    make([]byte, 64),
		AccountSignatureKey: make([]byte, 32),
		DeviceSignature:     make([]byte, 64),
	}
	if err = device.Save(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err = container.Close(); err != nil {
		t.Fatal(err)
	}

	dbs, err := filepath.Glob(filepath.Join(dir, "*.db"))
	if err != nil || len(dbs) != 1 {
		t.Fatalf("session file count: %v, %v", dbs, err)
	}
	raw, err := os.ReadFile(dbs[0])
	if err != nil {
		t.Fatal(err)
	}
	if bytes.HasPrefix(raw, []byte("SQLite format 3")) || bytes.Contains(raw, []byte(device.PushName)) {
		t.Fatal("unencrypted device information")
	}
	if other, err := openSession(context.Background(), dir, "slot", bytes.Repeat([]byte{8}, 32)); err == nil {
		other.Close()
		t.Fatal("wrong key was accepted")
	}
	client, err := New(dir, "slot", key)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if client.own != jid {
		t.Fatalf("session restored wrong account: %v", client.own)
	}
}

func TestHistorySyncAndRevocation(t *testing.T) {
	client, err := New(t.TempDir(), "slot", bytes.Repeat([]byte{9}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	jid := types.NewJID("18005550001", types.DefaultUserServer)
	key := client.history.Key(jid.String())
	event := &events.HistorySync{Data: &waHistorySync.HistorySync{Conversations: []*waHistorySync.Conversation{{
		ID: proto.String(jid.String()), DisplayName: proto.String("Contact"), UnreadCount: proto.Uint32(1),
		Messages: []*waHistorySync.HistorySyncMsg{{Message: &waWeb.WebMessageInfo{
			Key:              &waCommon.MessageKey{RemoteJID: proto.String(jid.String()), ID: proto.String("old")},
			MessageTimestamp: proto.Uint64(100),
			Message:          &waE2E.Message{Conversation: proto.String("История")},
		}}},
	}}}}
	client.onEvent(client.wa, event)
	info := types.MessageInfo{MessageSource: types.MessageSource{Chat: jid, Sender: jid},
		ID: "live", Timestamp: time.Unix(200, 0)}
	msg := &events.Message{Info: info, Message: &waE2E.Message{Conversation: proto.String("Новое")}}
	client.onEvent(client.wa, msg)
	client.onEvent(client.wa, msg)
	onceInfo := info
	onceInfo.ID = "private"
	client.onEvent(client.wa, &events.Message{Info: onceInfo, IsViewOnce: true, Message: msg.Message})

	got, err := client.Call("messages", map[string]any{"key": key})
	if err != nil {
		t.Fatal(err)
	}
	messages := got.([]map[string]any)
	if len(messages) != 2 || messages[0]["id"] != "live" || messages[1]["id"] != "old" || messages[0]["_proto"] != nil {
		t.Fatalf("wrong history: %#v", messages)
	}
	if _, err := client.Call("messages", map[string]any{"key": `["WhatsApp","other","18005550001@s.whatsapp.net"]`}); err == nil {
		t.Fatal("foreign account key accepted")
	}
	matches, err := client.Call("search", map[string]any{"query": "ИСТОРИЯ"})
	if err != nil || len(matches.([]map[string]any)) != 1 {
		t.Fatalf("search result: %v, %v", matches, err)
	}
	revoke := waE2E.ProtocolMessage_REVOKE
	client.onEvent(client.wa, &events.Message{Info: info, Message: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type: &revoke, Key: &waCommon.MessageKey{ID: proto.String("live")},
	}}})
	client.onEvent(client.wa, msg)
	got, err = client.Call("messages", map[string]any{"key": key})
	if err != nil || len(got.([]map[string]any)) != 1 {
		t.Fatalf("revoked message was restored: %v, %v", got, err)
	}
}

func TestQRCodeConversion(t *testing.T) {
	client := &Client{}
	input := make(chan whatsmeow.QRChannelItem, 1)
	input <- whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode, Code: "dummy-pairing-code"}
	close(input)
	client.consumeQR(context.Background(), input, make(chan struct{}))
	if !strings.HasPrefix(client.qr, "data:image/png;base64,") {
		t.Fatal("missing encoded PNG")
	}
}

func TestLiveQRWhenEnabled(t *testing.T) {
	if os.Getenv("PV_WA_LIVE_QR") != "1" {
		t.Skip("set PV_WA_LIVE_QR=1 for a WhatsApp connection without pairing an account")
	}
	c, err := New(t.TempDir(), "live-qr", bytes.Repeat([]byte{22}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Call("auth", map[string]any{"op": "begin"}); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		state, err := c.Call("auth", map[string]any{"op": "poll"})
		if err != nil {
			t.Fatal(err)
		}
		if result := state.(map[string]any); strings.HasPrefix(str(result["qr"]), "data:image/png;base64,") {
			return
		} else if result["error"] != nil {
			t.Fatal(result["error"])
		}
	}
	t.Fatal("WhatsApp did not supply a pairing QR")
}

func TestReactionAggregationAndScopedCommands(t *testing.T) {
	client, err := New(t.TempDir(), "slot", bytes.Repeat([]byte{9}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	chat := types.NewJID("123-456", types.GroupServer)
	otherChat := types.NewJID("456-789", types.GroupServer)
	alice := types.NewJID("123", types.DefaultUserServer)
	bob := types.NewJID("456", types.DefaultUserServer)
	at := time.Unix(100, 0)
	message := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chat, Sender: alice, IsGroup: true},
			ID:            "source-message", Timestamp: at,
		},
		Message: &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
			Text: proto.String("Text"), ContextInfo: &waE2E.ContextInfo{
				StanzaID: proto.String("private-quote"), MentionedJID: []string{bob.String()},
				ForwardingScore: proto.Uint32(2),
			},
		}},
		SourceWebMsg: &waWeb.WebMessageInfo{Reactions: []*waWeb.Reaction{{
			Key:  &waCommon.MessageKey{RemoteJID: proto.String(chat.String()), Participant: proto.String(alice.String())},
			Text: proto.String("👍"), SenderTimestampMS: proto.Int64(101000),
		}}},
	}
	client.onEvent(client.wa, message)
	reaction := func(actor, targetChat types.JID, emoji string, at int64) {
		client.onEvent(client.wa, &events.Message{
			Info: types.MessageInfo{
				MessageSource: types.MessageSource{Chat: chat, Sender: actor, IsGroup: true},
				ID:            "reaction-event", Timestamp: time.UnixMilli(at),
			},
			Message: &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{
				Key:  &waCommon.MessageKey{ID: proto.String(message.Info.ID), RemoteJID: proto.String(targetChat.String())},
				Text: proto.String(emoji), SenderTimestampMS: proto.Int64(at),
			}},
		})
	}
	count := func(emoji string, want float64) {
		t.Helper()
		item, err := client.history.Get(chat.String(), message.Info.ID)
		if err != nil {
			t.Fatal(err)
		}
		for _, data := range item["reactions"].([]any) {
			reaction := data.(map[string]any)
			if reaction["emoji"] == emoji {
				if reaction["count"] != want {
					t.Fatalf("%s count is %v, want %v", emoji, reaction["count"], want)
				}
				return
			}
		}
		if want != 0 {
			t.Fatalf("missing reaction %s: %v", emoji, item["reactions"])
		}
	}
	reaction(bob, chat, "👍", 102000)
	reaction(bob, chat, "👍", 102000)
	count("👍", 2)
	reaction(bob, otherChat, "💜", 103000)
	count("💜", 0)
	reaction(alice, chat, "💜", 104000)
	count("👍", 1)
	count("💜", 1)
	reaction(bob, chat, "", 105000)
	reaction(bob, chat, "👍", 102000)
	client.onEvent(client.wa, message)
	count("👍", 0)
	count("💜", 1)

	id := message.Info.ID
	pin, err := client.pinMessage(chat, id, at)
	if err != nil {
		t.Fatal(err)
	}
	if key := pin.GetPinInChatMessage().GetKey(); key.GetRemoteJID() != chat.String() ||
		key.GetParticipant() != alice.String() || key.GetID() != id || key.GetFromMe() ||
		pin.GetMessageContextInfo().GetMessageAddOnDurationInSecs() != 86400 {
		t.Fatalf("unexpected pin payload: %v", pin)
	}
	if _, err := client.pinMessage(otherChat, id, at); err == nil {
		t.Fatal("pinned a message from another chat")
	}

	destination, forwarded, err := client.forwardMessage(chat, id, client.history.Key(otherChat.String()))
	if err != nil || destination != otherChat {
		t.Fatalf("forward destination: %v, %v", destination, err)
	}
	content := forwarded.GetExtendedTextMessage()
	ctx := content.GetContextInfo()
	if content.GetText() != "Text" || !ctx.GetIsForwarded() || ctx.GetForwardingScore() != 3 ||
		ctx.GetStanzaID() != "" || len(ctx.GetMentionedJID()) != 0 {
		t.Fatalf("unexpected forward payload: %v", forwarded)
	}
	if _, _, err := client.forwardMessage(chat, id, `["WhatsApp","other","456-789@g.us"]`); err == nil {
		t.Fatal("accepted a destination from another account")
	}
	photo := &events.Message{Info: message.Info, Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{
		Caption: proto.String("Photo"), Mimetype: proto.String("image/jpeg"), ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String("private")},
	}}}
	photo.Info.ID = "photo"
	client.onEvent(client.wa, photo)
	_, copy, err := client.forwardMessage(chat, "photo", client.history.Key(otherChat.String()))
	if err != nil || copy.GetImageMessage().GetCaption() != "Photo" || !replyInfo(copy).GetIsForwarded() || replyInfo(copy).GetStanzaID() != "" {
		t.Fatalf("photo forward: %v %v", copy, err)
	}
}

func TestLiveEditUpdatesOriginalAndRejectsStaleReplay(t *testing.T) {
	client, err := New(t.TempDir(), "slot", bytes.Repeat([]byte{9}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	jid := types.NewJID("18005550001", types.DefaultUserServer)
	info := types.MessageInfo{
		MessageSource: types.MessageSource{Chat: jid, Sender: jid},
		ID:            "original", Timestamp: time.Unix(100, 0), PushName: "Alice",
	}
	original := &events.Message{Info: info, Message: &waE2E.Message{Conversation: proto.String("Original")}}
	if !client.onEvent(client.wa, original) {
		t.Fatal("Initial write failed")
	}
	editEvent := *original
	editEvent.Info.ID = "edit-stanza"
	editEvent.Info.Timestamp = info.Timestamp.Add(time.Second)
	editEvent.IsEdit = true
	edited := &waE2E.ProtocolMessage{
		Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
		Key:           &waCommon.MessageKey{ID: proto.String("original"), RemoteJID: proto.String(jid.String())},
		EditedMessage: &waE2E.Message{Conversation: proto.String("New version")},
		TimestampMS:   proto.Int64(editEvent.Info.Timestamp.UnixMilli()),
	}
	editEvent.Message = &waE2E.Message{ProtocolMessage: edited}
	if !client.onEvent(client.wa, &editEvent) || !client.onEvent(client.wa, original) {
		t.Fatal("Edit or replay handling failed")
	}
	previous := proto.Clone(edited).(*waE2E.ProtocolMessage)
	previous.TimestampMS = proto.Int64(edited.GetTimestampMS() - 1)
	previous.EditedMessage.Conversation = proto.String("Old edit")
	editEvent.Message = &waE2E.Message{ProtocolMessage: previous}
	if !client.onEvent(client.wa, &editEvent) {
		t.Fatal("Stale edit handling failed")
	}
	got, err := client.Call("messages", map[string]any{"key": client.history.Key(jid.String())})
	if err != nil {
		t.Fatal(err)
	}
	rows := got.([]map[string]any)
	if len(rows) != 1 || rows[0]["id"] != "original" || rows[0]["body"] != "New version" ||
		rows[0]["time"] != info.Timestamp.UnixMilli() {
		t.Fatalf("Unexpected messages: %#v", rows)
	}
}

type historyPeerFixture struct {
	*whatsmeow.Client
	data      *waHistorySync.HistorySync
	sequence  []string
	onReceipt func()
}

func (f *historyPeerFixture) DownloadHistorySync(_ context.Context, _ *waE2E.HistorySyncNotification, sync bool) (*waHistorySync.HistorySync, error) {
	if !sync {
		panic("WhatsApp session updates must be stored synchronously")
	}
	f.sequence = append(f.sequence, "download")
	return f.data, nil
}
func (f *historyPeerFixture) SendProtocolMessageReceipt(_ context.Context, _ types.MessageID, kind types.ReceiptType) error {
	if kind != types.ReceiptTypeHistorySync {
		panic("Incorrect receipt kind")
	}
	f.sequence = append(f.sequence, "receipt")
	f.onReceipt()
	return nil
}
func (f *historyPeerFixture) DeleteMedia(_ context.Context, _ whatsmeow.MediaType, _ string, _ []byte, _ string) error {
	f.sequence = append(f.sequence, "cleanup")
	return nil
}

func TestHistorySyncAcknowledgesOnlyAfterSuccessfulStorage(t *testing.T) {
	client, err := New(t.TempDir(), "slot", bytes.Repeat([]byte{6}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	jid := types.NewJID("18005550001", types.DefaultUserServer)
	peer := &historyPeerFixture{Client: client.wa, data: &waHistorySync.HistorySync{
		Conversations: []*waHistorySync.Conversation{{
			ID: proto.String(jid.String()),
			Messages: []*waHistorySync.HistorySyncMsg{{Message: &waWeb.WebMessageInfo{
				Key:              &waCommon.MessageKey{RemoteJID: proto.String(jid.String()), ID: proto.String("original")},
				Message:          &waE2E.Message{Conversation: proto.String("Persisted")},
				MessageTimestamp: proto.Uint64(100),
			}}},
		}},
	}}
	peer.onReceipt = func() {
		m, e := client.history.Get(jid.String(), "original")
		if e != nil || m["body"] != "Persisted" {
			t.Errorf("Receipt preceded storage: %v %v", m, e)
		}
	}
	notification := &waE2E.HistorySyncNotification{
		DirectPath: proto.String("/history"), FileEncSHA256: []byte{1, 2, 3}, EncHandle: proto.String("handle"),
	}
	if err := client.receiveHistorySync(context.Background(), peer, "id", notification); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(peer.sequence, ","); got != "download,receipt,cleanup" {
		t.Fatalf("Unexpected sequence %s", got)
	}
	peer.sequence = nil
	if err := client.history.Close(); err != nil {
		t.Fatal(err)
	}
	if err := client.receiveHistorySync(context.Background(), peer, "id", notification); err == nil {
		t.Fatal("Store failure did not propagate")
	}
	if got := strings.Join(peer.sequence, ","); got != "download" {
		t.Fatalf("Acknowledged failed sync: %s", got)
	}
}
