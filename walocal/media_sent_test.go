package walocal

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

func TestCacheSentMedia(t *testing.T) {
	client, err := New(t.TempDir(), "slot", bytes.Repeat([]byte{9}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	owner := types.NewJID("18005550000", types.DefaultUserServer)
	client.stateMu.Lock()
	client.own = owner
	client.stateMu.Unlock()
	chat := types.NewJID("18005550001", types.DefaultUserServer)
	data := []byte("OggS fixture OpusHead")
	hash := sha256.Sum256(data)
	message := &waE2E.Message{AudioMessage: &waE2E.AudioMessage{
		PTT: proto.Bool(true), FileLength: proto.Uint64(uint64(len(data))), FileSHA256: hash[:],
	}}
	info := types.MessageInfo{MessageSource: types.MessageSource{Chat: chat, Sender: owner, IsFromMe: true},
		ID: "fixture", Timestamp: time.Unix(100, 0)}
	if err := client.storeWithDelivery(&events.Message{Info: info, Message: message}, false, "accepted"); err != nil {
		t.Fatal(err)
	}
	item, err := client.stored(chat, info.ID)
	if err != nil {
		t.Fatal(err)
	}
	descriptor := sha256.Sum256([]byte(str(item["_proto"])))
	identity := []string{chat.String(), info.ID, hex.EncodeToString(descriptor[:])}
	client.cacheSentMedia(chat, info.ID, types.NewJID("other", types.DefaultUserServer), message, data)
	client.cacheSentMedia(chat, info.ID, owner, message, []byte("wrong bytes"))
	changed := proto.Clone(message).(*waE2E.Message)
	changed.AudioMessage.ContextInfo = &waE2E.ContextInfo{Expiration: proto.Uint32(60)}
	client.cacheSentMedia(chat, info.ID, owner, changed, data)
	if _, ok := client.media.Read(false, identity...); ok {
		t.Fatal("cached mismatched account, data or message")
	}
	client.cacheSentMedia(chat, info.ID, owner, message, data)
	got, ok := client.media.Read(false, identity...)
	if !ok || !bytes.Equal(got, data) {
		t.Fatal("sent voice not cached under stored descriptor")
	}
}
