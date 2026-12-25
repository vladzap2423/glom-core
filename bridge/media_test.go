package bridge

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"

	"github.com/vladzap2423/pingvela-core/history"
	"github.com/vladzap2423/pingvela-core/internal/mediacache"
)

func TestRestoredMediaOffline(t *testing.T) {
	for _, source := range []string{"MAX", "WhatsApp"} {
		if source == "WhatsApp" && !hasWhatsApp {
			continue
		}
		t.Run(source, func(t *testing.T) {
			dir, slot, key := t.TempDir(), uuid.NewString(), bytes.Repeat([]byte{9}, 32)
			path := filepath.Join(dir, slot)
			mac := hmac.New(sha256.New, key)
			mac.Write([]byte("pingvela/mobile/v1/" + source + "/" + slot))
			localKey := mac.Sum(nil)
			store, err := history.Open(path, slot, source, localKey)
			if err != nil {
				t.Fatal(err)
			}
			chatID := "9"
			message := map[string]any{"id": "12", "time": 1700000000000, "body": "sample"}
			var descriptor string
			if source == "MAX" {
				ref := map[string]any{"index": 0, "type": "PHOTO", "baseUrl": "https://cdn.max.ru/photo"}
				raw, err := json.Marshal(ref)
				if err != nil {
					t.Fatal(err)
				}
				descriptor = string(raw)
				message["_attachments"] = []any{ref}
			} else {
				chatID = "9@s.whatsapp.net"
				raw, err := proto.Marshal(&waE2E.Message{ImageMessage: &waE2E.ImageMessage{FileLength: proto.Uint64(5)}})
				if err != nil {
					t.Fatal(err)
				}
				serialized := base64.StdEncoding.EncodeToString(raw)
				digest := sha256.Sum256([]byte(serialized))
				descriptor = hex.EncodeToString(digest[:])
				message["_proto"] = serialized
			}
			if err := store.Chat(chatID, "Chat", 0); err != nil {
				t.Fatal(err)
			}
			if err := store.Put(chatID, message); err != nil {
				t.Fatal(err)
			}
			if source == "WhatsApp" {
				expired, err := proto.Marshal(&waE2E.Message{ImageMessage: &waE2E.ImageMessage{
					FileLength:  proto.Uint64(5),
					ContextInfo: &waE2E.ContextInfo{Expiration: proto.Uint32(30)},
				}})
				if err != nil {
					t.Fatal(err)
				}
				serialized := base64.StdEncoding.EncodeToString(expired)
				digest := sha256.Sum256([]byte(serialized))
				item := map[string]any{"id": "13", "time": 1700000000000, "body": "expired", "_proto": serialized}
				if err := store.Put(chatID, item); err != nil {
					t.Fatal(err)
				}
				mediacache.New(path, slot, source, localKey).Write([]byte("photo"), chatID, "13", hex.EncodeToString(digest[:]))
			}
			chatKey := store.Key(chatID)
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			mediacache.New(path, slot, source, localKey).Write([]byte("photo"), chatID, "12", descriptor)
			archive := filepath.Join(dir, "snapshot.pvb")
			recovery := bytes.Repeat([]byte{7}, 32)
			if err := ExportBackup(source, dir, slot, archive, key, recovery); err != nil {
				t.Fatal(err)
			}
			dir = t.TempDir()
			path = filepath.Join(dir, slot)
			key, err = BackupProfileKey(source, slot, archive, recovery)
			if err != nil {
				t.Fatal(err)
			}
			if err := RestoreBackup(source, dir, slot, archive, key, recovery); err != nil {
				t.Fatal(err)
			}
			c, err := Open(source, dir, slot, key)
			if err != nil {
				t.Fatal(err)
			}
			request, err := json.Marshal(map[string]any{"key": chatKey, "id": "12"})
			if err != nil {
				t.Fatal(err)
			}
			if got, err := c.Call("download", string(request)); err != nil || got != `{"base64":"cGhvdG8="}` {
				t.Fatalf("cached attachment: %q, %v", got, err)
			}
			if source == "WhatsApp" {
				expiredRequest, err := json.Marshal(map[string]any{"key": chatKey, "id": "13"})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := c.Call("download", string(expiredRequest)); err == nil || err.Error() != "NOT_FOUND" {
					t.Fatalf("expired attachment: %v", err)
				}
			}
			if _, err := c.Call("auth", `{"op":"forget"}`); err == nil || err.Error() != "RESTORED_READ_ONLY" {
				t.Fatalf("restored mutation: %v", err)
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			store, err = history.Open(path, slot, source, localKey)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Delete(chatID, "12"); err != nil {
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			c, err = Open(source, dir, slot, key)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if _, err := c.Call("download", string(request)); err == nil {
				t.Fatal("downloaded media after its message was deleted")
			}
		})
	}
}
