package bridge

import (
	"bytes"
	"github.com/google/uuid"
	"testing"
)

func TestMultipleOfflineProfiles(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{9}, 32)
	for _, src := range []string{"MAX", "MAX", "WhatsApp", "WhatsApp"} {
		slot := uuid.NewString()
		if src == "WhatsApp" && !hasWhatsApp {
			if _, err := Open(src, dir, slot, key); err == nil || err.Error() != "PROVIDER_DISABLED" {
				t.Fatal("disabled provider opened", err)
			}
			continue
		}
		client, err := Open(src, dir, slot, key)
		if err != nil {
			t.Fatal(src, err)
		}
		if _, err = Open(src, dir, slot, key); err == nil {
			t.Fatal("duplicate profile")
		}
		if data, err := client.Call("chats", "{}"); err != nil || data != "[]" {
			t.Fatal(data, err)
		}
		if _, err := client.Call("messages", `{"key":"other-profile"}`); err == nil {
			t.Fatal("unscoped")
		}
		if err = client.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := client.Call("chats", "{}"); err == nil {
			t.Fatal("closed")
		}
		if wrong, err := Open(src, dir, slot, make([]byte, 32)); err == nil {
			wrong.Close()
			t.Fatal("wrong key")
		}
		client, err = Open(src, dir, slot, key)
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
	}
}
