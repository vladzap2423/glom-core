package bridge

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/vladzap2423/pingvela-core/history"
)

func TestOfflineOutboxBridgeLifecycle(t *testing.T) {
	for _, source := range []string{"MAX", "WhatsApp"} {
		t.Run(source, func(t *testing.T) {
			if source == "WhatsApp" && !hasWhatsApp {
				t.Skip("WhatsApp provider disabled in this build")
			}
			const slot = "d1a944f2-e314-4ad4-9fb0-0238a9bd1352"
			peer := "-123"
			if source == "WhatsApp" {
				peer = "12025550123@s.whatsapp.net"
			}
			dir := t.TempDir()
			key := bytes.Repeat([]byte{7}, 32)
			profileKey := historyKey(key, "pingvela/mobile/v1/", source, slot)
			h, err := history.Open(filepath.Join(dir, slot), slot, source, profileKey)
			if err != nil {
				t.Fatal(err)
			}
			if err := h.Chat(peer, "synthetic", 0); err != nil {
				t.Fatal(err)
			}
			if err := h.Close(); err != nil {
				t.Fatal(err)
			}

			client, err := Open(source, dir, slot, key)
			if err != nil {
				t.Fatal(err)
			}
			requestJSON, err := json.Marshal(map[string]any{"requestId": "offline-1", "key": h.Key(peer), "text": "synthetic queued message"})
			if err != nil {
				t.Fatal(err)
			}
			request := string(requestJSON)
			if _, err := client.Call("enqueue", request); err != nil {
				t.Fatal(err)
			}
			if err := client.Close(); err != nil {
				t.Fatal(err)
			}

			backupKey := bytes.Repeat([]byte{2}, 32)
			file := filepath.Join(dir, "archive")
			if err := ExportBackup(source, dir, slot, file, key, backupKey); err != nil {
				t.Fatal(err)
			}
			client, err = Open(source, dir, slot, key)
			if err != nil {
				t.Fatal(err)
			}
			rowsJSON, err := client.Call("outbox", `{}`)
			if err != nil {
				t.Fatal(err)
			}
			var rows []map[string]any
			if err := json.Unmarshal([]byte(rowsJSON), &rows); err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1 || rows[0]["requestId"] != "offline-1" || rows[0]["state"] != "queued" {
				t.Fatalf("reopened outbox = %s", rowsJSON)
			}
			if _, err := client.Call("cancelQueued", `{"requestId":"offline-1"}`); err != nil {
				t.Fatal(err)
			}
			if err := client.Close(); err != nil {
				t.Fatal(err)
			}

			// A restored profile stays readable, while every mutating outbox action is rejected.
			restoredDir := t.TempDir()
			if err := RestoreBackup(source, restoredDir, slot, file, key, backupKey); err != nil {
				t.Fatal(err)
			}
			rc, err := Open(source, restoredDir, slot, key)
			if err != nil {
				t.Fatal(err)
			}
			defer rc.Close()
			if snapshot, err := rc.Call("outbox", "{}"); err != nil || snapshot != rowsJSON {
				t.Fatalf("restored snapshot changed: %v", err)
			}
			for _, op := range []string{"enqueue", "cancelQueued", "resolveQueued"} {
				if _, err := rc.Call(op, request); err == nil || err.Error() != "RESTORED_READ_ONLY" {
					t.Fatalf("restored %s: %v", op, err)
				}
			}
		})
	}
}
