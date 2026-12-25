package walocal

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/types"
)

type restoreDialFailure struct {
	dials atomic.Int32
	first chan struct{}
}

func (stub *restoreDialFailure) RoundTrip(*http.Request) (*http.Response, error) {
	if stub.dials.Add(1) == 1 {
		close(stub.first)
	}
	return nil, errors.New("fixture network unavailable")
}

func TestRestorePreservesOfflineHistory(t *testing.T) {
	for _, tc := range []struct {
		name     string
		paired   bool
		wantStep string
	}{
		{name: "saved_device", paired: true, wantStep: "offline"},
		{name: "unpaired", wantStep: "phone"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			const slot = "restore-fixture"
			key := bytes.Repeat([]byte{27}, 32)
			if tc.paired {
				session, err := openSession(ctx, dir, slot, key)
				if err != nil {
					t.Fatal(err)
				}
				device := session.NewDevice()
				jid := types.NewJID("12025550123", types.DefaultUserServer)
				jid.Device = 7
				device.ID = &jid
				device.Account = &waAdv.ADVSignedDeviceIdentity{
					Details: []byte{10, 0}, AccountSignature: make([]byte, 64),
					AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
				}
				saveErr := device.Save(ctx)
				closeErr := session.Close()
				if err := errors.Join(saveErr, closeErr); err != nil {
					t.Fatal(err)
				}
			}

			c, err := New(dir, slot, key)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			stub := &restoreDialFailure{first: make(chan struct{})}
			offline := &http.Client{Transport: stub}
			c.wa.SetWebsocketHTTPClient(offline)
			c.wa.SetPreLoginHTTPClient(offline)

			group := types.NewJID("123-456", types.GroupServer).String()
			const title = "Offline fixture chat"
			if err := c.history.Chat(group, title, -1); err != nil {
				t.Fatal(err)
			}
			out, err := c.Call("auth", map[string]any{
				"op": "begin", "fields": map[string]any{"method": "restore"},
			})
			state, ok := out.(map[string]any)
			if err != nil || !ok || state["step"] != tc.wantStep {
				t.Errorf("restore returned %v, %v, want step %q", out, err, tc.wantStep)
			}
			if c.wa.Store.GetJID().IsEmpty() == tc.paired {
				t.Error("restore changed whether a device is linked")
			}
			out, err = c.Call("chats", map[string]any{})
			chats, ok := out.([]map[string]any)
			if err != nil || !ok || len(chats) != 1 || chats[0]["key"] != c.history.Key(group) || chats[0]["title"] != title {
				t.Errorf("restore did not preserve the saved chat: %v, %v", out, err)
			}
			if tc.paired {
				select {
				case <-stub.first:
				case <-time.After(3 * time.Second):
					t.Error("restore did not attempt to reconnect the saved device")
				}
			} else if dials := stub.dials.Load(); dials != 0 {
				t.Errorf("unpaired restore dialed %d times", dials)
			}
		})
	}
}
