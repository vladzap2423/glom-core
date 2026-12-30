package walocal

import (
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waWa6"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
	"testing"
)

func TestWindowsRegistration(t *testing.T) {
	c, err := New(t.TempDir(), "slot", make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	wa := c.wa
	original := wa.Store.GetClientPayload()
	p := wa.GetClientPayload()
	var props waCompanionReg.DeviceProps
	if err := proto.Unmarshal(p.DevicePairingData.DeviceProps, &props); err != nil {
		t.Fatal(err)
	}
	if props.GetOs() != "Windows" || props.GetPlatformType() != waCompanionReg.DeviceProps_DESKTOP || p.UserAgent.GetDevice() != "Glom" || p.WebInfo.GetWebSubPlatform() != waWa6.ClientPayload_WebInfo_WIN32 {
		t.Fatal("incorrect device metadata")
	}
	if props.HistorySyncConfig == nil || !proto.Equal(original, wa.Store.GetClientPayload()) {
		t.Fatal("shared defaults changed")
	}
	if typ, name := pairingDisplay(); typ != whatsmeow.PairClientElectron || name != "Electron (Windows)" {
		t.Fatal("phone display")
	}
	jid := types.NewJID("12025550123", types.DefaultUserServer)
	wa.Store.ID = &jid
	defer func() { wa.Store.ID = nil }()
	if !proto.Equal(wa.GetClientPayload(), wa.Store.GetClientPayload()) {
		t.Fatal("existing login changed")
	}
}
