package walocal

import (
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waWa6"
	"google.golang.org/protobuf/proto"
	"runtime"
)

// Only describe a new Windows desktop registration. Login payloads and
// global defaults shared with other sessions must remain untouched.
func configureRegistration(wa *whatsmeow.Client) {
	if runtime.GOOS != "windows" {
		return
	}
	wa.GetClientPayload = func() *waWa6.ClientPayload {
		p := wa.Store.GetClientPayload()
		registration := p.GetDevicePairingData()
		if registration == nil {
			return p
		}
		var props waCompanionReg.DeviceProps
		if proto.Unmarshal(registration.DeviceProps, &props) != nil {
			return p
		}
		props.Os = proto.String("Windows")
		props.PlatformType = waCompanionReg.DeviceProps_DESKTOP.Enum()
		data, err := proto.Marshal(&props)
		if err != nil {
			return p
		}
		registration.DeviceProps = data
		p.UserAgent.Device = proto.String("Glom")
		p.WebInfo.WebSubPlatform = waWa6.ClientPayload_WebInfo_WIN32.Enum()
		return p
	}
}

func pairingDisplay() (whatsmeow.PairClientType, string) {
	if runtime.GOOS == "windows" {
		return whatsmeow.PairClientElectron, "Electron (Windows)"
	}
	return whatsmeow.PairClientChrome, "Chrome (Mac OS)"
}
