package walocal

import (
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"google.golang.org/protobuf/proto"
	"testing"
)

func TestWhatsAppCallPreview(t *testing.T) {
	if plainText(missedCall(waWeb.WebMessageInfo_CALL_MISSED_VIDEO)) != "Видеозвонок · пропущен" || missedCall(0) != nil {
		t.Fatal("stub")
	}
	if plainText(&waE2E.Message{CallLogMesssage: &waE2E.CallLogMessage{DurationSecs: proto.Int64(65)}}) != "Аудиозвонок · 1:05" {
		t.Fatal("audio")
	}
}
