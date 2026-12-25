package walocal

import (
	"testing"

	"github.com/vladzap2423/pingvela-core/core"
	"github.com/vladzap2423/pingvela-core/internal/voice"
)

func TestVoiceUploadMetadata(t *testing.T) {
	for _, tc := range []struct {
		seconds any
		want    uint32
	}{
		{nil, 0}, {0, 0}, {0.125, 1}, {1.0, 1}, {1.25, 2}, {86400, 86400},
	} {
		if got, err := mediaSeconds(tc.seconds); err != nil || got != tc.want {
			t.Fatal(tc, got, err)
		}
	}
	if _, err := mediaSeconds(86400.1); err == nil {
		t.Fatal("duration over limit")
	}
	b, err := voice.Encode(make([]byte, 12000))
	if err != nil || !core.OggOpusHeader(b) {
		t.Fatal("short recording rejected", err)
	}
	for i := 0; i < 47; i++ {
		if core.OggOpusHeader(b[:i]) {
			t.Fatal("truncated header accepted")
		}
	}
	copy(b[28:], "OtherFmt")
	copy(b[48:], "OpusHead")
	if core.OggOpusHeader(b) {
		t.Fatal("marker outside the first packet accepted")
	}
}
