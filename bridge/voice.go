package bridge

import "github.com/vladzap2423/pingvela-core/internal/voice"

// EncodeVoice accepts mono 48 kHz PCM16LE, limited to 90 seconds.
func EncodeVoice(pcm []byte) ([]byte, error) { return voice.Encode(pcm) }

// DecodeVoice expands a bounded Ogg Opus voice clip into a WAV for native playback.
func DecodeVoice(ogg []byte) ([]byte, error) { return voice.DecodeWAV(ogg) }
