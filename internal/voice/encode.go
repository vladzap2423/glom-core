package voice

import (
	"errors"
	"github.com/pion/opus"
)

// Encode converts up to 90 seconds of mono signed LE PCM at 48 kHz to Ogg Opus.
func Encode(pcm []byte) ([]byte, error) {
	if len(pcm) == 0 || len(pcm)%2 != 0 || len(pcm) > 90*48000*2 {
		return nil, errors.New("INVALID_AUDIO")
	}
	enc, err := opus.NewEncoder(opus.WithChannels(1), opus.WithBitrate(32000))
	if err != nil {
		return nil, err
	}
	const preSkip = 120 // CELT overlap at 48 kHz
	const frame = 2 * opusFrameSamples
	count := (len(pcm) + preSkip*2 + frame - 1) / frame
	packets := make([][]byte, count)
	var padded [frame]byte
	defer clear(padded[:])
	for i := range packets {
		start := i * frame
		var input []byte
		if start+frame <= len(pcm) {
			input = pcm[start : start+frame]
		} else {
			clear(padded[:])
			if start < len(pcm) {
				copy(padded[:], pcm[start:])
			}
			input = padded[:]
		}
		packet := make([]byte, 1276)
		n, err := enc.Encode(input, packet)
		if err != nil {
			return nil, err
		}
		packets[i] = packet[:n]
	}
	return Ogg(packets, len(pcm)/2, preSkip)
}
