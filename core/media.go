package core

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
)

const MediaLimit = 24 << 20

var ErrMediaTooLarge = errors.New("TOO_LARGE")
var ErrInvalidMedia = errors.New("INVALID_MEDIA")

// DecodeUpload checks the wire size before allocating the decoded buffer.
// Do not include the file data or a decoder's diagnostics in bridge errors.
func DecodeUpload(encoded string) ([]byte, error) {
	if len(encoded) > base64.StdEncoding.EncodedLen(MediaLimit) {
		return nil, ErrMediaTooLarge
	}
	b, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil || len(b) == 0 {
		return nil, ErrInvalidMedia
	}
	if len(b) > MediaLimit {
		return nil, ErrMediaTooLarge
	}
	return b, nil
}

// MediaDurationMS converts SDK seconds to whole milliseconds. Services with
// whole-second fields round at the transport boundary, never in the recorder.
func MediaDurationMS(value any, maxMS int64) (int64, bool) {
	var seconds float64
	switch v := value.(type) {
	case int:
		seconds = float64(v)
	case int64:
		seconds = float64(v)
	case float64:
		seconds = v
	case json.Number:
		var err error
		seconds, err = v.Float64()
		if err != nil {
			return 0, false
		}
	default:
		return 0, false
	}
	if !(seconds == 0 || seconds >= 0.001 && seconds <= float64(maxMS)/1000) {
		return 0, false
	}
	return int64(math.Round(seconds * 1000)), true
}

// OggOpusHeader checks the start of the first packet, not an arbitrary
// occurrence of OpusHead in the payload. This is not an audio decoder.
func OggOpusHeader(b []byte) bool {
	if len(b) < 28 || string(b[:4]) != "OggS" || b[4] != 0 || b[5]&3 != 2 || b[26] == 0 {
		return false
	}
	start := 27 + int(b[26])
	if len(b) < start+19 || b[27] < 19 {
		return false
	}
	size := 0
	for _, n := range b[27:start] {
		size += int(n)
	}
	return size <= len(b)-start && string(b[start:start+8]) == "OpusHead" && b[start+8] == 1 && b[start+9] != 0
}
