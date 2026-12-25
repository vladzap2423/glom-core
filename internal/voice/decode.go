package voice

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/pion/opus"
)

const (
	wavRate          = 48000
	wavHeaderSize    = 44
	maxVoiceSamples  = 180 * wavRate
	maxPacketSamples = 120 * wavRate / 1000
	maxOggBytes      = 32 << 20
	maxTagBytes      = 1 << 20
	maxAudioPacket   = 64 << 10
)

var invalidVoice = errors.New("invalid or unsupported Ogg Opus voice stream")

// DecodeWAV decodes a single Ogg Opus stream into mono 48 kHz PCM16 WAV.
// It applies the Opus pre-skip, output gain, and final granule trimming.
func DecodeWAV(ogg []byte) ([]byte, error) {
	if len(ogg) < 27 || len(ogg) > maxOggBytes {
		return nil, invalidVoice
	}
	decoder, err := opus.NewDecoderWithOutput(wavRate, 1)
	if err != nil {
		return nil, err
	}
	d := voiceDecoder{decoder: decoder, wav: make([]byte, wavHeaderSize), gain: 1}
	var checksumPage [27 + 255 + 255*255]byte
	var serial, sequence uint32
	for len(ogg) >= 27 {
		flags, segments := ogg[5], int(ogg[26])
		headerSize := 27 + segments
		if string(ogg[:4]) != "OggS" || ogg[4] != 0 || flags&^byte(7) != 0 ||
			segments == 0 || headerSize > len(ogg) {
			return nil, invalidVoice
		}
		pageSerial := binary.LittleEndian.Uint32(ogg[14:])
		if sequence == 0 {
			serial = pageSerial
			if flags != 2 {
				return nil, invalidVoice
			}
		} else if flags&2 != 0 {
			return nil, invalidVoice
		}
		if pageSerial != serial || binary.LittleEndian.Uint32(ogg[18:]) != sequence ||
			(flags&1 != 0) != (len(d.packet) != 0) {
			return nil, invalidVoice
		}
		lacing := ogg[27:headerSize]
		pageSize := headerSize
		for _, size := range lacing {
			pageSize += int(size)
		}
		if pageSize > len(ogg) {
			return nil, invalidVoice
		}
		page := checksumPage[:pageSize]
		copy(page, ogg[:pageSize])
		clear(page[22:26])
		if oggCRC(page) != binary.LittleEndian.Uint32(ogg[22:]) {
			return nil, invalidVoice
		}

		decodedBefore := d.decoded
		body := ogg[headerSize:pageSize]
		for _, size := range lacing {
			if err := d.segment(body[:int(size)], size < 255); err != nil {
				return nil, err
			}
			body = body[int(size):]
		}

		granule := binary.LittleEndian.Uint64(ogg[6:])
		ogg = ogg[pageSize:]
		if sequence == 0 && (d.headers != 1 || len(d.packet) != 0 || granule != 0) {
			return nil, invalidVoice
		}
		sequence++

		// Some WhatsApp voice notes end at a complete, checksummed audio
		// page without the EOS bit. Their first granule includes an offset.
		// Never synthesize missing packets or extend the decoded duration.
		implicitEnd := len(ogg) == 0 && flags&4 == 0 && decodedBefore == 0 &&
			d.decoded > 0 && len(d.packet) == 0 && granule > uint64(d.decoded) && granule <= math.MaxInt64
		if implicitEnd {
			d.origin = granule - uint64(d.decoded)
		}
		if flags&4 != 0 || implicitEnd {
			if len(ogg) != 0 || len(d.packet) != 0 || d.headers != 2 ||
				d.decoded == decodedBefore || granule > uint64(d.decoded)+d.origin ||
				granule < uint64(decodedBefore)+d.origin {
				return nil, invalidVoice
			}
			samples := int(granule-d.origin) - d.skip
			if samples <= 0 || samples > maxVoiceSamples {
				return nil, invalidVoice
			}
			wav := d.wav[:wavHeaderSize+2*samples]
			writeWAVHeader(wav)
			return wav, nil
		}

		if d.decoded > decodedBefore {
			if !d.hasOrigin && granule >= uint64(d.decoded) && granule <= math.MaxInt64 {
				d.origin, d.hasOrigin = granule-uint64(d.decoded), true
			}
			if granule != uint64(d.decoded)+d.origin {
				return nil, invalidVoice
			}
		}
	}
	return nil, invalidVoice
}

type voiceDecoder struct {
	decoder   opus.Decoder
	pcm       [maxPacketSamples]int16
	packet    []byte
	wav       []byte
	gain      float64
	origin    uint64
	hasOrigin bool
	headers   int
	skip      int
	decoded   int
}

func (d *voiceDecoder) segment(data []byte, complete bool) error {
	limit := maxAudioPacket
	if d.headers == 1 {
		limit = maxTagBytes
	}
	if len(d.packet)+len(data) > limit {
		return invalidVoice
	}

	packet := data
	if len(d.packet) != 0 || !complete {
		d.packet = append(d.packet, data...)
		if !complete {
			return nil
		}
		packet = d.packet
		d.packet = d.packet[:0]
	}
	switch d.headers {
	case 0:
		if len(packet) != 19 || string(packet[:8]) != "OpusHead" || packet[8] != 1 ||
			(packet[9] != 1 && packet[9] != 2) || packet[18] != 0 {
			return invalidVoice
		}
		d.skip = int(binary.LittleEndian.Uint16(packet[10:]))
		gain := int16(binary.LittleEndian.Uint16(packet[16:]))
		d.gain = math.Pow(10, float64(gain)/(20*256))
		d.headers++
		return nil
	case 1:
		if len(packet) < 16 || string(packet[:8]) != "OpusTags" ||
			binary.LittleEndian.Uint32(packet[8:]) > uint32(len(packet)-16) {
			return invalidVoice
		}
		d.headers++
		return nil
	}

	if len(packet) == 0 {
		return invalidVoice
	}
	count, err := decodeOpusPacket(&d.decoder, packet, d.pcm[:])
	if err != nil || count <= 0 || count > len(d.pcm) ||
		d.decoded+count > maxVoiceSamples+d.skip+maxPacketSamples {
		return invalidVoice
	}
	from := max(0, d.skip-d.decoded)
	for _, sample := range d.pcm[min(from, count):count] {
		adjusted := int16(max(-32768, min(32767, math.Round(float64(sample)*d.gain))))
		d.wav = binary.LittleEndian.AppendUint16(d.wav, uint16(adjusted))
	}
	d.decoded += count
	return nil
}

func decodeOpusPacket(decoder *opus.Decoder, packet []byte, pcm []int16) (count int, err error) {
	// Treat any decoder invariant failure on an untrusted packet as bad input.
	defer func() {
		if recover() != nil {
			count, err = 0, invalidVoice
		}
	}()
	return decoder.DecodeToInt16(packet, pcm)
}

func writeWAVHeader(wav []byte) {
	copy(wav, "RIFF")
	binary.LittleEndian.PutUint32(wav[4:], uint32(len(wav)-8))
	copy(wav[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(wav[16:], 16)
	binary.LittleEndian.PutUint16(wav[20:], 1) // PCM
	binary.LittleEndian.PutUint16(wav[22:], 1) // mono
	binary.LittleEndian.PutUint32(wav[24:], wavRate)
	binary.LittleEndian.PutUint32(wav[28:], wavRate*2)
	binary.LittleEndian.PutUint16(wav[32:], 2)
	binary.LittleEndian.PutUint16(wav[34:], 16)
	copy(wav[36:], "data")
	binary.LittleEndian.PutUint32(wav[40:], uint32(len(wav)-wavHeaderSize))
}
