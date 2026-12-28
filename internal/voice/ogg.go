package voice

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
)

const opusFrameSamples = 960 // 20 ms at the Ogg Opus granule rate of 48 kHz.

// Ogg wraps one stream of 20 ms mono Opus packets. samples counts the
// original 48 kHz PCM samples, excluding encoder delay and final padding.
func Ogg(packets [][]byte, samples int, preSkip int) ([]byte, error) {
	if len(packets) == 0 || samples <= 0 || preSkip < 0 || preSkip > 65535 {
		return nil, errors.New("invalid Ogg Opus stream length")
	}

	// Bound arithmetic before calculating positions or growing the output.
	maxInt := int(^uint(0) >> 1)
	if len(packets) > maxInt/opusFrameSamples || samples > maxInt-preSkip {
		return nil, errors.New("Ogg Opus stream is too long")
	}
	end := samples + preSkip
	if end <= (len(packets)-1)*opusFrameSamples || end > len(packets)*opusFrameSamples {
		return nil, errors.New("invalid Ogg Opus end granule")
	}

	head := []byte("OpusHead\x01\x01\x00\x00\x80\xbb\x00\x00\x00\x00\x00")
	binary.LittleEndian.PutUint16(head[10:], uint16(preSkip))
	tags := []byte("OpusTags\x08\x00\x00\x00Glom SDK\x00\x00\x00\x00")

	size := pageSize(len(head)) + pageSize(len(tags))
	for _, packet := range packets {
		// Each page holds one complete packet. A length divisible by 255
		// requires an extra zero-length lacing value to terminate it.
		if len(packet) == 0 || len(packet) >= 255*255 || size > maxInt-pageSize(len(packet)) {
			return nil, errors.New("invalid Ogg Opus packet size")
		}
		size += pageSize(len(packet))
	}
	var streamID [4]byte
	if _, err := rand.Read(streamID[:]); err != nil {
		return nil, err
	}
	serial := binary.LittleEndian.Uint32(streamID[:])
	stream := make([]byte, 0, size)
	stream = appendPage(stream, head, 0x02, 0, serial, 0)
	stream = appendPage(stream, tags, 0, 0, serial, 1)
	for i, packet := range packets {
		granule := (i + 1) * opusFrameSamples
		var flags byte
		if i == len(packets)-1 {
			granule, flags = end, 0x04
		}
		stream = appendPage(stream, packet, flags, uint64(granule), serial, uint32(i)+2)
	}
	return stream, nil
}

func pageSize(packetLen int) int {
	return 27 + packetLen/255 + 1 + packetLen
}

func appendPage(stream, packet []byte, flags byte, granule uint64, serial, sequence uint32) []byte {
	start := len(stream)
	stream = append(stream, "OggS"...)
	stream = append(stream, 0, flags)
	stream = binary.LittleEndian.AppendUint64(stream, granule)
	stream = binary.LittleEndian.AppendUint32(stream, serial)
	stream = binary.LittleEndian.AppendUint32(stream, sequence)
	stream = append(stream, 0, 0, 0, 0)
	stream = append(stream, byte(len(packet)/255+1))
	for remaining := len(packet); remaining >= 255; remaining -= 255 {
		stream = append(stream, 255)
	}
	stream = append(stream, byte(len(packet)%255))
	stream = append(stream, packet...)
	page := stream[start:]
	binary.LittleEndian.PutUint32(page[22:], oggCRC(page))
	return stream
}

func oggCRC(page []byte) uint32 {
	var crc uint32
	for _, b := range page {
		crc ^= uint32(b) << 24
		for range 8 {
			if crc&0x80000000 != 0 {
				crc = crc<<1 ^ 0x04c11db7
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}
