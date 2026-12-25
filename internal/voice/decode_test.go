package voice

import (
	"bytes"
	"encoding/binary"
	"os/exec"
	"testing"
)

func TestDecodeWAVRoundTrip(t *testing.T) {
	silence := []byte{0xf8, 0xff, 0xfe}
	stream, err := Ogg([][]byte{silence, silence}, 1200, 312)
	if err != nil {
		t.Fatal(err)
	}
	wav, err := DecodeWAV(stream)
	if err != nil {
		t.Fatal(err)
	}
	if len(wav) != wavHeaderSize+2400 || string(wav[:4]) != "RIFF" ||
		binary.LittleEndian.Uint32(wav[4:]) != uint32(len(wav)-8) ||
		string(wav[8:16]) != "WAVEfmt " || binary.LittleEndian.Uint16(wav[20:]) != 1 ||
		binary.LittleEndian.Uint16(wav[22:]) != 1 ||
		binary.LittleEndian.Uint32(wav[24:]) != 48000 || binary.LittleEndian.Uint16(wav[34:]) != 16 ||
		string(wav[36:40]) != "data" || binary.LittleEndian.Uint32(wav[40:]) != 2400 {
		t.Fatalf("unexpected WAV header or length: %x (%d bytes)", wav[:44], len(wav))
	}

	for i := range stream {
		if _, err := DecodeWAV(stream[:i]); err == nil {
			t.Fatalf("accepted truncation at byte %d", i)
		}
	}
	damaged := bytes.Clone(stream)
	damaged[len(damaged)-1] ^= 1
	if _, err := DecodeWAV(damaged); err == nil {
		t.Fatal("accepted packet with incorrect checksum")
	}
	chained := append(bytes.Clone(stream), stream...)
	if _, err := DecodeWAV(chained); err == nil {
		t.Fatal("accepted chained stream")
	}
}

func TestDecodeWAVContinuedTags(t *testing.T) {
	head := []byte("OpusHead\x01\x01\x00\x00\x80\xbb\x00\x00\x00\x00\x00")
	tags := binary.LittleEndian.AppendUint32([]byte("OpusTags"), 256)
	tags = append(tags, bytes.Repeat([]byte{'a'}, 256)...)
	tags = binary.LittleEndian.AppendUint32(tags, 0)

	// A continuation begins with a 255-byte segment and no completed packet.
	stream := appendPage(nil, head, 2, 0, 42, 0)
	page := appendPage(nil, tags[:255], 0, ^uint64(0), 42, 1)
	page[26] = 1
	copy(page[28:], page[29:])
	page = page[:len(page)-1]
	clear(page[22:26])
	binary.LittleEndian.PutUint32(page[22:], oggCRC(page))
	stream = append(stream, page...)
	stream = appendPage(stream, tags[255:], 1, 0, 42, 2)
	stream = appendPage(stream, []byte{0xf8, 0xff, 0xfe}, 4, 960, 42, 3)

	wav, err := DecodeWAV(stream)
	if err != nil || len(wav) != 44+1920 {
		t.Fatalf("decode continued tags: %d bytes, %v", len(wav), err)
	}
}

func TestDecodeWAVFFmpeg(t *testing.T) {
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg is unavailable")
	}
	stream, err := exec.Command(ffmpeg, "-v", "error", "-f", "lavfi", "-i",
		"sine=frequency=440:sample_rate=48000:duration=1.231", "-ac", "2",
		"-c:a", "libopus", "-frame_duration", "60", "-page_duration", "400000",
		"-f", "ogg", "pipe:1").Output()
	if err != nil {
		t.Fatal(err)
	}
	wav, err := DecodeWAV(stream)
	if err != nil {
		t.Fatal(err)
	}
	pcm := wav[44:]
	if len(pcm) != 59088*2 {
		t.Fatalf("decoded %d samples, want 59088", len(pcm)/2)
	}
	var peak int
	for i := 0; i < len(pcm); i += 2 {
		sample := int(int16(binary.LittleEndian.Uint16(pcm[i:])))
		peak = max(peak, sample, -sample)
	}
	if peak < 500 {
		t.Fatalf("unexpected signal peak %d", peak)
	}
}

func TestVoiceOffsetWithoutEOS(t *testing.T) {
	stream, err := Ogg([][]byte{{0xf8, 0xff, 0xfe}}, 648, 312)
	if err != nil {
		t.Fatal(err)
	}
	start := len(stream) - pageSize(3)
	page := stream[start:]
	page[5] = 0
	binary.LittleEndian.PutUint64(page[6:], 190392)
	clear(page[22:26])
	binary.LittleEndian.PutUint32(page[22:], oggCRC(page))
	wav, err := DecodeWAV(stream)
	if err != nil || len(wav) != 44+648*2 {
		t.Fatalf("offset voice: %v, %d", err, len(wav))
	}
	if _, err = DecodeWAV(stream[:len(stream)-1]); err == nil {
		t.Fatal("truncated voice accepted")
	}
	page[28] ^= 1
	if _, err = DecodeWAV(stream); err == nil {
		t.Fatal("corrupt voice accepted")
	}
}
