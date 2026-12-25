package voice

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"math/bits"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestOggPages(t *testing.T) {
	packet := bytes.Repeat([]byte{0x42}, 255)
	stream, err := Ogg([][]byte{packet, {0xf8, 0xff, 0xfe}}, 1200, 312)
	if err != nil {
		t.Fatal(err)
	}
	serial := binary.LittleEndian.Uint32(stream[14:])
	for i, want := range []struct {
		flags byte
		pos   uint64
		lace  []byte
	}{
		{2, 0, []byte{19}},
		{0, 0, []byte{24}},
		{0, 960, []byte{255, 0}},
		{4, 1512, []byte{3}},
	} {
		lace := stream[27 : 27+int(stream[26])]
		if !bytes.Equal(lace, want.lace) {
			t.Fatalf("page %d lacing = %v, want %v", i, lace, want.lace)
		}
		size := 27 + len(lace)
		for _, segment := range lace {
			size += int(segment)
		}
		page := stream[:size]
		if string(page[:4]) != "OggS" || page[4] != 0 || page[5] != want.flags ||
			binary.LittleEndian.Uint64(page[6:]) != want.pos ||
			binary.LittleEndian.Uint32(page[14:]) != serial ||
			binary.LittleEndian.Uint32(page[18:]) != uint32(i) {
			t.Fatalf("page %d has unexpected header: %x", i, page[:27])
		}
		body := page[27+len(lace):]
		switch i {
		case 0:
			if string(body[:8]) != "OpusHead" || body[8] != 1 || body[9] != 1 ||
				binary.LittleEndian.Uint16(body[10:]) != 312 || binary.LittleEndian.Uint32(body[12:]) != 48000 {
				t.Fatalf("bad OpusHead: %x", body)
			}
		case 1:
			if string(body[:8]) != "OpusTags" {
				t.Fatalf("bad OpusTags: %x", body)
			}
		case 2:
			if !bytes.Equal(body, packet) {
				t.Fatal("packet payload changed")
			}
		}

		gotCRC := binary.LittleEndian.Uint32(page[22:])
		reflected := make([]byte, len(page))
		for j, b := range page {
			if j < 22 || j > 25 {
				reflected[j] = bits.Reverse8(b)
			}
		}
		// Ogg uses the same polynomial as IEEE CRC32, without reflection
		// or initial/final XOR. Reverse bits and undo both complements.
		table := crc32.IEEETable
		wantCRC := bits.Reverse32(^crc32.Update(^uint32(0), table, reflected))
		if gotCRC != wantCRC {
			t.Fatalf("page %d CRC = %08x, want %08x", i, gotCRC, wantCRC)
		}
		stream = stream[size:]
	}
	if len(stream) != 0 {
		t.Fatalf("%d unexpected trailing bytes", len(stream))
	}
}

func TestOggRejectsInvalidLengths(t *testing.T) {
	valid := [][]byte{{1}}
	for _, tc := range []struct {
		packets [][]byte
		samples int
		skip    int
	}{
		{nil, 1, 0},
		{valid, 0, 0},
		{valid, 1, -1},
		{valid, 1, 65536},
		{valid, 960, 1},
		{[][]byte{{1}, {2}}, 959, 0},
		{[][]byte{nil}, 1, 0},
		{[][]byte{make([]byte, 255*255)}, 1, 0},
	} {
		if _, err := Ogg(tc.packets, tc.samples, tc.skip); err == nil {
			t.Errorf("accepted packets=%d samples=%d preSkip=%d", len(tc.packets), tc.samples, tc.skip)
		}
	}
}

func TestOggFFprobe(t *testing.T) {
	ffprobe, err := exec.LookPath("ffprobe")
	if err != nil {
		t.Skip("ffprobe is unavailable")
	}
	silence := []byte{0xf8, 0xff, 0xfe}
	stream, err := Ogg([][]byte{silence, silence}, 1200, 312)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "voice.ogg")
	if err := os.WriteFile(path, stream, 0600); err != nil {
		t.Fatal(err)
	}
	raw, err := exec.Command(ffprobe, "-v", "error", "-show_entries",
		"stream=codec_name,sample_rate,channels,duration_ts", "-of", "json", path).CombinedOutput()
	if err != nil {
		t.Fatalf("ffprobe: %v: %s", err, raw)
	}
	var result struct {
		Streams []struct {
			Codec    string `json:"codec_name"`
			Rate     string `json:"sample_rate"`
			Channels int    `json:"channels"`
			Duration int    `json:"duration_ts"`
		}
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Streams) != 1 || result.Streams[0].Codec != "opus" ||
		result.Streams[0].Rate != "48000" || result.Streams[0].Channels != 1 ||
		result.Streams[0].Duration != 1512 {
		t.Fatalf("unexpected stream: %s", raw)
	}
}
