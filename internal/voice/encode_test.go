package voice

import (
	"bytes"
	"encoding/binary"
	"math"
	"os/exec"
	"testing"
)

func TestEncodeRealOpus(t *testing.T) {
	for _, input := range [][]byte{nil, {1}, make([]byte, 90*96000+2)} {
		if _, e := Encode(input); e == nil {
			t.Fatal("invalid input accepted")
		}
	}
	pcm := make([]byte, 2*48233)
	for i := 0; i < len(pcm)/2; i++ {
		v := math.Sin(2 * math.Pi * 440 * float64(i) / 48000)
		binary.LittleEndian.PutUint16(pcm[2*i:], uint16(int16(15000*v)))
	}
	data, err := Encode(pcm)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(data, []byte("OggS")) || !bytes.Contains(data, []byte("OpusHead")) {
		t.Fatal("not Ogg Opus")
	}
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("no ffmpeg")
	}
	cmd := exec.Command("ffmpeg", "-v", "error", "-i", "pipe:0", "-f", "s16le", "-ac", "1", "-ar", "48000", "pipe:1")
	cmd.Stdin = bytes.NewReader(data)
	raw, err := cmd.Output()
	if err != nil || len(raw) != len(pcm) {
		t.Fatalf("ffmpeg %v decoded %d expected %d", err, len(raw), len(pcm))
	}
	var xy, xx, yy float64
	for i := 0; i < len(raw); i += 2 {
		x, y := float64(int16(binary.LittleEndian.Uint16(pcm[i:]))), float64(int16(binary.LittleEndian.Uint16(raw[i:])))
		xy += x * y
		xx += x * x
		yy += y * y
	}
	corr := xy / math.Sqrt(xx*yy)
	if math.IsNaN(corr) || corr < 0.85 {
		t.Fatalf("decoded tone correlation %f", corr)
	}
	t.Logf("decoded %d samples, tone correlation %.3f", len(raw)/2, corr)
}
