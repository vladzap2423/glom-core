package maxlocal

import (
	"bytes"
	"encoding/binary"
	"math"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"github.com/vmihailenco/msgpack/v5"
)

func TestDecodeLoginFrameWithMixedMapKeys(t *testing.T) {
	var payload bytes.Buffer
	encoder := msgpack.NewEncoder(&payload)
	encode := func(values ...any) {
		t.Helper()
		for _, value := range values {
			if err := encoder.Encode(value); err != nil {
				t.Fatal(err)
			}
		}
	}
	items := []struct {
		key  any
		want string
	}{
		{"", ""},
		{[]byte("binary"), "binary"},
		{[]byte{0xff}, "ff"},
		{int64(-123), "-123"},
		{uint64(math.MaxUint64), "18446744073709551615"},
		{float64(42), "42"},
	}
	// A login reply can contain nested maps keyed by account or chat ID.
	if err := encoder.EncodeMapLen(2); err != nil {
		t.Fatal(err)
	}
	encode("messages")
	if err := encoder.EncodeMapLen(len(items)); err != nil {
		t.Fatal(err)
	}
	for i, item := range items {
		encode(item.key, uint64(i+1))
	}
	// Exercise multi-megabyte responses without using captured account data.
	padding := strings.Repeat("x", maxDecoded-1024)
	encode("data", padding)
	zstdEncoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer zstdEncoder.Close()
	lz4Block := make([]byte, lz4.CompressBlockBound(payload.Len()))
	size, err := lz4.CompressBlock(payload.Bytes(), lz4Block, nil)
	if err != nil || size == 0 {
		t.Fatalf("LZ4 fixture: size=%d, error=%v", size, err)
	}
	for _, fixture := range []struct {
		name  string
		flag  byte
		bytes []byte
	}{
		{"raw", 0, payload.Bytes()},
		{"lz4", 1, lz4Block[:size]},
		{"zstd", 255, zstdEncoder.EncodeAll(payload.Bytes(), nil)},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			header := [10]byte{10, 1, 0, 1, 0, 19}
			binary.BigEndian.PutUint32(header[6:], uint32(len(fixture.bytes)))
			header[6] = fixture.flag
			f, err := decodeFrame(append(header[:], fixture.bytes...))
			if err != nil {
				t.Fatal(err)
			}
			messages := object(f.body["messages"])
			if len(messages) != len(items) || text(f.body["data"]) != padding {
				t.Fatal("incomplete login payload")
			}
			for i, item := range items {
				if got := messages[item.want]; got != uint64(i+1) {
					t.Errorf("key %q: got %v, want %d", item.want, got, i+1)
				}
			}
		})
	}
}

func TestDecodeMapKeyRejectsContainers(t *testing.T) {
	// Map with an array key. Reject the key type without decoding the array.
	data := []byte{0x81, 0x91, 0x00, 0x01}
	_, err := decodeMap(msgpack.NewDecoder(bytes.NewReader(data)), 0)
	if err == nil || err.Error() != "Invalid MAX map key" {
		t.Fatalf("got %v, want invalid map key", err)
	}
}
