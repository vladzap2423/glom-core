package maxlocal

import (
	"bytes"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"github.com/vmihailenco/msgpack/v5"
)

func loginFrameWithPayload(flags byte, payload []byte) []byte {
	header := [10]byte{10, 1, 0, 1, 0, 19}
	binary.BigEndian.PutUint32(header[6:], uint32(len(payload)))
	header[6] = flags
	return append(header[:], payload...)
}

func wrappedValue(extID byte, payload []byte) []byte {
	header := [4]byte{0xc8, 0, 0, extID} // ext16
	binary.BigEndian.PutUint16(header[1:], uint16(len(payload)))
	return append(header[:], payload...)
}

func TestDecodeWrappedLoginResponse(t *testing.T) {
	profile, err := msgpack.Marshal(fields{"id": uint64(42)})
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte{0x83, 0xa7, 'p', 'r', 'o', 'f', 'i', 'l', 'e'}
	payload = append(payload, wrappedValue(1, profile)...)
	payload = append(payload, 0xa7, 'i', 'g', 'n', 'o', 'r', 'e', 'd')
	payload = append(payload, wrappedValue(9, []byte{0xc1})...)
	payload = append(payload, 0xa5, 'a', 'f', 't', 'e', 'r', 0x01)
	f, err := decodeFrame(loginFrameWithPayload(0, wrappedValue(1, payload)))
	if err != nil {
		t.Fatal(err)
	}
	if identifier(object(f.body["profile"])["id"]) != "42" ||
		f.body["ignored"] != nil || identifier(f.body["after"]) != "1" {
		t.Fatal(f.body)
	}
	for _, invalid := range [][]byte{
		wrappedValue(1, append(profile, 0xc0)),
		wrappedValue(1, profile)[:len(profile)+3],
		wrappedValue(1, []byte{0x90}),
	} {
		if _, err := decodeFrame(loginFrameWithPayload(0, invalid)); err == nil {
			t.Errorf("accepted invalid wrapped response %x", invalid)
		}
	}
}

func TestDecodeCompressedLoginBounds(t *testing.T) {
	for _, f := range [][]byte{
		loginFrameWithPayload(255, nil),
		loginFrameWithPayload(2, nil),
		loginFrameWithPayload(2, []byte{0}), // LZ4 block with no output
	} {
		got, err := decodeFrame(f)
		if err != nil || len(got.body) != 0 {
			t.Fatalf("empty response: body=%v error=%v", got.body, err)
		}
	}

	payload, err := msgpack.Marshal(fields{"data": strings.Repeat("x", maxDecoded)})
	if err != nil {
		t.Fatal(err)
	}
	compressed := make([]byte, lz4.CompressBlockBound(len(payload)))
	n, err := lz4.CompressBlock(payload, compressed, nil)
	if err != nil || n == 0 {
		t.Fatalf("LZ4 fixture: size=%d, error=%v", n, err)
	}
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	for _, f := range [][]byte{
		loginFrameWithPayload(2, compressed[:n]),
		loginFrameWithPayload(255, encoder.EncodeAll(payload, nil)),
	} {
		if _, err := decodeFrame(f); err == nil {
			t.Error("accepted a response over the decompression limit")
		}
	}
}

func TestDecodeLargeLoginCollections(t *testing.T) {
	const entries = 10001
	contacts := make([]int, entries)
	byID := make(map[int]int, entries)
	for i := range contacts {
		contacts[i] = i
		byID[i] = i
	}
	payload, err := msgpack.Marshal(fields{"contacts": contacts, "byID": byID})
	if err != nil {
		t.Fatal(err)
	}
	f, err := decodeFrame(loginFrameWithPayload(0, payload))
	if err != nil {
		t.Fatal(err)
	}
	if len(list(f.body["contacts"])) != entries || len(object(f.body["byID"])) != entries {
		t.Fatal("incomplete collections")
	}

	for _, collectionCode := range []byte{0xdd, 0xdf} { // array32, map32
		data := [5]byte{collectionCode}
		binary.BigEndian.PutUint32(data[1:], maxCollectionEntries+1)
		_, err := decodeValue(msgpack.NewDecoder(bytes.NewReader(data[:])), 0)
		if err == nil || !strings.HasPrefix(err.Error(), "Invalid MAX") {
			t.Fatalf("oversized collection: %v", err)
		}
	}
}
