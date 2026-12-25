package maxlocal

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"github.com/vmihailenco/msgpack/v5"
)

func loginDecodeFixture(t *testing.T, profile []byte) []byte {
	t.Helper()
	var payload bytes.Buffer
	enc := msgpack.NewEncoder(&payload)
	encode := func(value any) {
		t.Helper()
		if err := enc.Encode(value); err != nil {
			t.Fatal(err)
		}
	}
	mapLen := func(size int) {
		t.Helper()
		if err := enc.EncodeMapLen(size); err != nil {
			t.Fatal(err)
		}
	}
	mapLen(4)
	encode("unrelated")
	mapLen(4)
	encode(nil)
	encode("nil key")
	encode(false)
	encode("boolean key")
	encode(0.125)
	encode("fractional key")
	encode("padding")
	encode(strings.Repeat("compressible", 40))
	encode("opaqueMetadata")
	payload.Write(wrappedValue(1, []byte{0xc1, 0xc1}))
	encode("token")
	encode("fixture-rotation")
	encode("profile")
	payload.Write(profile)
	return payload.Bytes()
}

func TestDecodeLoginWithOpaqueMetadata(t *testing.T) {
	profile, err := msgpack.Marshal(fields{"contact": fields{"id": int64(99)}})
	if err != nil {
		t.Fatal(err)
	}
	payload := loginDecodeFixture(t, profile)
	wrapped := wrappedValue(1, payload)
	zencoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer zencoder.Close()
	lz := make([]byte, lz4.CompressBlockBound(len(payload)))
	n, err := lz4.CompressBlock(wrapped, lz, nil)
	if err != nil || n <= 0 {
		t.Fatalf("compress LZ4 fixture: size=%d error=%v", n, err)
	}

	for _, opcode := range []uint16{19, 8} {
		for _, fixture := range []struct {
			name    string
			flags   byte
			payload []byte
		}{
			{"plain", 0, payload},
			{"wrapped", 0, wrapped},
			{"zstd", 255, zencoder.EncodeAll(payload, nil)},
			{"wrapped_lz4", 2, lz[:n]},
		} {
			t.Run(fmt.Sprintf("%d/%s", opcode, fixture.name), func(t *testing.T) {
				raw := loginFrameWithPayload(fixture.flags, fixture.payload)
				binary.BigEndian.PutUint16(raw[4:], opcode)
				f, err := decodeFrame(raw)
				if err != nil {
					t.Fatal(err)
				}
				gotID, err := profileID(f.body)
				if f.opcode != opcode || err != nil || gotID != "99" || f.body["token"] != "fixture-rotation" {
					t.Fatalf("invalid decoded login: opcode=%d profile ID=%q error=%v token=%v",
						f.opcode, gotID, err, f.body["token"])
				}
			})
		}
	}
}

func TestDecodeLoginRejectsMalformedProfile(t *testing.T) {
	profile, err := msgpack.Marshal(fields{"contact": fields{"id": int64(99)}})
	if err != nil {
		t.Fatal(err)
	}
	for _, opcode := range []uint16{19, 8} {
		for _, fixture := range []struct {
			name    string
			profile []byte
		}{
			{"malformed", wrappedValue(1, []byte{0xc1})},
			{"truncated", profile[:len(profile)-1]},
		} {
			t.Run(fmt.Sprintf("%d/%s", opcode, fixture.name), func(t *testing.T) {
				raw := loginFrameWithPayload(0, loginDecodeFixture(t, fixture.profile))
				binary.BigEndian.PutUint16(raw[4:], opcode)
				if _, err := decodeFrame(raw); err == nil {
					t.Fatal("accepted malformed mandatory profile")
				}
			})
		}
	}
}
