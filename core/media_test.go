package core

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
)

func TestMediaDuration(t *testing.T) {
	for _, tc := range []struct {
		value any
		ms    int64
	}{
		{0, 0}, {1, 1000}, {json.Number("1.25"), 1250}, {0.001, 1}, {2147483.647, 2147483647},
	} {
		if got, ok := MediaDurationMS(tc.value, 2147483647); !ok || got != tc.ms {
			t.Fatal(tc, got)
		}
	}
	for _, bad := range []any{nil, math.NaN(), math.Inf(1), -1, 0.0001, 86400.001, "1.25", []int{1}} {
		if _, ok := MediaDurationMS(bad, 86400000); ok {
			t.Fatal("accepted invalid duration")
		}
	}
}

func TestUploadBoundaries(t *testing.T) {
	if b, e := DecodeUpload("YWJj"); e != nil || string(b) != "abc" {
		t.Fatal(e)
	}
	for _, bad := range []string{"", "A", "//==", "*bad"} {
		if _, err := DecodeUpload(bad); !errors.Is(err, ErrInvalidMedia) {
			t.Fatal("malformed data accepted")
		}
	}
	if _, err := DecodeUpload(strings.Repeat("A", MediaLimit/3*4+1)); !errors.Is(err, ErrMediaTooLarge) {
		t.Fatal("oversized input")
	}
}
