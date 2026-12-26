package maxlocal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/vladzap2423/pingvela-core/core"
)

type resumeFixture struct {
	streamFixture
	offset int64
	tag    string
	saves  []int64
	cancel context.CancelFunc
}

func (f *resumeFixture) Prefix() (int64, string) { return f.offset, f.tag }

func (f *resumeFixture) Checkpoint(tag string) error {
	n, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	f.offset, f.tag = n, tag
	f.saves = append(f.saves, n)
	if f.cancel != nil {
		f.cancel()
	}
	return nil
}

func (f *resumeFixture) ResetPrefix() error {
	if err := f.Truncate(0); err != nil {
		return err
	}
	f.offset, f.tag = 0, ""
	_, err := f.Seek(0, io.SeekStart)
	return err
}

func assetResponse(status int, tag, cr, data string, size int64) *http.Response {
	h := make(http.Header)
	h.Set("ETag", tag)
	if cr != "" {
		h.Set("Content-Range", cr)
	}
	return &http.Response{StatusCode: status, Header: h, ContentLength: size, Body: io.NopCloser(strings.NewReader(data))}
}

const testAsset = "https://cdn.max.ru/media?private=value"

func TestResumeAssetAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dst := &resumeFixture{streamFixture: openStreamFixture(t), cancel: cancel}
	key := resumeKey("account", mediaReference{chat: 1, mid: 2, descriptor: []byte(testAsset)})
	const step = 1 << 20
	body := strings.Repeat("a", step) + "end"
	calls := 0
	client := &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.Header.Get("Accept-Encoding") != "identity" {
			t.Fatal("encoded request")
		}
		if calls == 1 {
			return assetResponse(200, `"v:1"`, "", body, int64(len(body))), nil
		}
		if calls != 2 || req.Header.Get("Range") != "bytes=1048576-" || req.Header.Get("If-Range") != `"v:1"` {
			t.Fatal("wrong resume request")
		}
		return assetResponse(206, `"v:1"`, "bytes 1048576-1048578/1048579", "end", 3), nil
	})}
	if err := resumeAsset(ctx, client, testAsset, dst, key); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if dst.offset != step || strings.Contains(dst.tag, "private") {
		t.Fatal("invalid saved checkpoint")
	}
	if err := resumeAsset(context.Background(), client, testAsset, dst, key); err != nil {
		t.Fatal(err)
	}
	assertAsset(t, dst, body)
}

func assertAsset(t *testing.T, dst *resumeFixture, want string) {
	t.Helper()
	if _, err := dst.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(dst)
	if err != nil || string(data) != want {
		t.Fatal("incorrect resumed content")
	}
}

func TestResumeAssetRejectsStalePrefix(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		tag, cr string
	}{
		{"replaced", 200, `"new"`, ""},
		{"offset", 206, `"old"`, "bytes 1-5/6"},
		{"total", 206, `"old"`, "bytes 3-6/7"},
		{"changed", 206, `"new"`, "bytes 3-5/6"},
		{"weak", 206, `W/"old"`, "bytes 3-5/6"},
		{"unbounded", 206, `"old"`, fmt.Sprintf("bytes 3-%d/%d", core.StreamLimit, core.StreamLimit+1)},
		{"stale", 416, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := &resumeFixture{streamFixture: openStreamFixture(t)}
			calls := 0
			client := &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
				calls++
				switch calls {
				case 1:
					return assetResponse(200, `"old"`, "", "abc", 6), nil
				case 2:
					if req.Header.Get("Range") != "bytes=3-" {
						t.Fatal("lost partial checkpoint")
					}
					return assetResponse(tc.status, tc.tag, tc.cr, "xyz", 3), nil
				case 3:
					if tc.status == 200 || req.Header.Get("Range") != "" || req.Header.Get("If-Range") != "" {
						t.Fatal("wrong fallback")
					}
					return assetResponse(200, `"new"`, "", "xyz", 3), nil
				default:
					t.Fatal("repeated fallback")
					return nil, nil
				}
			})}
			if err := resumeAsset(context.Background(), client, testAsset, dst, "key"); err == nil {
				t.Fatal("accepted short body")
			}
			if err := resumeAsset(context.Background(), client, testAsset, dst, "key"); err != nil {
				t.Fatal(err)
			}
			assertAsset(t, dst, "xyz")
		})
	}
}

func TestResumeAssetRequiresMatchingDescriptorAndStrongValidator(t *testing.T) {
	for _, tag := range []string{`W/"v"`, "", `"v"`, "\"x\r\n\""} {
		dst := &resumeFixture{streamFixture: openStreamFixture(t)}
		calls := 0
		client := &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
			calls++
			if req.Header.Get("Range") != "" || req.Header.Get("If-Range") != "" {
				t.Fatal("unsafe range")
			}
			if calls == 1 {
				return assetResponse(200, tag, "", "abc", 6), nil
			}
			return assetResponse(200, "", "", "new", 3), nil
		})}
		if err := resumeAsset(context.Background(), client, testAsset, dst, "key"); err == nil || (dst.offset != 0) != (tag == `"v"`) {
			t.Fatal("unexpected checkpoint")
		}
		if err := resumeAsset(context.Background(), client, testAsset, dst, "changed"); err != nil {
			t.Fatal(err)
		}
		assertAsset(t, dst, "new")
	}
}
