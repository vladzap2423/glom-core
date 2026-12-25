package maxlocal

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/vladzap2423/pingvela-core/core"
)

type streamFixture struct{ *os.File }

func (f streamFixture) NewTemp(int64) (core.StreamFile, error) {
	return nil, errors.New("unexpected nested scratch file")
}

func openStreamFixture(t *testing.T) streamFixture {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "scratch")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	return streamFixture{f}
}

func checkStreamDownload(t *testing.T, c *Client, in fields) {
	t.Helper()
	dst := openStreamFixture(t)
	if err := c.DownloadStream(context.Background(), in, dst); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 5)
	if _, err := dst.ReadAt(data, 0); err != nil || string(data) != "photo" {
		t.Fatal("wrong streamed data")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.mu.Lock()
	old := c.mediaHTTP
	c.mediaHTTP = &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		cancel()
		<-req.Context().Done()
		return nil, req.Context().Err()
	})}
	c.mu.Unlock()
	defer func() { c.mu.Lock(); c.mediaHTTP = old; c.mu.Unlock() }()
	if err := c.DownloadStream(ctx, in, dst); !errors.Is(err, context.Canceled) {
		t.Fatalf("download cancel %v", err)
	}
	if st, err := dst.Stat(); err != nil || st.Size() != 0 {
		t.Fatal("canceled download retained data")
	}
	if _, err := c.UploadStream(ctx, fields{"key": in["key"], "name": "demo.bin"}, dst, 5); !errors.Is(err, context.Canceled) {
		t.Fatalf("upload cancel %v", err)
	}
}

func TestBoundedMediaResponse(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		size int64
		want error
	}{
		{"abcd", -1, nil}, {"abcde", -1, core.ErrMediaTooLarge}, {"abc", 5, core.ErrMediaTooLarge}, {"", -1, core.ErrInvalidMedia},
	} {
		client := &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(tc.raw)), ContentLength: tc.size}, nil
		})}
		var dst bytes.Buffer
		err := transferAsset(context.Background(), client, http.MethodGet, "https://cdn.max.ru/download", nil, 0, nil, &dst, 4)
		if !errors.Is(err, tc.want) || dst.Len() > 4 {
			t.Fatalf("bounded copy %d %v", dst.Len(), err)
		}
	}
}

func TestStreamCancellationDuringUpload(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := &Client{ctx: context.Background(), w: &wire{}}
	c.mediaHTTP = &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		if req.ContentLength != core.StreamLimit {
			t.Fatal("missing upload length")
		}
		if _, err := io.CopyN(io.Discard, req.Body, 64); err != nil {
			t.Fatal(err)
		}
		cancel()
		<-req.Context().Done()
		return nil, req.Context().Err()
	})}
	c.mu.Lock()
	defer c.mu.Unlock()
	_, err := c.postMedia(ctx, "https://cdn.max.ru/upload", io.LimitReader(strings.NewReader(strings.Repeat("a", 64)), core.StreamLimit), core.StreamLimit, nil, attachmentID{c.w, "fileId", 22})
	if !errors.Is(err, context.Canceled) || len(c.confirmations) != 0 {
		t.Fatalf("upload cancellation %v", err)
	}
}

// Sparse data makes a full-file read observable without allocating a fixture.
type sparseUpload struct {
	largest int
	sent    int64
}

func (s *sparseUpload) ReadAt(p []byte, off int64) (int, error) {
	if len(p) > core.ChunkSize {
		return 0, errors.New("unbounded upload read")
	}
	if off != s.sent {
		return 0, errors.New("not sequential")
	}
	s.largest = max(s.largest, len(p))
	s.sent += int64(len(p))
	clear(p)
	return len(p), nil
}

func TestLargeMAXMediaUsesBoundedReads(t *testing.T) {
	src := &sparseUpload{}
	body := uploadSource{reader: src, size: core.MediaLimit + 1}
	client := &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		if src.sent != 0 || req.ContentLength != body.size {
			t.Fatal("body materialized before HTTP")
		}
		n, err := io.Copy(io.Discard, req.Body)
		if err != nil || n != body.size {
			t.Fatalf("wrong upload length %d %v", n, err)
		}
		return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
	})}
	if err := transferAsset(context.Background(), client, http.MethodPost, "https://cdn.max.ru/upload", body.body(), body.size, nil, io.Discard, 1<<20); err != nil {
		t.Fatal(err)
	}
	if src.sent != body.size || src.largest == 0 {
		t.Fatal("upload did not stream")
	}
}
