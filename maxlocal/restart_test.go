package maxlocal

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
	"github.com/vladzap2423/pingvela-core/internal/transfer"
)

// Keep the production HTTP range implementation, SQLCipher journal and scratch
// files together. Only the HTTP transport and the account are synthetic.
type interruptedAsset struct {
	core.Provider
	http *http.Client
}

func (p interruptedAsset) Close() error                                { return nil }
func (p interruptedAsset) StreamOwner(context.Context) (string, error) { return "account", nil }
func (p interruptedAsset) StreamRevision(context.Context, fields) (string, error) {
	return "immutable", nil
}
func (p interruptedAsset) UploadStream(context.Context, fields, core.StreamFile, int64) (any, error) {
	return nil, errors.New("unexpected upload")
}
func (p interruptedAsset) DownloadStream(ctx context.Context, _ fields, dst core.StreamFile) error {
	return resumeAsset(ctx, p.http, testAsset, dst.(core.ResumeSink), "immutable")
}

func TestRangeWithReopenedJournal(t *testing.T) {
	const block = 1 << 20
	first := strings.Repeat("x", block)
	var calls atomic.Int32
	p := interruptedAsset{http: &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		switch calls.Add(1) {
		case 1:
			return assetResponse(200, `"one"`, "", first, block+3), nil
		case 2:
			if req.Header.Get("Range") != "bytes=1048576-" || req.Header.Get("If-Range") != `"one"` {
				return nil, errors.New("lost validator")
			}
			return assetResponse(206, `"one"`, "bytes 1048576-1048578/1048579", "abc", 3), nil
		}
		return nil, errors.New("unexpected retry")
	})}}
	dir := t.TempDir()
	scope := core.Scope{Source: "MAX", Slot: "test"}
	open := func() *transfer.Manager {
		m, e := transfer.NewPersistent(p, scope, dir, bytes.Repeat([]byte{7}, 32))
		if e != nil {
			t.Fatal(e)
		}
		return m
	}
	m := open()
	result, err := m.Call("downloadStart", fields{"key": scope.Key("10"), "id": "99"})
	if err != nil {
		t.Fatal(err)
	}
	id := result.(fields)["transferId"].(string)
	in := fields{"transferId": id}
	wait := func(state string) fields {
		t.Helper()
		end := time.Now().Add(5 * time.Second)
		for {
			r, e := m.Call("transferStatus", in)
			if e != nil {
				t.Fatal(e)
			}
			job := r.(fields)
			if job["state"] == state {
				return job
			}
			if job["state"] != "downloading" || time.Now().After(end) {
				t.Fatalf("expected %s, got %v", state, job["state"])
			}
			time.Sleep(time.Millisecond)
		}
	}
	if wait("paused")["bytes"] != int64(block) {
		t.Fatal("wrong committed count")
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	m = open()
	defer m.Close()
	if _, err = m.Call("transferResume", in); err != nil {
		t.Fatal(err)
	}
	wait("ready")
	b, err := m.ReadChunk(id, block-3)
	if err != nil || string(b) != "xxxabc" || calls.Load() != 2 {
		t.Fatal("incorrect joined bytes", err)
	}
}
