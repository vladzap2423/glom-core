package transfer

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"os"
	"testing"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
)

const largeSize = (25 << 20) + 79

type streamFake struct {
	unconfirmed bool
	uploadBytes int64
	block       bool
}

func (f *streamFake) Call(string, map[string]any) (any, error)           { return nil, nil }
func (f *streamFake) Watch(context.Context, map[string]any) (any, error) { return nil, nil }
func (f *streamFake) Close() error                                       { return nil }
func (f *streamFake) UploadStream(ctx context.Context, _ map[string]any, r core.StreamFile, size int64) (any, error) {
	if f.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	buf := make([]byte, core.ChunkSize)
	var n int64
	for {
		k, err := r.Read(buf)
		n += int64(k)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	f.uploadBytes = n
	if n != size {
		return nil, errors.New("size mismatch")
	}
	if f.unconfirmed {
		return fields{"ok": true}, nil
	}
	return fields{"receipt": "accepted", "id": "42"}, nil
}
func (f *streamFake) DownloadStream(ctx context.Context, _ map[string]any, w core.StreamFile) error {
	buf := make([]byte, core.ChunkSize)
	for i := range buf {
		buf[i] = byte(i*31 + 9)
	}
	for written := int64(0); written < largeSize; {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := min(int64(len(buf)), (largeSize)-written)
		if _, err := w.Write(buf[:n]); err != nil {
			return err
		}
		written += n
	}
	return nil
}
func testManager(t *testing.T, p *streamFake) *Manager {
	t.Helper()
	m, err := New(p, core.Scope{Source: "test", Slot: "one"}, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return m
}
func call(t *testing.T, m *Manager, op string, in fields) fields {
	t.Helper()
	v, err := m.Call(op, in)
	if err != nil {
		t.Fatalf("%s: %v", op, err)
	}
	return v.(fields)
}

func TestUploadDownloadBoundedChunks(t *testing.T) {
	p := &streamFake{}
	m := testManager(t, p)
	defer m.Close()
	key := m.scope.Key("chat")
	up := call(t, m, "uploadStart", fields{"key": key, "name": "large.bin", "size": int64(largeSize)})
	uid := up["transferId"].(string)
	chunk := make([]byte, core.ChunkSize)
	for i := range chunk {
		chunk[i] = byte(i*31 + 9)
	}
	for off := int64(0); off < largeSize; off += int64(len(chunk)) {
		if off != 0 {
			if _, err := m.WriteChunk(uid, off-1, chunk[:1]); err == nil {
				t.Fatal("offset conflict accepted")
			}
		}
		encoded := base64.StdEncoding.EncodeToString(chunk[:min(int64(len(chunk)), largeSize-off)])
		call(t, m, "uploadChunk", fields{"transferId": uid, "offset": off, "base64": encoded})
	}
	st := call(t, m, "uploadFinish", fields{"transferId": uid})
	if st["state"] != "sending" && st["state"] != "sent" {
		t.Fatalf("upload state %v", st)
	}
	call(t, m, "uploadFinish", fields{"transferId": uid}) // duplicate finish observes same job
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		st = call(t, m, "transferStatus", fields{"transferId": uid})
		if st["state"] == "sent" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if st["state"] != "sent" || st["bytes"] != int64(largeSize) || p.uploadBytes != largeSize {
		t.Fatalf("upload did not finish accurately: %#v, provider read %d", st, p.uploadBytes)
	}
	if _, err := m.WriteChunk(uid, largeSize, []byte("x")); err == nil {
		t.Fatal("write after finish accepted")
	}

	dn := call(t, m, "downloadStart", fields{"key": key, "id": "remote"})
	did := dn["transferId"].(string)
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		dn = call(t, m, "transferStatus", fields{"transferId": did})
		if dn["state"] == "ready" || dn["state"] == "failed" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if dn["state"] != "ready" || dn["bytes"] != int64(largeSize) {
		t.Fatalf("download status: %#v", dn)
	}
	for off := int64(0); off < largeSize; off += int64(core.ChunkSize) {
		v := call(t, m, "downloadChunk", fields{"transferId": did, "offset": off})
		got, err := base64.StdEncoding.DecodeString(v["base64"].(string))
		if err != nil {
			t.Fatal(err)
		}
		want := min(int64(core.ChunkSize), (largeSize)-off)
		if int64(len(got)) != want {
			t.Fatalf("chunk at %d has %d bytes, want %d", off, len(got), want)
		}
		for i, b := range got {
			if b != byte(i*31+9) {
				t.Fatalf("content mismatch at chunk offset %d", i)
			}
		}
		if v["eof"] != (off+want == largeSize) {
			t.Fatalf("wrong eof at %d", off)
		}
	}
}

func TestCancelAndCloseCleanup(t *testing.T) {
	p := &streamFake{block: true}
	m := testManager(t, p)
	dir := m.dir
	r := call(t, m, "uploadStart", fields{"key": m.scope.Key("chat"), "name": "x", "size": int64(3)})
	id := r["transferId"].(string)
	call(t, m, "uploadChunk", fields{"transferId": id, "offset": int64(0), "base64": base64.StdEncoding.EncodeToString([]byte("abc"))})
	call(t, m, "uploadFinish", fields{"transferId": id})
	if _, err := m.Call("transferClose", fields{"transferId": id}); !errors.Is(err, conflict) {
		t.Fatalf("close while active: %v", err)
	}
	call(t, m, "transferCancel", fields{"transferId": id})
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s, e := m.Call("transferStatus", fields{"transferId": id})
		if errors.Is(e, missing) {
			break
		}
		if e == nil && s.(fields)["state"] == "uncertain" {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if s := call(t, m, "transferStatus", fields{"transferId": id}); s["error"] != "SEND_UNCONFIRMED" {
		t.Fatalf("expected ambiguous outcome %v", s)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if bytes.HasPrefix([]byte(e.Name()), []byte(prefix)) {
			t.Fatalf("scratch file remains: %s", e.Name())
		}
	}
}

func TestMissingReceiptNeverMeansSent(t *testing.T) {
	m := testManager(t, &streamFake{unconfirmed: true})
	defer m.Close()
	r := call(t, m, "uploadStart", fields{"key": m.scope.Key("chat"), "name": "one", "size": 1})
	id := r["transferId"].(string)
	if _, err := m.WriteChunk(id, 0, []byte("x")); err != nil {
		t.Fatal(err)
	}
	args := fields{"transferId": id}
	call(t, m, "uploadFinish", args)
	m.worker.Wait()
	if state := call(t, m, "uploadFinish", args); state["state"] != "uncertain" || state["error"] != "SEND_UNCONFIRMED" {
		t.Fatal(state)
	}
}

func TestCancelImmediatelyRelease(t *testing.T) {
	m := testManager(t, &streamFake{block: true})
	defer m.Close()
	for i := 0; i < maxActive+2; i++ {
		r := call(t, m, "uploadStart", fields{"key": m.scope.Key("chat"), "name": "one", "size": 1})
		id := r["transferId"].(string)
		if _, err := m.WriteChunk(id, 0, []byte("y")); err != nil {
			t.Fatal(err)
		}
		args := fields{"transferId": id}
		call(t, m, "uploadFinish", args)
		if _, err := m.Call("auth", fields{"op": "forget"}); err == nil {
			t.Fatal("logout allowed while sending")
		}
		call(t, m, "transferCancel", args)
		call(t, m, "transferClose", args)
		m.worker.Wait()
		if _, err := m.Call("transferStatus", args); !errors.Is(err, missing) {
			t.Fatal("cancelled handle survived")
		}
	}
}

func TestStartValidatesBeforeStaging(t *testing.T) {
	m := testManager(t, &streamFake{})
	defer m.Close()
	key := m.scope.Key("chat")
	for _, args := range []fields{
		{"name": "../sample", "key": key, "size": 1},
		{"name": "demo", "key": key, "size": core.StreamLimit + 1},
		{"name": "demo", "key": key, "size": 1, "kind": []any{}},
		{"name": "demo", "key": core.Scope{Source: "Telegram", Slot: "another"}.Key("chat"), "size": 1},
	} {
		if _, err := m.Call("uploadStart", args); err == nil {
			t.Fatal("invalid metadata accepted")
		}
	}
	if _, err := m.Call("downloadStart", fields{"key": key, "id": "1", "index": -1}); err == nil {
		t.Fatal("invalid attachment index")
	}
	if len(m.jobs) != 0 {
		t.Fatal("failed request held a transfer slot")
	}
}
