package telegram

import (
	"context"
	"encoding/base64"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
	"github.com/vladzap2423/pingvela-core/internal/transfer"
)

const telegramRangeTestSize = (2 << 20) + (core.ChunkSize / 2) + 37

type rangeTransport struct {
	data        []byte
	uniqueID    string
	interrupt   bool
	interrupted bool
	offsets     []int64
}

func (f *rangeTransport) Do(_ context.Context, op string, in obj) (obj, error) {
	switch op {
	case "getMe":
		return obj{"id": int64(7001)}, nil
	case "getChat":
		return obj{"id": int64(-70), "type": obj{"@type": "chatTypePrivate"}}, nil
	case "getMessage":
		file := obj{"id": int64(81), "size": int64(len(f.data)),
			"remote": obj{"unique_id": f.uniqueID}}
		return obj{"id": int64(901), "chat_id": int64(-70), "content": obj{"@type": "messageDocument",
			"document": obj{"file_name": "range.bin", "mime_type": "application/octet-stream", "document": file}}}, nil
	case "downloadFile":
		offset := integer(in["offset"])
		f.offsets = append(f.offsets, offset)
		if f.interrupt && !f.interrupted && offset > 0 {
			f.interrupted = true
			return nil, errors.New("synthetic range interruption")
		}
		return obj{"id": int64(81), "size": int64(len(f.data)), "remote": obj{"unique_id": f.uniqueID},
			"local": obj{"is_downloading_completed": true, "path": ""}}, nil
	case "readFilePart":
		offset, count := integer(in["offset"]), integer(in["count"])
		if offset < 0 || count < 0 || offset+count > int64(len(f.data)) {
			return nil, errors.New("read range out of bounds")
		}
		return obj{"data": base64.StdEncoding.EncodeToString(f.data[offset : offset+count])}, nil
	case "cancelDownloadFile":
		return obj{"@type": "ok"}, nil
	default:
		return nil, errors.New("unexpected Telegram operation: " + op)
	}
}
func (*rangeTransport) Close() error { return nil }

func newRangeClient(t *testing.T, dir string, transport *rangeTransport) *Client {
	t.Helper()
	c, err := newClient(dir, "range-restart-test", make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	c.td = transport
	c.authState = "authorizationStateReady"
	return c
}

func rangeInput(c *Client) obj { return obj{"key": c.scope.Key("-70"), "id": "901", "index": int64(0)} }

func TestTelegramRangeResumeAfterRestart(t *testing.T) {
	dir := t.TempDir()
	want := make([]byte, telegramRangeTestSize)
	for i := range want {
		want[i] = byte((i*37 + 11) % 251)
	}
	first := &rangeTransport{data: want, uniqueID: "telegram-unique-range-fixture", interrupt: true}
	c := newRangeClient(t, dir, first)
	scope := c.scope
	m, err := transfer.NewPersistent(c, scope, dir, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	callRangeTransfer(t, m, "downloadStart", obj{"key": scope.Key("-70"), "id": "901", "index": int64(0)})
	items := waitRangeTransferState(t, m, "paused")
	if len(items) != 1 || items[0]["state"] != "paused" || items[0]["bytes"] != int64(2<<20) {
		t.Fatalf("expected first durable range after interruption: %#v", items)
	}
	if !reflect.DeepEqual(first.offsets, []int64{0, 2 << 20}) {
		t.Fatalf("unexpected first-process range offsets: %v", first.offsets)
	}
	transferID := items[0]["transferId"].(string)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}

	second := &rangeTransport{data: want, uniqueID: first.uniqueID}
	c = newRangeClient(t, dir, second)
	m, err = transfer.NewPersistent(c, scope, dir, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	callRangeTransfer(t, m, "transferResume", obj{"transferId": transferID})
	items = waitRangeTransferState(t, m, "ready")
	if len(items) != 1 || items[0]["state"] != "ready" || items[0]["bytes"] != int64(len(want)) {
		t.Fatalf("resumed download did not finish: %#v", items)
	}
	if !reflect.DeepEqual(second.offsets, []int64{2 << 20}) {
		t.Fatalf("restart did not request at saved offset: %v", second.offsets)
	}
	got := make([]byte, len(want))
	for off := 0; off < len(got); off += core.ChunkSize {
		chunk, err := m.ReadChunk(transferID, int64(off))
		if err != nil {
			t.Fatal(err)
		}
		copy(got[off:], chunk)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("resumed bytes differ from source")
	}
}

func TestTelegramRangeRejectsChangedObject(t *testing.T) {
	dir := t.TempDir()
	want := make([]byte, telegramRangeTestSize)
	first := &rangeTransport{data: want, uniqueID: "telegram-unique-original", interrupt: true}
	c := newRangeClient(t, dir, first)
	scope := c.scope
	m, err := transfer.NewPersistent(c, scope, dir, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	callRangeTransfer(t, m, "downloadStart", obj{"key": scope.Key("-70"), "id": "901", "index": int64(0)})
	items := waitRangeTransferState(t, m, "paused")
	if len(items) != 1 || items[0]["state"] != "paused" {
		t.Fatalf("missing interrupted transfer: %#v", items)
	}
	transferID := items[0]["transferId"].(string)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}

	changed := &rangeTransport{data: want, uniqueID: "telegram-unique-replacement"}
	c = newRangeClient(t, dir, changed)
	m, err = transfer.NewPersistent(c, scope, dir, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if _, err := m.Call("transferResume", obj{"transferId": transferID}); err == nil || err.Error() != "ATTACHMENT_CHANGED" {
		t.Fatalf("changed remote object accepted for resume: %v", err)
	}
	if len(changed.offsets) != 0 {
		t.Fatalf("requested bytes from replacement object: %v", changed.offsets)
	}
}

func callRangeTransfer(t *testing.T, m *transfer.Manager, op string, in obj) obj {
	t.Helper()
	out, err := m.Call(op, in)
	if err != nil {
		t.Fatalf("%s: %v", op, err)
	}
	r, ok := out.(map[string]any)
	if !ok {
		t.Fatalf("%s returned %T", op, out)
	}
	return r
}

func listRangeTransfers(t *testing.T, m *transfer.Manager) []obj {
	t.Helper()
	out, err := m.Call("transferList", obj{})
	if err != nil {
		t.Fatal(err)
	}
	items, ok := out.([]map[string]any)
	if !ok {
		t.Fatalf("transferList returned %T", out)
	}
	return items
}

func waitRangeTransferState(t *testing.T, m *transfer.Manager, state string) []obj {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		items := listRangeTransfers(t, m)
		if len(items) == 1 && items[0]["state"] == state {
			return items
		}
		time.Sleep(5 * time.Millisecond)
	}
	items := listRangeTransfers(t, m)
	t.Fatalf("transfer did not reach %q: %#v", state, items)
	return nil
}
