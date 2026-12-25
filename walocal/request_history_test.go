package walocal

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"github.com/vladzap2423/pingvela-core/history"
)

type recordingPeer struct {
	*whatsmeow.Client
	calls []*waE2E.Message
	err   error
}

func (p *recordingPeer) SendPeerMessage(ctx context.Context, msg *waE2E.Message) (whatsmeow.SendResponse, error) {
	p.calls = append(p.calls, msg)
	return whatsmeow.SendResponse{}, p.err
}

func TestRequestOlderHistory(t *testing.T) {
	h, err := history.Open(t.TempDir(), "slot", source, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	c := &Client{history: h, ctx: t.Context(), own: types.NewJID("1", types.DefaultUserServer)}
	peer := &recordingPeer{Client: &whatsmeow.Client{}}
	chat := "123-456@g.us"
	put := func(id string, stamp int64, own bool) {
		t.Helper()
		if err := h.Put(chat, map[string]any{"id": id, "time": stamp, "_own": own}); err != nil {
			t.Fatal(err)
		}
	}
	put("a", 1234567, true)
	put("b", 1234567, false)
	req := map[string]any{"key": h.Key(chat), "lastId": "a"}
	if res, err := c.Call("requestHistory", req); err != nil || res.(map[string]any)["error"] != "offline" {
		t.Fatal("unexpected offline result", res, err)
	}
	for _, bad := range []map[string]any{{"key": h.Key(chat)}, {"key": h.Key(chat), "lastId": "b"}, {"key": `["WhatsApp","other","123-456@g.us"]`, "lastId": "a"}} {
		if result := c.requestHistory(bad, peer); result["error"] != "invalid_cursor" {
			t.Fatal(result)
		}
	}
	if len(peer.calls) > 0 {
		t.Fatal("invalid requests reached phone")
	}
	if result := c.requestHistory(req, peer); result["ok"] != true {
		t.Fatal(result)
	}
	p := peer.calls[0].GetProtocolMessage().GetPeerDataOperationRequestMessage().GetHistorySyncOnDemandRequest()
	if p.GetChatJID() != chat || p.GetOldestMsgID() != "a" || !p.GetOldestMsgFromMe() || p.GetOldestMsgTimestampMS() != 1234 || p.GetOnDemandMsgCount() != 50 {
		t.Fatal("wrong request", p)
	}
	if result := c.requestHistory(req, peer); result["error"] != "cooldown" || len(peer.calls) != 1 {
		t.Fatal("duplicate", result)
	}
	put("older", 1000000, false)
	req["lastId"] = "older"
	peer.err = errors.New("private detail")
	if result := c.requestHistory(req, peer); result["error"] != "request_failed" || len(peer.calls) != 2 {
		t.Fatal(result)
	}
	for k := range c.historyRequests {
		c.historyRequests[k] = time.Time{}
	}
	peer.err = nil
	if result := c.requestHistory(req, peer); result["ok"] != true || len(peer.calls) != 3 || len(c.historyRequests) != 1 {
		t.Fatal(result)
	}
	p = peer.calls[2].GetProtocolMessage().GetPeerDataOperationRequestMessage().GetHistorySyncOnDemandRequest()
	if p.GetOldestMsgID() != "older" || p.GetOldestMsgFromMe() {
		t.Fatal("wrong next page", p)
	}
}
