package telegram

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
	"github.com/vladzap2423/pingvela-core/internal/transfer"
)

type mediaTransport func(context.Context, string, obj) (obj, error)

func (f mediaTransport) Do(ctx context.Context, op string, in obj) (obj, error) {
	return f(ctx, op, in)
}
func (mediaTransport) Close() error { return nil }

func mediaFixture(t *testing.T) *Client {
	t.Helper()
	dir := t.TempDir()
	c := &Client{ctx: t.Context(), dir: dir, files: filepath.Join(dir, "files"), scope: core.Scope{Source: "Telegram", Slot: "media-test"}, authState: "authorizationStateReady"}
	if err := os.Mkdir(c.files, 0700); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestMediaDownloadConfinedAndScoped(t *testing.T) {
	c := mediaFixture(t)
	path := filepath.Join(c.files, "fixture.ogg")
	if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	chatType := "chatTypePrivate"
	msg := obj{"id": 23, "chat_id": -123, "content": obj{"@type": "messageVoiceNote", "voice_note": obj{"duration": 2, "voice": obj{"id": 9, "size": 7}}}}
	file, info := mediaInfo(object(msg["content"]))
	if file["id"] != 9 || info["duration"] != int64(2) || info["kind"] != "voice" {
		t.Fatal("voice metadata")
	}
	count := 0
	revoke := false
	c.td = mediaTransport(func(ctx context.Context, op string, in obj) (obj, error) {
		switch op {
		case "getChat":
			return obj{"id": -123, "type": obj{"@type": chatType}, "photo": obj{"small": file}}, nil
		case "getMessage":
			return msg, nil
		case "downloadFile":
			if revoke {
				msg["can_be_saved"] = false
			}
			count++
			if in["file_id"] != int64(9) || in["synchronous"] != true {
				t.Fatal("unexpected file request")
			}
			return obj{"id": 9, "size": 7, "local": obj{"is_downloading_completed": true, "path": path}}, nil
		default:
			t.Fatal("unexpected request")
		}
		return nil, nil
	})
	in := obj{"key": c.scope.Key("-123"), "id": "23", "index": float64(0)}
	for _, op := range []string{"download", "avatar"} {
		out, err := c.mediaCall(t.Context(), op, in)
		if err != nil || object(out)["base64"] != base64.StdEncoding.EncodeToString([]byte("fixture")) {
			t.Fatalf("%s: %v", op, err)
		}
	}
	for _, field := range []string{"self_destruct_type", "can_be_saved"} {
		msg[field] = false
		if _, err := c.mediaCall(t.Context(), "download", in); err == nil {
			t.Fatal("restricted file exposed")
		}
		delete(msg, field)
	}
	chatType = "chatTypeSecret"
	if _, err := c.mediaCall(t.Context(), "download", in); err == nil || count != 2 {
		t.Fatal("secret chat download")
	}
	chatType = "chatTypePrivate"
	in["key"] = core.Scope{Source: "Telegram", Slot: "other"}.Key("-123")
	if _, err := c.mediaCall(t.Context(), "download", in); err == nil || count != 2 {
		t.Fatal("profile mismatch")
	}
	in["key"] = c.scope.Key("-123")
	revoke = true
	if _, err := c.mediaCall(t.Context(), "download", in); !errors.Is(err, notFound) {
		t.Fatal("revoked media released")
	}
	delete(msg, "can_be_saved")
	revoke = false
	outside := filepath.Join(c.dir, "outside")
	if err := os.WriteFile(outside, []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(c.files, "link")); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{outside, filepath.Join(c.files, "link")} {
		path = bad
		if _, err := c.mediaCall(t.Context(), "download", in); err == nil || strings.Contains(err.Error(), c.dir) {
			t.Fatal("escaped file root or disclosed a path")
		}
	}
}

func TestMediaContentVoiceCaptionAndHeader(t *testing.T) {
	header := make([]byte, 47)
	copy(header, "OggS")
	header[5], header[26], header[27] = 2, 1, 19
	copy(header[28:], "OpusHead")
	header[36], header[37] = 1, 1
	in := obj{"name": "voice.ogg", "kind": "voice", "duration": 1.21, "caption": "Тест"}
	content, err := mediaContent(in, bytes.NewReader(header), 47, "pv-test")
	if err != nil {
		t.Fatal(err)
	}
	note := object(content["voice_note"])
	file := object(note["voice_note"])
	if content["@type"] != "inputMessageVoiceNote" || note["duration"] != int64(2) || file["@type"] != "inputFileGenerated" || file["original_path"] != "voice.ogg" || object(content["caption"])["text"] != "Тест" {
		t.Fatal("voice metadata")
	}
	header[28] = 0
	if _, err = mediaContent(in, bytes.NewReader(header), 47, "pv-test"); !errors.Is(err, core.ErrInvalidMedia) {
		t.Fatal("invalid container")
	}
	in["name"] = "../bad"
	if _, err = mediaContent(in, bytes.NewReader(header), 47, "pv-test"); err == nil {
		t.Fatal("path")
	}
}

func TestMediaGeneratedChunksStopAndRestart(t *testing.T) {
	c := mediaFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second*3)
	defer cancel()
	g := &mediaGeneration{started: make(chan struct{}), ctx: ctx, cancel: cancel}
	c.media.pending.Store("pv-test", g)
	event := obj{"@type": "updateFileGenerationStart", "generation_id": "1234567890098765432", "conversion": "pv-test"}
	c.update(event)
	select {
	case <-g.started:
	case <-ctx.Done():
		t.Fatal("generation not started")
	}
	if g.id != event["generation_id"] {
		t.Fatal("lost generation id")
	}
	data := bytes.Repeat([]byte{1}, core.ChunkSize+51)
	dst := bytes.NewBuffer(nil)
	failed := make(chan bool, 1)
	c.td = mediaTransport(func(ctx context.Context, op string, in obj) (obj, error) {
		if op == "finishFileGeneration" {
			failed <- in["error"] != nil
			return obj{}, nil
		}
		if op != "writeGeneratedFilePart" || in["offset"] != int64(dst.Len()) || in["generation_id"] != g.id {
			return nil, io.ErrUnexpectedEOF
		}
		part, err := base64.StdEncoding.DecodeString(str(in["data"]))
		if err != nil || len(part) > core.ChunkSize {
			return nil, io.ErrUnexpectedEOF
		}
		dst.Write(part)
		return obj{}, nil
	})
	tmp, err := transfer.NewTemp(ctx, c.dir, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	defer tmp.Close()
	if _, err = tmp.Write(data); err != nil {
		t.Fatal(err)
	}
	if err = c.mediaWrite(g, tmp, int64(len(data))); err != nil || !bytes.Equal(dst.Bytes(), data) {
		t.Fatal("incorrect generated data", err)
	}
	c.update(obj{"@type": "updateFileGenerationStop", "generation_id": g.id})
	if err = c.mediaWrite(g, tmp, 1); !errors.Is(err, context.Canceled) {
		t.Fatal("stop ignored")
	}
	c.update(event)
	select {
	case ok := <-failed:
		if !ok {
			t.Fatal("stale generation succeeded")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stale request hangs")
	}
}

func TestMediaUploadRequiresSendConfirmation(t *testing.T) {
	c, err := newClient(t.TempDir(), "media-test", bytes.Repeat([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.update(obj{"@type": "updateAuthorizationState", "authorization_state": obj{"@type": "authorizationStateReady"}})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ready := make(chan struct{})
	bad := errors.New("bad generated content")
	c.td = mediaTransport(func(ctx context.Context, op string, in obj) (obj, error) {
		switch op {
		case "getChat":
			return obj{"id": -123, "type": obj{"@type": "chatTypeSupergroup"}}, nil
		case "sendMessage":
			content := object(in["input_message_content"])
			input := object(object(content["document"])["document"])
			if input["@type"] != "inputFileGenerated" || input["original_path"] != "fixture.bin" || input["expected_size"] != int64(3) || object(in["reply_to"])["message_id"] != int64(42) {
				return nil, bad
			}
			c.update(obj{"@type": "updateFileGenerationStart", "generation_id": "123", "conversion": input["conversion"]})
			return obj{"chat_id": -123, "id": 100, "sending_state": obj{"@type": "messageSendingStatePending"}}, nil
		case "writeGeneratedFilePart":
			if in["generation_id"] != "123" || in["data"] != "YWJj" {
				return nil, bad
			}
			return obj{}, nil
		case "finishFileGeneration":
			accepted := in["error"] == nil && in["generation_id"] == "123"
			kind := "updateMessageSendFailed"
			if accepted {
				kind = "updateMessageSendSucceeded"
			}
			close(ready)
			c.update(obj{"@type": kind, "old_message_id": 100, "message": obj{"chat_id": -123, "id": 102}})
			return obj{}, nil
		}
		return nil, bad
	})
	result, err := c.mediaCall(ctx, "upload", obj{"name": "fixture.bin", "key": c.scope.Key("-123"), "base64": "YWJj", "reply": "42"})
	if err != nil || object(result)["id"] != "102" {
		t.Fatal("upload", err)
	}
	select {
	case <-ready:
	default:
		t.Fatal("sent without generation")
	}
}
