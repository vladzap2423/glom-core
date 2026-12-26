package telegram

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/vladzap2423/pingvela-core/core"
	"github.com/vladzap2423/pingvela-core/history"
	"github.com/vladzap2423/pingvela-core/internal/mediacache"
	"github.com/vladzap2423/pingvela-core/internal/transfer"
)

// archive deliberately has no TDLib client, credentials or outbox worker.
type archive struct {
	store *history.Store
	media *mediacache.Cache
	dir   string
}

var _ core.StreamProvider = (*archive)(nil)
var archiveReadOnly = errors.New("RESTORED_READ_ONLY")

func NewRestored(dir, slot string, key []byte) (core.Provider, error) {
	info, err := os.Lstat(filepath.Join(dir, "messages.db"))
	if err != nil || !info.Mode().IsRegular() {
		return nil, errors.New("HISTORY_OPEN_FAILED")
	}
	h, err := history.Open(dir, slot, source, key)
	if err != nil {
		return nil, err
	}
	return &archive{store: h, media: mediacache.New(dir, slot, source, key), dir: dir}, nil
}

func (a *archive) Close() error                                   { return a.store.Close() }
func (a *archive) Watch(ctx context.Context, in obj) (any, error) { return a.store.Watch(ctx, in) }

func (a *archive) Call(op string, in obj) (any, error) {
	switch op {
	case "status":
		return []obj{{"source": source, "label": "Offline", "connected": false, "time": nil}}, nil
	case "capabilities":
		return []string{}, nil
	case "outbox":
		return a.store.Outbox(op, in)
	case "chats", "draft", "messages", "search", "changes":
		return a.store.Call(op, in)
	case "download":
		return a.download(in)
	default:
		return nil, archiveReadOnly
	}
}

func (a *archive) UploadStream(context.Context, obj, core.StreamFile, int64) (any, error) {
	return nil, archiveReadOnly
}

func (a *archive) DownloadStream(ctx context.Context, in obj, dst core.StreamFile) error {
	if dst == nil {
		return invalid
	}
	chat, err := a.store.ChatID(str(in["key"]))
	if err != nil {
		return err
	}
	id, err := parseID(in["id"])
	if err != nil {
		return err
	}
	switch in["index"] {
	case nil, 0, int64(0), float64(0), "0":
	default:
		return invalid
	}
	row, err := a.store.Get(chat, dec(id))
	if err != nil || str(row["_tgMedia"]) == "" {
		return notFound
	}
	ok, err := a.media.ReadStream(ctx, true, dst, chat, dec(id), str(row["_tgMedia"]))
	if err != nil {
		return err
	}
	if !ok {
		return notFound
	}
	return nil
}

func (a *archive) download(in obj) (any, error) {
	ctx := context.Background()
	tmp, err := transfer.NewTemp(ctx, a.dir, core.MediaLimit)
	if err != nil {
		return nil, err
	}
	defer tmp.Close()
	if err = a.DownloadStream(ctx, in, tmp); err != nil {
		return nil, err
	}
	if _, err = tmp.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(tmp, core.MediaLimit+1))
	defer clear(data)
	if err != nil {
		return nil, err
	}
	if len(data) > core.MediaLimit {
		return nil, core.ErrMediaTooLarge
	}
	return obj{"base64": base64.StdEncoding.EncodeToString(data)}, nil
}
