package telegram

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf16"

	"github.com/vladzap2423/pingvela-core/core"
	"github.com/vladzap2423/pingvela-core/internal/transfer"
)

var _ core.StreamProvider = (*Client)(nil)
var mediaFailed = errors.New("DOWNLOAD_FAILED")

func mediaSize(file obj) int64 {
	if size := integer(file["size"]); size > 0 {
		return size
	}
	return integer(file["expected_size"])
}

func mediaInfo(content obj) (file, info obj) {
	if content["is_secret"] == true || content["self_destruct_type"] != nil {
		return nil, nil
	}
	kind, field, key := "", "", ""
	switch content["@type"] {
	case "messagePhoto":
		kind, field, key = "photo", "photo", "photo"
	case "messageVoiceNote":
		kind, field, key = "voice", "voice_note", "voice"
	case "messageVideoNote":
		kind, field, key = "video", "video_note", "video"
	case "messageAnimation":
		kind, field, key = "video", "animation", "animation"
	case "messageDocument":
		kind = "document"
	case "messageAudio":
		kind = "audio"
	case "messageVideo":
		kind = "video"
	case "messageSticker":
		kind = "sticker"
	default:
		return nil, nil
	}
	if field == "" {
		field, key = kind, kind
	}
	item := object(content[field])
	name, _ := item["file_name"].(string)
	mime := str(item["mime_type"])
	if kind == "voice" && mime == "" {
		mime = "audio/ogg"
	}
	if kind == "photo" {
		sizes := list(item["sizes"])
		if len(sizes) == 0 {
			return nil, nil
		}
		item = object(sizes[len(sizes)-1])
		mime = "image/jpeg"
	}
	file = object(item[key])
	if integer(file["id"]) <= 0 {
		return nil, nil
	}
	return file, obj{"kind": kind, "index": 0, "name": name, "duration": integer(item["duration"]), "size": mediaSize(file), "mimeType": mime}
}

func (c *Client) mediaChat(ctx context.Context, in obj) (int64, obj, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if !c.authorized() {
		return 0, nil, unauthorized
	}
	id, err := c.chat(in["key"])
	if err != nil {
		return 0, nil, err
	}
	chat, err := c.getChat(ctx, id)
	return id, chat, err
}

func (c *Client) mediaCall(ctx context.Context, op string, in obj) (any, error) {
	if op == "upload" {
		encoded, _ := in["base64"].(string)
		data, err := core.DecodeUpload(encoded)
		if err != nil {
			return nil, err
		}
		defer clear(data)
		return c.mediaUpload(ctx, in, bytes.NewReader(data), int64(len(data)))
	}
	if op != "download" && op != "avatar" {
		return nil, unsupported
	}
	tmp, err := transfer.NewTemp(ctx, c.dir, core.MediaLimit)
	if err != nil {
		return nil, err
	}
	defer tmp.Close()
	if err = c.mediaDownload(ctx, in, tmp, op == "avatar", core.MediaLimit); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(tmp)
	if err != nil {
		return nil, err
	}
	defer clear(data)
	return obj{"base64": base64.StdEncoding.EncodeToString(data)}, nil
}

func (c *Client) DownloadStream(ctx context.Context, in obj, dst core.StreamFile) error {
	if dst == nil {
		return invalid
	}
	if err := c.mediaDownload(ctx, in, dst, false, core.StreamLimit); err != nil {
		_ = dst.Truncate(0)
		return err
	}
	return nil
}

func (c *Client) mediaDownload(ctx context.Context, in obj, dst core.StreamFile, avatar bool, limit int64) error {
	chatID, chat, err := c.mediaChat(ctx, in)
	if err != nil {
		return err
	}
	file, err := c.mediaReference(ctx, in, chatID, chat, avatar)
	if err != nil {
		return err
	}
	fileID := integer(file["id"])
	if fileID <= 0 {
		return notFound
	}
	if mediaSize(file) > limit {
		return core.ErrMediaTooLarge
	}
	hit := false
	token := fingerprint(file)
	var nativePath string
	sink, durable := dst.(core.ResumeSink)
	var offset int64
	if durable {
		var tag string
		offset, tag = sink.Prefix()
		if offset != 0 && (token == "" || tag != telegramRangeTag(token, integer(file["size"])) || offset >= integer(file["size"])) {
			return notFound
		}
	}
	if c.cache != nil {
		lock := &c.cache.files[fileID%int64(len(c.cache.files))]
		lock.Lock()
		defer lock.Unlock()
		ref := str(in["id"])
		if avatar {
			ref = "avatar"
		}
		if token != "" && offset == 0 {
			hit, err = c.cache.ReadStream(ctx, false, dst, dec(chatID), ref, token)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if dst.Truncate(0) != nil {
					return errStorage
				}
				if _, err = dst.Seek(0, 0); err != nil {
					return errStorage
				}
				hit = false
			}
		}
	}
	if !hit {
		if c.cache != nil {
			defer func() { c.nativeCleanup(fileID, nativePath) }()
		}
		// Only a stable, known-length attachment can be resumed byte-for-byte.
		if durable && token != "" && integer(file["size"]) > telegramRangeSize {
			if err = c.downloadRanges(ctx, file, sink, &nativePath); err != nil {
				return err
			}
		} else {
			result, err := c.td.Do(ctx, "downloadFile", obj{"file_id": fileID, "priority": 16, "offset": 0, "limit": limit + 1, "synchronous": true})
			if err != nil {
				if ctx.Err() != nil {
					cancelCtx, cancel := context.WithTimeout(c.ctx, 2*time.Second)
					defer cancel()
					_, _ = c.td.Do(cancelCtx, "cancelDownloadFile", obj{"file_id": fileID, "only_if_pending": false})
				}
				return err
			}
			if integer(result["id"]) != fileID {
				return notFound
			}
			local := object(result["local"])
			if max(integer(result["size"]), integer(local["downloaded_size"])) > limit {
				return core.ErrMediaTooLarge
			}
			if local["is_downloading_completed"] != true {
				return mediaFailed
			}
			path, _ := local["path"].(string)
			nativePath = path
			if err = c.mediaCopy(ctx, dst, path, max(integer(result["size"]), integer(file["size"])), limit); err != nil {
				return err
			}
		}
	}
	// Deletion, a protection change or avatar replacement may race the copy.
	current, room, err := c.mediaChat(ctx, in)
	if err != nil {
		return err
	}
	if current != chatID {
		return notFound
	}
	fresh, err := c.mediaReference(ctx, in, current, room, avatar)
	if err != nil {
		return err
	}
	if integer(fresh["id"]) != fileID || fingerprint(fresh) != token || !c.authorized() {
		return notFound
	}
	return c.rememberMedia(ctx, room, in, avatar, fresh, dst, hit)
}

func (c *Client) mediaReference(ctx context.Context, in obj, chatID int64, chat obj, avatar bool) (obj, error) {
	file := object(object(chat["photo"])["small"])
	if !avatar {
		id, err := parseID(in["id"])
		if err != nil {
			return nil, err
		}
		switch in["index"] {
		case nil, 0, int64(0), float64(0), "0":
		default:
			return nil, invalid
		}
		message, err := c.td.Do(ctx, "getMessage", obj{"chat_id": chatID, "message_id": id})
		if err != nil {
			return nil, err
		}
		if integer(message["id"]) != id || integer(message["chat_id"]) != chatID ||
			message["self_destruct_type"] != nil || expiring(message, "self_destruct_in") || chat["has_protected_content"] == true ||
			message["can_be_saved"] == false || message["is_content_protected"] == true {
			return nil, notFound
		}
		file, _ = mediaInfo(object(message["content"]))
		if file != nil && expiring(message, "auto_delete_in") {
			// Omit remote identifiers, opting out of both the journal and the cache.
			file = obj{"id": file["id"], "size": file["size"], "expected_size": file["expected_size"]}
		}
	}
	return file, nil
}

func (c *Client) mediaCopy(ctx context.Context, dst core.StreamFile, path string, size, limit int64) error {
	rel, err := filepath.Rel(c.files, path)
	if err != nil || !filepath.IsLocal(rel) || rel == "." {
		return errors.New("INVALID_PATH")
	}
	// Root confines symlink traversal even if a directory changes during open.
	root, err := os.OpenRoot(c.files)
	if err != nil {
		return mediaFailed
	}
	defer root.Close()
	before, err := root.Stat(rel)
	if err != nil || !before.Mode().IsRegular() {
		return mediaFailed
	}
	if before.Size() > limit {
		return core.ErrMediaTooLarge
	}
	if before.Size() == 0 || size > 0 && before.Size() != size {
		return mediaFailed
	}
	src, err := root.Open(rel)
	if err != nil {
		return mediaFailed
	}
	defer src.Close()
	stat, err := src.Stat()
	if err != nil || !os.SameFile(before, stat) {
		return mediaFailed
	}
	if err = dst.Truncate(0); err != nil {
		return err
	}
	if _, err = dst.Seek(0, io.SeekStart); err != nil {
		return err
	}
	buf := make([]byte, core.ChunkSize)
	defer clear(buf)
	for remaining := before.Size(); remaining > 0; {
		if err = ctx.Err(); err != nil {
			return err
		}
		chunk := buf[:min(remaining, int64(len(buf)))]
		if _, err = io.ReadFull(src, chunk); err != nil {
			return mediaFailed
		}
		n, err := dst.Write(chunk)
		if err != nil {
			return err
		}
		if n != len(chunk) {
			return io.ErrShortWrite
		}
		remaining -= int64(n)
	}
	after, err := root.Stat(rel)
	if err != nil || !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		return mediaFailed
	}
	_, err = dst.Seek(0, io.SeekStart)
	return err
}

func (c *Client) UploadStream(ctx context.Context, in obj, src core.StreamFile, size int64) (any, error) {
	if src == nil || in["base64"] != nil {
		return nil, invalid
	}
	stat, err := src.Stat()
	if err != nil {
		return nil, err
	}
	if stat.Size() != size {
		return nil, invalid
	}
	return c.mediaUpload(ctx, in, src, size)
}

func mediaContent(in obj, src io.ReaderAt, size int64, conversion string) (obj, error) {
	if size > core.StreamLimit {
		return nil, core.ErrMediaTooLarge
	}
	name, _ := in["name"].(string)
	if size <= 0 || name == "" || len(name) > 240 || name != strings.TrimSpace(name) || strings.HasPrefix(name, ".") ||
		strings.HasSuffix(name, ".") || strings.ContainsAny(name, `/\:<>"|?*`) || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return nil, invalid
	}
	caption, ok := in["caption"].(string)
	if in["caption"] != nil && (!ok || len(caption) > 4096 || len(utf16.Encode([]rune(caption))) > 1024 || strings.ContainsRune(caption, 0)) {
		return nil, invalid
	}
	var ms int64
	if in["duration"] != nil {
		ms, ok = core.MediaDurationMS(in["duration"], 86400*1000)
		if !ok {
			return nil, invalid
		}
	}
	kind, ok := in["kind"].(string)
	if !ok && in["kind"] != nil {
		return nil, invalid
	}
	if kind == "" {
		kind = "document"
	}
	field := kind
	suffix := ""
	switch kind {
	case "voice":
		header := make([]byte, min(size, 64<<10))
		defer clear(header)
		if _, err := src.ReadAt(header, 0); err != nil {
			return nil, err
		}
		if ms == 0 || !core.OggOpusHeader(header) {
			return nil, core.ErrInvalidMedia
		}
		field, suffix = "voice_note", "VoiceNote"
	case "document":
		suffix = "Document"
	case "photo":
		if size > 10<<20 {
			return nil, core.ErrMediaTooLarge
		}
		suffix = "Photo"
	case "audio":
		suffix = "Audio"
	case "video":
		suffix = "Video"
	default:
		return nil, unsupported
	}
	file := obj{"@type": "inputFileGenerated", "original_path": name, "conversion": conversion, "expected_size": size}
	media := obj{"@type": "input" + suffix, field: file}
	switch kind {
	case "voice", "video", "audio":
		media["duration"] = (ms + 999) / 1000
		if kind == "voice" {
			media["waveform"] = ""
		}
	case "document":
		media["disable_content_type_detection"] = true
	}
	return obj{"@type": "inputMessage" + suffix, field: media, "caption": formatted(caption)}, nil
}

// Only the active send owns the scratch reader. A restarted TDLib session may
// request an old conversion, which must fail without touching unrelated files.
type mediaState struct {
	pending sync.Map // conversion -> *mediaGeneration
	active  sync.Map // generation id -> cancel
}
type mediaGeneration struct {
	id      string
	started chan struct{}
	ctx     context.Context
	cancel  context.CancelFunc
}

func (c *Client) mediaUpdate(event obj) {
	id := str(event["generation_id"])
	if id == "" {
		return
	}
	switch event["@type"] {
	case "updateFileGenerationStop":
		if stop, ok := c.media.active.LoadAndDelete(id); ok {
			stop.(context.CancelFunc)()
		}
	case "updateFileGenerationStart":
		token := str(event["conversion"])
		if !strings.HasPrefix(token, "pv-") {
			return
		}
		if pending, ok := c.media.pending.LoadAndDelete(token); ok {
			g := pending.(*mediaGeneration)
			g.id = id
			c.media.active.Store(id, g.cancel)
			close(g.started)
			return
		}
		go c.mediaFinish(id, core.ErrInvalidMedia)
	}
}

func (c *Client) mediaFinish(id string, cause error) error {
	ctx, cancel := context.WithTimeout(c.ctx, 3*time.Second)
	defer cancel()
	fields := obj{"generation_id": id}
	if cause != nil {
		fields["error"] = obj{"@type": "error", "code": 400, "message": "UPLOAD_FAILED"}
	}
	_, err := c.td.Do(ctx, "finishFileGeneration", fields)
	return err
}

func (c *Client) mediaUpload(ctx context.Context, in obj, src io.ReaderAt, size int64) (any, error) {
	token := "pv-" + rand.Text()
	content, err := mediaContent(in, src, size, token)
	if err != nil {
		return nil, err
	}
	chat, _, err := c.mediaChat(ctx, in)
	if err != nil {
		return nil, err
	}
	gctx, cancel := context.WithCancel(ctx)
	g := &mediaGeneration{ctx: gctx, cancel: cancel, started: make(chan struct{})}
	c.media.pending.Store(token, g)
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-g.started:
		case <-gctx.Done():
			if _, ok := c.media.pending.LoadAndDelete(token); ok {
				return
			}
			<-g.started
		}
		defer c.media.active.Delete(g.id)
		err := c.mediaWrite(g, src, size)
		_ = c.mediaFinish(g.id, err)
	}()
	result, err := c.send(ctx, chat, in, content)
	cancel()
	<-done
	return result, err
}

func (c *Client) mediaWrite(g *mediaGeneration, src io.ReaderAt, size int64) error {
	buf := make([]byte, core.ChunkSize)
	defer clear(buf)
	for off := int64(0); off < size; {
		if err := g.ctx.Err(); err != nil {
			return err
		}
		data := buf[:min(int64(len(buf)), size-off)]
		if _, err := src.ReadAt(data, off); err != nil {
			return err
		}
		_, err := c.td.Do(g.ctx, "writeGeneratedFilePart", obj{"generation_id": g.id, "offset": off, "data": base64.StdEncoding.EncodeToString(data)})
		if err != nil {
			return err
		}
		off += int64(len(data))
	}
	return nil
}
