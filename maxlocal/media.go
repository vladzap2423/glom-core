package maxlocal

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
)

const mediaLimit = core.MediaLimit

func attachmentDetails(items []any) ([]fields, []fields) {
	files, refs := []fields{}, []fields{}
	for i, raw := range items {
		if i >= 20 {
			break
		}
		a := object(raw)
		typ := text(a["_type"])
		kind := map[string]string{"PHOTO": "photo", "STICKER": "sticker", "FILE": "document", "AUDIO": "voice", "VIDEO": "video"}[typ]
		if kind == "" {
			continue
		}
		name := text(a["name"])
		mimeType := text(a["mimeType"])
		if mimeType == "" && name != "" {
			mimeType = mime.TypeByExtension(filepath.Ext(name))
		}
		if mimeType == "" {
			mimeType = map[string]string{"photo": "image/jpeg", "video": "video/mp4", "voice": "audio/ogg", "sticker": "image/webp"}[kind]
		}
		if kind == "document" && strings.HasPrefix(mimeType, "audio/") {
			kind = "audio"
		}
		if name == "" {
			name = map[string]string{"photo": "Фото", "sticker": "Стикер", "voice": "Голосовое сообщение", "video": "Видео", "document": "Файл", "audio": "Аудио"}[kind]
		}
		name = strings.Map(func(r rune) rune {
			if r < 32 || strings.ContainsRune("/\\:*?\"<>|", r) || r >= 0x202a && r <= 0x202e || r >= 0x2066 && r <= 0x2069 {
				return '_'
			}
			return r
		}, name)
		if len([]rune(name)) > 140 {
			name = string([]rune(name)[:140])
		}
		var size any
		if n, ok := number(a["size"]); ok && n > 0 {
			size = n
		}
		duration, _ := number(a["duration"])
		seconds := float64(max(0, duration))
		if kind == "voice" {
			seconds /= 1000
		}
		meta := fields{"index": i, "kind": kind, "name": name, "size": size, "duration": seconds}
		if mimeType != "" {
			meta["mimeType"] = mimeType
		}
		files = append(files, meta)
		refs = append(refs, fields{"index": i, "type": typ, "url": text(a["url"]), "baseUrl": text(a["baseUrl"]),
			"fileId": identifier(a["fileId"]), "videoId": identifier(a["videoId"])})
	}
	return files, refs
}

var allowedAssets = []string{
	"max.ru", "oneme.ru", "ok.ru", "okcdn.ru", "mycdn.me", "userapi.com",
	"vkuserphoto.ru", "vkuseraudio.ru", "vkuser.net", "vk-cdn.net",
}

func assetURL(value string) (*url.URL, error) {
	u, err := url.Parse(value)
	if err == nil && u.Scheme == "https" && u.User == nil && u.Port() == "" && u.Fragment == "" {
		for _, suffix := range allowedAssets {
			host := strings.ToLower(u.Hostname())
			if host == suffix || strings.HasSuffix(host, "."+suffix) {
				return u, nil
			}
		}
	}
	return nil, errors.New("Untrusted MAX media URL")
}

var httpClient = &http.Client{Timeout: 45 * time.Second, CheckRedirect: rejectRedirect}
var streamHTTP = &http.Client{Timeout: 10 * time.Minute, CheckRedirect: rejectRedirect}

func rejectRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

func (c *Client) assetClient(fallback *http.Client) *http.Client {
	if c.mediaHTTP != nil {
		return c.mediaHTTP
	}
	return fallback
}

func transferAsset(ctx context.Context, client *http.Client, method, value string, body io.Reader, size int64, headers map[string]string, dst io.Writer, limit int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	u, err := assetURL(value)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return errors.New("Invalid MAX media request")
	}
	req.ContentLength = size
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	response, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("MAX media unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return errors.New("MAX media unavailable")
	}
	if response.ContentLength > limit {
		return core.ErrMediaTooLarge
	}
	n, err := io.Copy(dst, io.LimitReader(response.Body, limit))
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil || (response.ContentLength > 0 && response.ContentLength != n) {
		return errors.New("Incomplete MAX media transfer")
	}
	if n == limit {
		if extra, err := io.CopyN(io.Discard, response.Body, 1); extra != 0 || err != io.EOF {
			return core.ErrMediaTooLarge
		}
	}
	if n == 0 && method == http.MethodGet {
		return core.ErrInvalidMedia
	}
	return nil
}

func (c *Client) httpAsset(raw string) ([]byte, error) {
	var data bytes.Buffer
	err := transferAsset(c.ctx, c.assetClient(httpClient), http.MethodGet, raw, nil, 0, nil, &data, mediaLimit)
	return data.Bytes(), err
}

func (c *Client) assetResult(raw string) (fields, error) {
	data, err := c.httpAsset(raw)
	if err != nil {
		return nil, err
	}
	return fields{"base64": base64.StdEncoding.EncodeToString(data)}, nil
}

func (c *Client) prepareAvatar(input fields) (string, error) {
	if c.closed || c.ctx.Err() != nil || !c.ready || c.w == nil {
		return "", errors.New("MAX is offline")
	}
	chat, err := c.chat(input)
	if err != nil {
		return "", err
	}
	value := c.chats[identifier(chat)]
	if value == nil {
		result, err := c.w.invoke(c.ctx, 48, fields{"chatIds": []int64{chat}})
		if err != nil {
			return "", err
		}
		for _, item := range list(result["chats"]) {
			if candidate := object(item); identifier(candidate["id"]) == identifier(chat) {
				value = candidate
				break
			}
		}
	}
	return c.avatarSource(value), nil
}

// An incoming contact update can replace the photo without a new chat snapshot.
// Never use a random member's photo for a group without its own icon.
func (c *Client) avatarSource(value fields) string {
	if peer := c.dialogPeer(value); peer != "" {
		if raw := text(c.contacts[peer]["baseUrl"]); raw != "" {
			return raw
		}
	}
	return text(value["baseIconUrl"])
}

type mediaReference struct {
	chat, mid, index int64
	ref              fields
	descriptor       []byte
}

func (c *Client) reference(chat int64, input fields) (mediaReference, error) {
	mid, err := c.message(chat, input["id"])
	if err != nil {
		return mediaReference{}, err
	}
	var index int64
	if input["index"] != nil {
		var ok bool
		index, ok = number(input["index"])
		if !ok || index < 0 || index >= 20 {
			return mediaReference{}, errors.New("Invalid attachment index")
		}
	}
	m, err := c.history.Get(identifier(chat), identifier(mid))
	if err != nil {
		return mediaReference{}, err
	}
	ref := attachmentRef(m, index)
	if ref == nil {
		return mediaReference{}, errors.New("MAX attachment not found")
	}
	descriptor, err := json.Marshal(ref)
	return mediaReference{chat, mid, index, ref, descriptor}, err
}

func (c *Client) checkReference(r mediaReference) error {
	c.drainEvents()
	current, err := c.history.Get(identifier(r.chat), identifier(r.mid))
	if err != nil {
		return err
	}
	ref := attachmentRef(current, r.index)
	if ref == nil {
		return errors.New("MAX attachment not found")
	}
	if descriptor, err := json.Marshal(ref); err != nil || !bytes.Equal(descriptor, r.descriptor) {
		return errors.New("MAX attachment changed")
	}
	return nil
}

func (c *Client) download(chat int64, input fields) (fields, error) {
	r, err := c.reference(chat, input)
	if err != nil {
		return nil, err
	}
	identity := []string{identifier(chat), identifier(r.mid), string(r.descriptor)}
	if c.restored || c.session.Account != "" {
		if data, ok := c.media.Read(c.restored, identity...); ok {
			return fields{"base64": base64.StdEncoding.EncodeToString(data)}, nil
		}
	}
	if !c.ready || c.w == nil || c.restored {
		return nil, errors.New("MAX is offline")
	}
	raw, err := c.downloadURL(c.ctx, chat, r.mid, r.ref)
	if err != nil {
		return nil, err
	}
	data, err := c.httpAsset(raw)
	if err != nil {
		return nil, err
	}
	if err := c.checkReference(r); err != nil {
		return nil, err
	}
	if c.session.Account != "" {
		c.media.Write(data, identity...)
	}
	return fields{"base64": base64.StdEncoding.EncodeToString(data)}, nil
}

func attachmentRef(m fields, index int64) fields {
	for _, raw := range list(m["_attachments"]) {
		ref := object(raw)
		if i, ok := number(ref["index"]); ok && i == index {
			return ref
		}
	}
	return nil
}

func (c *Client) downloadURL(ctx context.Context, chat, mid int64, ref fields) (string, error) {
	switch text(ref["type"]) {
	case "PHOTO":
		return text(ref["baseUrl"]), nil
	case "STICKER", "AUDIO":
		return text(ref["url"]), nil
	case "FILE", "VIDEO":
		op, key := uint16(88), "fileId"
		if ref["type"] == "VIDEO" {
			op, key = 83, "videoId"
		}
		id, ok := number(ref[key])
		if !ok || id <= 0 {
			return "", errors.New("Invalid MAX attachment")
		}
		asset, err := c.w.invoke(ctx, op, fields{"chatId": chat, "messageId": mid, key: id})
		if err != nil {
			return "", err
		}
		if flag(asset["unsafe"]) {
			return "", errors.New("Attachment is marked unsafe")
		}
		if key == "videoId" {
			return videoURL(asset), nil
		}
		return text(asset["url"]), nil
	default:
		return "", errors.New("MAX attachment not found")
	}
}

func (c *Client) upload(chat int64, input fields) (fields, error) {
	b, err := core.DecodeUpload(text(input["base64"]))
	if err != nil {
		return nil, err
	}
	return c.uploadMedia(c.ctx, chat, input, bytes.NewReader(b), int64(len(b)))
}

type uploadSource struct {
	reader io.ReaderAt
	size   int64
	header []byte
}

func (s uploadSource) body() io.Reader { return io.NewSectionReader(s.reader, 0, s.size) }

func (c *Client) uploadMedia(ctx context.Context, chat int64, input fields, src io.ReaderAt, size int64) (fields, error) {
	kind, name := text(input["kind"]), text(input["name"])
	caption := text(input["caption"])
	if len([]rune(caption)) > 1024 || len(name) < 1 || len(name) > 240 || strings.ContainsAny(name, "/\\\r\n\x00") || name == "." || name == ".." {
		return nil, errors.New("Invalid MAX upload")
	}
	if reply := text(input["reply"]); reply != "" {
		if _, err := c.message(chat, reply); err != nil {
			return nil, err
		}
	}
	// One complete Ogg page is sufficient even for a maximally laced Opus header.
	source := uploadSource{src, size, make([]byte, min(size, 27+255+255*255))}
	if _, err := io.ReadFull(source.body(), source.header); err != nil {
		return nil, core.ErrInvalidMedia
	}
	var err error
	ext := strings.ToLower(filepath.Ext(name))
	if kind == "" {
		kind = "document"
		if ext == ".jpg" || ext == ".jpeg" || ext == ".png" {
			kind = "photo"
		}
	}
	var attachment fields
	switch kind {
	case "photo":
		attachment, err = c.uploadPhoto(ctx, name, source)
	case "document", "audio":
		attachment, err = c.uploadFile(ctx, name, source)
	case "video":
		if ext != ".mp4" || !mp4Header(source.header, size) {
			return nil, errors.New("Expected an MP4 video")
		}
		attachment, err = c.uploadVideo(ctx, name, source, 0)
	case "voice":
		duration, ok := voiceDuration(input["duration"])
		if !ok || (ext != ".ogg" && ext != ".opus") || !core.OggOpusHeader(source.header) {
			return nil, errors.New("Voice requires OGG/Opus and a duration in seconds")
		}
		attachment, err = c.uploadVideo(ctx, name, source, duration)
	default:
		return nil, errors.New("Unsupported MAX upload kind")
	}
	if err != nil {
		return nil, err
	}
	return c.sendContext(ctx, chat, fields{"text": caption, "reply": input["reply"]}, []fields{attachment})
}

func (c *Client) uploadPhoto(ctx context.Context, name string, src uploadSource) (fields, error) {
	contentType := http.DetectContentType(src.header)
	if contentType != "image/jpeg" && contentType != "image/png" {
		return nil, errors.New("Invalid MAX photo")
	}
	res, err := c.w.invoke(ctx, 80, fields{"count": 1, "type": 0, "uploaderType": 0, "profile": false})
	if err != nil {
		return nil, err
	}
	address := text(res["url"])
	u, err := assetURL(address)
	if err != nil {
		return nil, err
	}
	var form bytes.Buffer
	w := multipart.NewWriter(&form)
	h := textproto.MIMEHeader{}
	h.Set("Content-Disposition", mime.FormatMediaType("form-data", map[string]string{"name": "file", "filename": name}))
	h.Set("Content-Type", contentType)
	if _, err := w.CreatePart(h); err != nil {
		return nil, err
	}
	split := form.Len()
	if err = w.Close(); err != nil {
		return nil, err
	}
	body := io.MultiReader(bytes.NewReader(form.Bytes()[:split]), src.body(), bytes.NewReader(form.Bytes()[split:]))
	raw, err := c.postMedia(ctx, address, body, src.size+int64(form.Len()), map[string]string{"Content-Type": w.FormDataContentType()}, attachmentID{})
	if err != nil {
		return nil, err
	}
	var result struct {
		Photos map[string]struct{ Token string }
	}
	if err = json.Unmarshal(raw, &result); err != nil {
		return nil, errors.New("Invalid MAX photo response")
	}
	id := u.Query().Get("photos")
	if id == "" {
		id = u.Query().Get("photoIds")
	}
	if id == "" && len(result.Photos) == 1 {
		for k := range result.Photos {
			id = k
		}
	}
	token := result.Photos[id].Token
	if token == "" {
		return nil, errors.New("MAX photo not confirmed")
	}
	return fields{"_type": "PHOTO", "photoToken": token}, nil
}

func (c *Client) uploadFile(ctx context.Context, name string, src uploadSource) (fields, error) {
	res, err := c.w.invoke(ctx, 87, fields{"count": 1, "type": 0, "uploaderType": 0, "profile": false})
	if err != nil {
		return nil, err
	}
	info := list(res["info"])
	if len(info) != 1 {
		return nil, errors.New("Invalid MAX upload response")
	}
	upload := object(info[0])
	id, ok := number(upload["fileId"])
	if !ok || id <= 0 {
		return nil, errors.New("Invalid MAX upload ID")
	}
	_, err = c.postMedia(ctx, text(upload["url"]), src.body(), src.size, map[string]string{
		"Content-Disposition": mime.FormatMediaType("attachment", map[string]string{"filename": name}),
		"Content-Range":       fmt.Sprintf("0-%d/%d", src.size-1, src.size),
	}, attachmentID{c.w, "fileId", id})
	if err != nil {
		return nil, err
	}
	return fields{"_type": "FILE", "fileId": id}, nil
}

func videoURL(asset fields) string {
	if direct := text(asset["url"]); direct != "" {
		return direct
	}
	var quality int
	var selected string
	for k, value := range asset {
		pt, ok := strings.CutPrefix(strings.ToUpper(k), "MP4_")
		if !ok {
			continue
		}
		q, err := strconv.Atoi(pt)
		if raw := text(value); err == nil && q > quality && raw != "" {
			quality, selected = q, raw
		}
	}
	if selected != "" {
		return selected
	}
	if raw := text(asset["dynamicUrl"]); raw != "" {
		return raw
	}
	return text(asset["dynamic_url"])
}

func voiceDuration(v any) (int64, bool) {
	// Preserve integer representations accepted by legacy MAX callers.
	if n, ok := number(v); ok {
		v = n
	}
	ms, ok := core.MediaDurationMS(v, 2147483647)
	return ms, ok && ms > 0
}

func mp4(b []byte) bool { return mp4Header(b, int64(len(b))) }
func mp4Header(b []byte, total int64) bool {
	if len(b) < 16 || string(b[4:8]) != "ftyp" {
		return false
	}
	size := int64(binary.BigEndian.Uint32(b))
	return size >= 16 && size <= total && size%4 == 0
}

func (c *Client) uploadVideo(ctx context.Context, name string, src uploadSource, voiceMS int64) (fields, error) {
	params := fields{"count": 1, "type": 0, "uploaderType": 0, "profile": false}
	if voiceMS > 0 {
		params["type"], params["uploaderType"] = 2, 1
	}
	res, err := c.w.invoke(ctx, 82, params)
	if err != nil {
		return nil, err
	}
	info := list(res["info"])
	if len(info) != 1 {
		return nil, errors.New("Invalid MAX upload response")
	}
	item := object(info[0])
	id, ok := number(item["videoId"])
	token := text(item["token"])
	if !ok || id <= 0 || token == "" {
		return nil, errors.New("Invalid MAX upload ID or token")
	}
	headers := map[string]string{
		"Content-Disposition": mime.FormatMediaType("attachment", map[string]string{"filename": name}),
		"Content-Range":       fmt.Sprintf("bytes 0-%d/%d", src.size-1, src.size),
	}
	if voiceMS > 0 {
		headers["Content-Type"] = "application/octet-stream"
		headers["User-Agent"] = "OKMessages/26.37.1%20%28Linux%3B%20Chrome%3B%201080x1920%201.0x%29"
	}
	var confirmation attachmentID
	if voiceMS == 0 {
		confirmation = attachmentID{c.w, "videoId", id}
	}
	_, err = c.postMedia(ctx, text(item["url"]), src.body(), src.size, headers, confirmation)
	if err != nil {
		return nil, err
	}
	if voiceMS > 0 {
		return fields{"_type": "AUDIO", "token": token, "duration": voiceMS, "wave": make([]byte, 80)}, nil
	}
	return fields{"_type": "VIDEO", "videoId": id, "token": token, "videoType": 0}, nil
}
