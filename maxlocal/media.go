package maxlocal

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const mediaLimit = 24 << 20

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

var httpClient = &http.Client{Timeout: 45 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func (c *Client) httpAsset(method, value string, body io.Reader, headers map[string]string, limit int64) ([]byte, error) {
	u, err := assetURL(value)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(c.ctx, method, u.String(), body)
	if err != nil {
		return nil, errors.New("Invalid MAX media request")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	client := c.mediaHTTP
	if client == nil {
		client = httpClient
	}
	response, err := client.Do(req)
	if err != nil {
		return nil, errors.New("MAX media unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK || response.ContentLength > limit {
		return nil, errors.New("MAX media unavailable")
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil || int64(len(data)) > limit {
		return nil, errors.New("MAX media size limit")
	}
	return data, nil
}

func (c *Client) assetResult(raw string) (fields, error) {
	data, err := c.httpAsset(http.MethodGet, raw, nil, nil, mediaLimit)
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

func (c *Client) download(chat int64, input fields) (fields, error) {
	mid, err := c.message(chat, input["id"])
	if err != nil {
		return nil, err
	}
	index := int64(0)
	if input["index"] != nil {
		var ok bool
		index, ok = number(input["index"])
		if !ok || index < 0 || index >= 20 {
			return nil, errors.New("Invalid attachment index")
		}
	}
	m, err := c.history.Get(identifier(chat), identifier(mid))
	if err != nil {
		return nil, err
	}
	if ref := attachmentRef(m, index); ref != nil {
		descriptor, err := json.Marshal(ref)
		if err != nil {
			return nil, err
		}
		identity := []string{identifier(chat), identifier(mid), string(descriptor)}
		if c.restored || c.session.Account != "" {
			if data, ok := c.media.Read(c.restored, identity...); ok {
				return fields{"base64": base64.StdEncoding.EncodeToString(data)}, nil
			}
		}
		if !c.ready || c.w == nil {
			return nil, errors.New("MAX is offline")
		}
		raw, err := c.downloadURL(chat, mid, ref)
		if err != nil {
			return nil, err
		}
		data, err := c.httpAsset(http.MethodGet, raw, nil, nil, mediaLimit)
		if err != nil {
			return nil, err
		}
		c.drainEvents()
		current, err := c.history.Get(identifier(chat), identifier(mid))
		if err != nil {
			return nil, err
		}
		if currentRef := attachmentRef(current, index); currentRef == nil {
			return nil, errors.New("MAX attachment not found")
		} else if currentDescriptor, err := json.Marshal(currentRef); err != nil || !bytes.Equal(descriptor, currentDescriptor) {
			return nil, errors.New("MAX attachment changed")
		}
		if c.session.Account != "" {
			c.media.Write(data, identity...)
		}
		return fields{"base64": base64.StdEncoding.EncodeToString(data)}, nil
	}
	return nil, errors.New("MAX attachment not found")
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

func (c *Client) downloadURL(chat, mid int64, ref fields) (string, error) {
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
		asset, err := c.w.invoke(c.ctx, op, fields{"chatId": chat, "messageId": mid, key: id})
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
	kind, name, encoded := text(input["kind"]), text(input["name"]), text(input["base64"])
	caption := text(input["caption"])
	if len([]rune(caption)) > 1024 || len(encoded) > base64.StdEncoding.EncodedLen(mediaLimit) ||
		len(name) < 1 || len(name) > 240 || strings.ContainsAny(name, "/\\\r\n\x00") || name == "." || name == ".." {
		return nil, errors.New("Invalid MAX upload")
	}
	if reply := text(input["reply"]); reply != "" {
		if _, err := c.message(chat, reply); err != nil {
			return nil, err
		}
	}
	b, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil || len(b) == 0 || len(b) > mediaLimit {
		return nil, errors.New("Invalid MAX upload data")
	}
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
		attachment, err = c.uploadPhoto(name, b)
	case "document", "audio":
		attachment, err = c.uploadFile(name, b)
	case "video":
		if ext != ".mp4" || !mp4(b) {
			return nil, errors.New("Expected an MP4 video")
		}
		attachment, err = c.uploadVideo(name, b, 0)
	case "voice":
		duration, ok := voiceDuration(input["duration"])
		if !ok || (ext != ".ogg" && ext != ".opus") || !oggOpus(b) {
			return nil, errors.New("Voice requires OGG/Opus and a duration in seconds")
		}
		attachment, err = c.uploadVideo(name, b, duration)
	default:
		return nil, errors.New("Unsupported MAX upload kind")
	}
	if err != nil {
		return nil, err
	}
	return c.send(chat, fields{"text": caption, "reply": input["reply"]}, []fields{attachment})
}

func (c *Client) uploadPhoto(name string, b []byte) (fields, error) {
	contentType := http.DetectContentType(b)
	if contentType != "image/jpeg" && contentType != "image/png" {
		return nil, errors.New("Invalid MAX photo")
	}
	res, err := c.w.invoke(c.ctx, 80, fields{"count": 1, "type": 0, "uploaderType": 0, "profile": false})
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
	part, err := w.CreatePart(h)
	if err != nil {
		return nil, err
	}
	if _, err = part.Write(b); err != nil {
		return nil, err
	}
	if err = w.Close(); err != nil {
		return nil, err
	}
	raw, err := c.httpAsset(http.MethodPost, address, &form, map[string]string{"Content-Type": w.FormDataContentType()}, 1<<20)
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

func (c *Client) uploadFile(name string, b []byte) (fields, error) {
	res, err := c.w.invoke(c.ctx, 87, fields{"count": 1, "type": 0, "uploaderType": 0, "profile": false})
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
	_, err = c.httpAsset(http.MethodPost, text(upload["url"]), bytes.NewReader(b), map[string]string{
		"Content-Disposition": mime.FormatMediaType("attachment", map[string]string{"filename": name}),
		"Content-Range":       fmt.Sprintf("0-%d/%d", len(b)-1, len(b)),
	}, 1<<20)
	if err != nil {
		return nil, err
	}
	if err := c.waitAttachment("fileId", id); err != nil {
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
	seconds, ok := v.(float64)
	if !ok {
		if n, isNumber := v.(json.Number); isNumber {
			var err error
			seconds, err = n.Float64()
			ok = err == nil
		} else if n, whole := number(v); whole {
			seconds, ok = float64(n), true
		}
	}
	if !ok || math.IsNaN(seconds) || seconds < 0.001 || seconds > 2147483.647 {
		return 0, false
	}
	return int64(math.Round(seconds * 1000)), true
}

func oggOpus(b []byte) bool {
	if len(b) < 27 || string(b[:4]) != "OggS" || b[4] != 0 || b[5]&2 == 0 || b[26] == 0 {
		return false
	}
	start := 27 + int(b[26])
	return len(b) >= start+19 && b[27] >= 19 &&
		string(b[start:start+8]) == "OpusHead" && b[start+8] == 1 && b[start+9] != 0
}

func mp4(b []byte) bool {
	if len(b) < 16 || string(b[4:8]) != "ftyp" {
		return false
	}
	size := int(binary.BigEndian.Uint32(b))
	return size >= 16 && size <= len(b) && size%4 == 0
}

func (c *Client) uploadVideo(name string, b []byte, voiceMS int64) (fields, error) {
	params := fields{"count": 1, "type": 0, "uploaderType": 0, "profile": false}
	if voiceMS > 0 {
		params["type"], params["uploaderType"] = 2, 1
	}
	res, err := c.w.invoke(c.ctx, 82, params)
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
		"Content-Range":       fmt.Sprintf("bytes 0-%d/%d", len(b)-1, len(b)),
	}
	if voiceMS > 0 {
		headers["Content-Type"] = "application/octet-stream"
		headers["User-Agent"] = "OKMessages/26.37.1%20%28Linux%3B%20Chrome%3B%201080x1920%201.0x%29"
	}
	_, err = c.httpAsset(http.MethodPost, text(item["url"]), bytes.NewReader(b), headers, 1<<20)
	if err != nil {
		return nil, err
	}
	if voiceMS > 0 {
		return fields{"_type": "AUDIO", "token": token, "duration": voiceMS, "wave": make([]byte, 80)}, nil
	}
	if err = c.waitAttachment("videoId", id); err != nil {
		return nil, err
	}
	return fields{"_type": "VIDEO", "videoId": id, "token": token, "videoType": 0}, nil
}

func (c *Client) waitAttachment(key string, id int64) error {
	timeout := time.NewTimer(45 * time.Second)
	defer timeout.Stop()
	heartbeat := time.NewTicker(20 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return c.ctx.Err()
		case <-c.w.done:
			return errors.New("MAX disconnected")
		case <-timeout.C:
			return errors.New("MAX upload confirmation timed out")
		case <-heartbeat.C:
			if _, err := c.w.invoke(c.ctx, 1, fields{"interactive": false}); err != nil {
				return err
			}
		case f := <-c.w.events:
			if n, ok := number(f.body[key]); f.opcode == 136 && ok && n == id {
				return nil
			}
			c.event(f)
		}
	}
}
