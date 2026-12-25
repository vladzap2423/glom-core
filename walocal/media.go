package walocal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"
	"unicode/utf16"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/vladzap2423/pingvela-core/core"
)

const mediaLimit = core.MediaLimit

var tooLarge = core.ErrMediaTooLarge

type downloadLimitKey struct{}

type cappedMediaTransport struct{}

type cappedBody struct {
	io.ReadCloser
	left int64
}

func (body *cappedBody) Read(buf []byte) (int, error) {
	if int64(len(buf)) > body.left+1 {
		buf = buf[:body.left+1]
	}
	n, err := body.ReadCloser.Read(buf)
	if int64(n) > body.left {
		return 0, tooLarge
	}
	body.left -= int64(n)
	return n, err
}

func (cappedMediaTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	limit, ok := req.Context().Value(downloadLimitKey{}).(int64)
	if ok || req.Method == http.MethodPost {
		if !ok {
			// Bound the JSON acknowledgement parsed by whatsmeow.
			limit = 1 << 20
		}
		if resp.ContentLength > limit+1024 {
			resp.Body.Close()
			return nil, tooLarge
		}
		resp.Body = &cappedBody{ReadCloser: resp.Body, left: limit + 1024}
	}
	return resp, nil
}

func binary(bytes []byte) map[string]string {
	return map[string]string{"base64": base64.StdEncoding.EncodeToString(bytes)}
}

func (c *Client) download(ctx context.Context, jid types.JID, input map[string]any) (any, error) {
	return c.fetchMedia(ctx, jid, input, nil)
}

func (c *Client) fetchMedia(ctx context.Context, jid types.JID, input map[string]any, dst core.StreamFile) (any, error) {
	limit := int64(mediaLimit)
	if dst != nil {
		limit = core.StreamLimit
	}
	if index := input["index"]; index != nil {
		if _, err := decimal(index, 0, 0); err != nil {
			return nil, invalid
		}
	}
	id := str(input["id"])
	item, err := c.stored(jid, id)
	if err != nil {
		return nil, err
	}
	message, err := original(item)
	if err != nil {
		return nil, err
	}
	media := attachment(message)
	if media.part == nil || message.GetImageMessage().GetViewOnce() || message.GetVideoMessage().GetViewOnce() || message.GetAudioMessage().GetViewOnce() {
		return nil, errors.New("NOT_FOUND")
	}
	if media.part.GetFileLength() > uint64(limit) {
		return nil, tooLarge
	}
	expiration := uint32(0)
	if details, ok := media.part.(interface{ GetContextInfo() *waE2E.ContextInfo }); ok {
		expiration = details.GetContextInfo().GetExpiration()
	}
	stamp, _ := item["time"].(float64)
	expires := time.UnixMilli(int64(stamp)).Add(time.Duration(expiration) * time.Second)
	if expiration > 0 && !time.Now().Before(expires) {
		return nil, errors.New("NOT_FOUND")
	}
	serialized := str(item["_proto"])
	descriptor := sha256.Sum256([]byte(serialized))
	identity := []string{jid.String(), id, hex.EncodeToString(descriptor[:])}
	c.messageMu.Lock()
	current, err := c.stored(jid, id)
	if err != nil || str(current["_proto"]) != serialized {
		c.messageMu.Unlock()
		return nil, errors.New("NOT_FOUND")
	}
	c.stateMu.Lock()
	own := c.own
	var cached []byte
	var hit bool
	if (c.restored || !own.IsEmpty()) && expiration == 0 {
		cached, hit = c.media.Read(c.restored, identity...)
	}
	c.stateMu.Unlock()
	c.messageMu.Unlock()
	if hit {
		if dst != nil {
			if media.part.GetFileLength() > 0 && media.part.GetFileLength() != uint64(len(cached)) {
				return nil, core.ErrInvalidMedia
			}
			return nil, writeCached(ctx, dst, cached)
		}
		return binary(cached), nil
	}
	if c.restored || c.wa == nil || !c.wa.IsLoggedIn() || (dst != nil && (!c.wa.IsConnected() || own.IsEmpty())) {
		return nil, errors.New("NOT_AUTHORIZED")
	}
	ctx = context.WithValue(ctx, downloadLimitKey{}, limit)
	var data []byte
	if dst != nil {
		wa := c.wa
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(c.ctx, cancel)
		defer stop()
		c.mu.Unlock()
		err = downloadFile(ctx, wa, media.part, dst)
		c.mu.Lock()
		if c.closed || c.ctx.Err() != nil || wa != c.wa {
			return nil, core.ErrClosed
		}
	} else {
		data, err = c.wa.Download(ctx, media.part)
	}
	if err != nil {
		return nil, err
	}
	if len(data) > mediaLimit {
		return nil, tooLarge
	}
	c.messageMu.Lock()
	defer c.messageMu.Unlock()
	current, err = c.stored(jid, id)
	if err != nil || str(current["_proto"]) != serialized || (expiration > 0 && !time.Now().Before(expires)) {
		return nil, errors.New("NOT_FOUND")
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.own != own || own.IsEmpty() {
		return nil, errors.New("NOT_AUTHORIZED")
	}
	if dst != nil {
		return nil, ctx.Err()
	}
	if expiration == 0 {
		c.media.Write(data, identity...)
	}
	return binary(data), nil
}

func avatarURL(u *url.URL) bool {
	if u == nil || u.Scheme != "https" || u.User != nil || (u.Port() != "" && u.Port() != "443") {
		return false
	}
	host := strings.ToLower(u.Hostname())
	for _, domain := range []string{"whatsapp.net", "whatsapp.com", "fbcdn.net"} {
		if host == domain || strings.HasSuffix(host, "."+domain) {
			return true
		}
	}
	return false
}

func (c *Client) avatar(ctx context.Context, jid types.JID) (any, error) {
	info, err := c.wa.GetProfilePictureInfo(ctx, jid, &whatsmeow.GetProfilePictureParams{Preview: true})
	if err != nil {
		return nil, err
	}
	if info == nil || info.URL == "" {
		return nil, errors.New("NOT_FOUND")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, info.URL, nil)
	if err != nil || !avatarURL(req.URL) {
		return nil, errors.New("INVALID_MEDIA_URL")
	}
	client := http.Client{CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) > 3 || !avatarURL(req.URL) {
			return errors.New("INVALID_MEDIA_URL")
		}
		return nil
	}}
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.New("DOWNLOAD_FAILED")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, errors.New("DOWNLOAD_FAILED")
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, mediaLimit+1))
	if err != nil {
		return nil, err
	}
	if len(data) > mediaLimit {
		return nil, tooLarge
	}
	if !strings.HasPrefix(http.DetectContentType(data), "image/") {
		return nil, core.ErrInvalidMedia
	}
	return binary(data), nil
}

func mediaSeconds(value any) (uint32, error) {
	if value == nil {
		return 0, nil
	}
	ms, ok := core.MediaDurationMS(value, 86400000)
	if !ok {
		return 0, invalid
	}
	return uint32((ms + 999) / 1000), nil
}

func (c *Client) upload(ctx context.Context, jid types.JID, input map[string]any) (any, error) {
	data, err := core.DecodeUpload(str(input["base64"]))
	if err != nil {
		return nil, err
	}
	return c.sendMedia(ctx, jid, input, data, func(media whatsmeow.MediaType) (whatsmeow.UploadResponse, error) {
		return c.wa.Upload(ctx, data, media)
	}, data)
}

func (c *Client) sendMedia(ctx context.Context, jid types.JID, input map[string]any, header []byte,
	upload func(whatsmeow.MediaType) (whatsmeow.UploadResponse, error), cacheData []byte) (any, error) {
	name, kind := str(input["name"]), str(input["kind"])
	if name == "" || len(name) > 240 || name != strings.TrimSpace(name) || strings.HasPrefix(name, ".") ||
		strings.HasSuffix(name, ".") || strings.ContainsAny(name, `/\:<>"|?*`) || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return nil, invalid
	}
	caption := str(input["caption"])
	if len(utf16.Encode([]rune(caption))) > 1024 {
		return nil, invalid
	}
	duration, err := mediaSeconds(input["duration"])
	if err != nil {
		return nil, err
	}
	if kind == "" {
		kind = "document"
	}
	detected := http.DetectContentType(header)
	var media whatsmeow.MediaType
	switch kind {
	case "photo":
		if detected != "image/jpeg" && detected != "image/png" {
			return nil, core.ErrInvalidMedia
		}
		media = whatsmeow.MediaImage
	case "video", "animation":
		if detected != "video/mp4" {
			return nil, core.ErrInvalidMedia
		}
		media = whatsmeow.MediaVideo
	case "audio":
		if !strings.HasPrefix(detected, "audio/") && detected != "application/ogg" {
			return nil, core.ErrInvalidMedia
		}
		media = whatsmeow.MediaAudio
	case "voice":
		if duration == 0 || !core.OggOpusHeader(header) {
			return nil, core.ErrInvalidMedia
		}
		detected, media = "audio/ogg; codecs=opus", whatsmeow.MediaAudio
	case "document":
		media = whatsmeow.MediaDocument
	default:
		return nil, errors.New("UNSUPPORTED")
	}
	reply, err := c.reply(jid, input)
	if err != nil {
		return nil, err
	}
	owner := c.ownJID()
	result, err := upload(media)
	if err != nil {
		return nil, err
	}
	message := &waE2E.Message{}
	url, path, mime, length := proto.String(result.URL), proto.String(result.DirectPath), proto.String(detected), proto.Uint64(result.FileLength)
	key, hash, encryptedHash := result.MediaKey, result.FileSHA256, result.FileEncSHA256
	switch media {
	case whatsmeow.MediaImage:
		message.ImageMessage = &waE2E.ImageMessage{URL: url, DirectPath: path, Mimetype: mime, FileLength: length,
			MediaKey: key, FileSHA256: hash, FileEncSHA256: encryptedHash, Caption: proto.String(caption), ContextInfo: reply}
	case whatsmeow.MediaVideo:
		message.VideoMessage = &waE2E.VideoMessage{URL: url, DirectPath: path, Mimetype: mime, FileLength: length,
			MediaKey: key, FileSHA256: hash, FileEncSHA256: encryptedHash, Caption: proto.String(caption), ContextInfo: reply,
			Seconds: proto.Uint32(duration), GifPlayback: proto.Bool(kind == "animation"), StreamingSidecar: result.StreamingSidecar}
	case whatsmeow.MediaAudio:
		message.AudioMessage = &waE2E.AudioMessage{URL: url, DirectPath: path, Mimetype: mime, FileLength: length,
			MediaKey: key, FileSHA256: hash, FileEncSHA256: encryptedHash, ContextInfo: reply,
			Seconds: proto.Uint32(duration), PTT: proto.Bool(kind == "voice"), StreamingSidecar: result.StreamingSidecar}
	case whatsmeow.MediaDocument:
		message.DocumentMessage = &waE2E.DocumentMessage{URL: url, DirectPath: path, Mimetype: mime, FileLength: length,
			MediaKey: key, FileSHA256: hash, FileEncSHA256: encryptedHash, FileName: proto.String(name),
			Caption: proto.String(caption), ContextInfo: reply}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if owner.IsEmpty() || owner != c.ownJID() || !c.wa.IsConnected() || !c.wa.IsLoggedIn() {
		return nil, errors.New("NOT_AUTHORIZED")
	}
	if reply != nil {
		if current, err := c.reply(jid, input); err != nil || !proto.Equal(reply, current) {
			return nil, errors.New("NOT_FOUND")
		}
	}
	resultSent, err := c.recordSent(ctx, jid, message)
	if err != nil {
		return nil, err
	}
	if sent, ok := resultSent.(map[string]any); ok {
		c.cacheSentMedia(jid, str(sent["id"]), owner, message, cacheData)
	}
	return resultSent, nil
}

// Cache only the exact persisted, non-expiring outgoing message. The identity
// must match download's descriptor and the account must still be active.
func (c *Client) cacheSentMedia(jid types.JID, id string, owner types.JID, message *waE2E.Message, data []byte) {
	if c.media == nil || owner.IsEmpty() || id == "" || len(data) == 0 || len(data) > mediaLimit {
		return
	}
	part := attachment(message).part
	if part == nil || part.GetFileLength() != uint64(len(data)) {
		return
	}
	if details, ok := part.(interface{ GetContextInfo() *waE2E.ContextInfo }); ok && details.GetContextInfo().GetExpiration() != 0 {
		return
	}
	if message.GetImageMessage().GetViewOnce() || message.GetVideoMessage().GetViewOnce() || message.GetAudioMessage().GetViewOnce() {
		return
	}
	if hashed, ok := part.(interface{ GetFileSHA256() []byte }); ok {
		sum := sha256.Sum256(data)
		if !bytes.Equal(hashed.GetFileSHA256(), sum[:]) {
			return
		}
	} else {
		return
	}
	c.messageMu.Lock()
	defer c.messageMu.Unlock()
	item, err := c.stored(jid, id)
	if err != nil || item["_own"] != true {
		return
	}
	storedMessage, err := original(item)
	if err != nil || !proto.Equal(storedMessage, message) {
		return
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.own.ToNonAD() != owner || c.restored {
		return
	}
	descriptor := sha256.Sum256([]byte(str(item["_proto"])))
	c.media.Write(data, jid.String(), id, hex.EncodeToString(descriptor[:]))
}
