package walocal

import (
	"bytes"
	"context"
	"errors"
	"io"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"

	"github.com/vladzap2423/pingvela-core/core"
)

var _ core.StreamProvider = (*Client)(nil)

// whatsmeow uses multiple local passes for hashing, sidecars and decryption.
// HTTP cancellation alone would leave these running until the end of the file.
type transferFile struct {
	core.StreamFile
	ctx context.Context
}

func (f transferFile) Read(p []byte) (int, error) {
	if err := f.ctx.Err(); err != nil {
		return 0, err
	}
	return f.StreamFile.Read(p)
}

func (f transferFile) ReadAt(p []byte, offset int64) (int, error) {
	if err := f.ctx.Err(); err != nil {
		return 0, err
	}
	return f.StreamFile.ReadAt(p, offset)
}

func (f transferFile) Write(p []byte) (int, error) {
	if err := f.ctx.Err(); err != nil {
		return 0, err
	}
	return f.StreamFile.Write(p)
}

func (f transferFile) WriteAt(p []byte, offset int64) (int, error) {
	if err := f.ctx.Err(); err != nil {
		return 0, err
	}
	return f.StreamFile.WriteAt(p, offset)
}

// net/http may close a request body. The caller owns the scratch file.
func (f transferFile) Close() error { return nil }

func (c *Client) streamDestination(ctx context.Context, in map[string]any) (types.JID, error) {
	if err := ctx.Err(); err != nil {
		return types.EmptyJID, err
	}
	if c.closed || c.ctx.Err() != nil {
		return types.EmptyJID, errors.New("CLOSED")
	}
	return c.destination(in)
}

func (c *Client) UploadStream(ctx context.Context, in map[string]any, src core.StreamFile, size int64) (any, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	jid, err := c.streamDestination(ctx, in)
	if err != nil {
		return nil, err
	}
	if c.restored || c.wa == nil || !c.wa.IsConnected() || !c.wa.IsLoggedIn() || c.ownJID().IsEmpty() {
		return nil, errors.New("NOT_AUTHORIZED")
	}
	return c.uploadFile(ctx, jid, in, src, size, unlockedUpload{c, c.wa})
}

type readerUploader interface {
	UploadReader(context.Context, io.Reader, io.ReadWriteSeeker, whatsmeow.MediaType) (whatsmeow.UploadResponse, error)
}

func (c *Client) uploadFile(ctx context.Context, jid types.JID, in map[string]any, src core.StreamFile, size int64, wa readerUploader) (any, error) {
	if size > core.StreamLimit {
		return nil, tooLarge
	}
	if size <= 0 || src == nil || in["base64"] != nil {
		return nil, invalid
	}
	info, err := src.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() != size {
		return nil, invalid
	}
	reader := io.NewSectionReader(transferFile{src, ctx}, 0, size)
	// Includes a complete maximum-size Ogg page for Opus validation.
	header := make([]byte, min(size, 64<<10))
	if _, err := reader.ReadAt(header, 0); err != nil {
		return nil, err
	}
	return c.sendMedia(ctx, jid, in, header, func(media whatsmeow.MediaType) (whatsmeow.UploadResponse, error) {
		// Keep the source intact on failure. Never let whatsmeow fall back to os.CreateTemp.
		temp, err := src.NewTemp(size + 26) // CBC padding and 10-byte MAC
		if err != nil {
			return whatsmeow.UploadResponse{}, err
		}
		defer temp.Close()
		result, err := wa.UploadReader(ctx, reader, transferFile{temp, ctx}, media)
		if err != nil {
			return result, err
		}
		if result.FileLength != uint64(size) || result.DirectPath == "" || len(result.MediaKey) != 32 ||
			len(result.FileSHA256) != 32 || len(result.FileEncSHA256) != 32 {
			return result, errors.New("UPLOAD_FAILED")
		}
		return result, nil
	}, nil)
}

func (c *Client) DownloadStream(ctx context.Context, in map[string]any, dst core.StreamFile) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	jid, err := c.streamDestination(ctx, in)
	if err != nil {
		return err
	}
	if dst == nil {
		return invalid
	}
	_, err = c.fetchMedia(ctx, jid, in, dst)
	if err != nil {
		_ = dst.Truncate(0)
	}
	return err
}

type fileDownloader interface {
	DownloadToFile(context.Context, whatsmeow.DownloadableMessage, whatsmeow.File) error
}

func downloadFile(ctx context.Context, wa fileDownloader, part mediaPart, dst core.StreamFile) error {
	// Supported chats use encrypted media. Never select the SDK's unencrypted
	// branch on a missing or duplicated encrypted digest.
	if part.GetDirectPath() == "" || len(part.GetMediaKey()) != 32 || len(part.GetFileSHA256()) != 32 ||
		len(part.GetFileEncSHA256()) != 32 || bytes.Equal(part.GetFileSHA256(), part.GetFileEncSHA256()) {
		return core.ErrInvalidMedia
	}
	if err := wa.DownloadToFile(ctx, part, transferFile{dst, ctx}); err != nil {
		return err
	}
	info, err := dst.Stat()
	if err != nil {
		return err
	}
	if info.Size() > core.StreamLimit {
		return tooLarge
	}
	if info.Size() <= 0 || (part.GetFileLength() != 0 && uint64(info.Size()) != part.GetFileLength()) {
		return core.ErrInvalidMedia
	}
	_, err = dst.Seek(0, io.SeekStart)
	return err
}

func writeCached(ctx context.Context, dst core.StreamFile, cached []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	n, err := dst.Write(cached)
	if err != nil {
		return err
	}
	if n != len(cached) {
		return io.ErrShortWrite
	}
	_, err = dst.Seek(0, io.SeekStart)
	return err
}

// The network transfer can run for minutes. Keep the lock for validation
// and final send only. sendMedia revalidates the owner and reply afterwards.
type unlockedUpload struct {
	client    *Client
	transport readerUploader
}

func (u unlockedUpload) UploadReader(ctx context.Context, r io.Reader, dst io.ReadWriteSeeker, kind whatsmeow.MediaType) (whatsmeow.UploadResponse, error) {
	c := u.client
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()
	c.mu.Unlock()
	res, err := u.transport.UploadReader(ctx, r, dst, kind)
	c.mu.Lock()
	if c.closed || c.ctx.Err() != nil {
		return whatsmeow.UploadResponse{}, core.ErrClosed
	}
	return res, err
}
