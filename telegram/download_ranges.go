package telegram

import (
	"context"
	"encoding/base64"
	"io"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
)

// TDLib's partially downloaded native file may be sparse. Read only ranges
// confirmed by TDLib and never reuse a local path or file_id across launches.
const telegramRangeSize int64 = 2 << 20

func telegramRangeTag(token string, size int64) string {
	return "tg1:" + token + ":" + dec(size)
}

func (c *Client) downloadRanges(ctx context.Context, file obj, sink core.ResumeSink, nativePath *string) error {
	fileID, size, token := integer(file["id"]), integer(file["size"]), fingerprint(file)
	pos, savedTag := sink.Prefix()
	tag := telegramRangeTag(token, size)
	if fileID <= 0 || size <= 0 || size > core.StreamLimit || token == "" || pos < 0 || pos >= size ||
		(pos != 0 && tag != savedTag) {
		return notFound
	}
	if err := sink.Truncate(pos); err != nil {
		return errStorage
	}
	if _, err := sink.Seek(pos, io.SeekStart); err != nil {
		return errStorage
	}
	defer func() {
		if ctx.Err() != nil {
			cancelCtx, cancel := context.WithTimeout(c.ctx, 2*time.Second)
			defer cancel()
			_, _ = c.td.Do(cancelCtx, "cancelDownloadFile", obj{"file_id": fileID, "only_if_pending": false})
		}
	}()
	for pos < size {
		if err := ctx.Err(); err != nil {
			return err
		}
		length := min(telegramRangeSize, size-pos)
		part, err := c.td.Do(ctx, "downloadFile", obj{"file_id": fileID, "priority": 16,
			"offset": pos, "limit": length, "synchronous": true})
		if err != nil {
			return err
		}
		if integer(part["id"]) != fileID || integer(part["size"]) != size ||
			fingerprint(part) != token || !c.authorized() {
			return notFound
		}
		local := object(part["local"])
		*nativePath = str(local["path"])
		if local["is_downloading_completed"] != true {
			prefix, e := c.td.Do(ctx, "getFileDownloadedPrefixSize", obj{"file_id": fileID, "offset": pos})
			if e != nil {
				return e
			}
			if integer(prefix["size"]) < length {
				return mediaFailed
			}
		}
		end := pos + length
		for pos < end {
			if e := ctx.Err(); e != nil {
				return e
			}
			n := min(int64(core.ChunkSize), end-pos)
			reply, e := c.td.Do(ctx, "readFilePart", obj{"file_id": fileID, "offset": pos, "count": n})
			if e != nil {
				return e
			}
			encoded := str(reply["data"])
			if len(encoded) != base64.StdEncoding.EncodedLen(int(n)) {
				return mediaFailed
			}
			buf, e := base64.StdEncoding.Strict().DecodeString(encoded)
			if e != nil || int64(len(buf)) != n {
				clear(buf)
				return mediaFailed
			}
			written, e := sink.Write(buf)
			clear(buf)
			if e != nil {
				return e
			}
			if int64(written) != n {
				return io.ErrShortWrite
			}
			pos += n
		}
		// The manager commits the last range only after mediaDownload has
		// rechecked access, expiry and the original message's attachment.
		if pos < size {
			if e := sink.Checkpoint(tag); e != nil {
				return e
			}
		}
	}
	_, err := sink.Seek(0, io.SeekStart)
	return err
}
