package maxlocal

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/vladzap2423/pingvela-core/core"
)

// The URL returned by downloadURL may rotate. Scope the validator to the
// original attachment and account without storing signed URLs or identifiers.
func resumeKey(account string, r mediaReference) string {
	return fmt.Sprintf("%x", sha256.Sum256(fmt.Appendf(nil, "%q/%d/%d/%d/%s", account, r.chat, r.mid, r.index, r.descriptor)))
}

func strongETag(tag string) bool {
	if len(tag) < 2 || len(tag) > 1024 || tag[0] != '"' || tag[len(tag)-1] != '"' {
		return false
	}
	for i := 1; i < len(tag)-1; i++ {
		if tag[i] <= ' ' || tag[i] == '"' || tag[i] == 127 {
			return false
		}
	}
	return true
}

func responseETag(h http.Header) string {
	if tags := h.Values("ETag"); len(tags) == 1 && strongETag(tags[0]) {
		return tags[0]
	}
	return ""
}

func validRange(res *http.Response, offset, total int64, tag string) bool {
	ranges := res.Header.Values("Content-Range")
	if len(ranges) != 1 || responseETag(res.Header) != tag {
		return false
	}
	_, size, ok := strings.Cut(ranges[0], "/")
	n, err := strconv.ParseInt(size, 10, 64)
	return ok && err == nil && n > offset && n <= core.StreamLimit && (total == -1 || total == n) &&
		ranges[0] == fmt.Sprintf("bytes %d-%d/%d", offset, n-1, n) &&
		(res.ContentLength == -1 || res.ContentLength == n-offset)
}

func resumeAsset(ctx context.Context, client *http.Client, raw string, dst core.ResumeSink, key string) error {
	u, err := assetURL(raw)
	if err != nil {
		return err
	}
	offset, saved := dst.Prefix()
	scope, rest, _ := strings.Cut(saved, ":")
	length, tag, _ := strings.Cut(rest, ":")
	total, parseErr := strconv.ParseInt(length, 10, 64)
	if offset != 0 && (scope != key || parseErr != nil || !strongETag(tag) ||
		offset < 0 || offset >= core.StreamLimit || (total != -1 && (total <= offset || total > core.StreamLimit))) {
		if err := dst.ResetPrefix(); err != nil {
			return err
		}
		offset = 0
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return errors.New("Invalid MAX media request")
		}
		req.Header.Set("Accept-Encoding", "identity")
		if offset > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
			req.Header.Set("If-Range", tag)
		}
		res, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return errors.New("MAX media unavailable")
		}
		// Only one fallback to an unconditional GET, before appending any bytes.
		if offset > 0 && (res.StatusCode == 416 || res.StatusCode == 412 ||
			(res.StatusCode == 206 && !validRange(res, offset, total, tag))) {
			res.Body.Close()
			if err := dst.ResetPrefix(); err != nil {
				return err
			}
			offset = 0
			continue
		}
		defer res.Body.Close()
		if enc := res.Header.Get("Content-Encoding"); enc != "" && !strings.EqualFold(enc, "identity") {
			return core.ErrInvalidMedia
		}
		switch {
		case res.StatusCode == http.StatusOK && len(res.Header.Values("Content-Range")) == 0:
			if err := dst.ResetPrefix(); err != nil {
				return err
			}
			offset = 0
			total = res.ContentLength
			tag = responseETag(res.Header)
		case res.StatusCode == http.StatusPartialContent && offset > 0:
			_, size, _ := strings.Cut(res.Header.Get("Content-Range"), "/")
			total, _ = strconv.ParseInt(size, 10, 64)
		default:
			return errors.New("MAX media unavailable")
		}
		if total > core.StreamLimit {
			return core.ErrMediaTooLarge
		}
		checkpoint := ""
		if tag != "" {
			checkpoint = fmt.Sprintf("%s:%d:%s", key, total, tag)
		}
		return copyAsset(ctx, dst, res.Body, offset, total, checkpoint)
	}
}

func copyAsset(ctx context.Context, dst core.ResumeSink, body io.Reader, offset, total int64, checkpoint string) error {
	limit := int64(core.StreamLimit)
	if total >= 0 {
		limit = total
	}
	for offset < limit {
		size := min(limit-offset, 1<<20)
		n, err := io.Copy(dst, io.LimitReader(body, size))
		offset += n
		if checkpoint != "" && n > 0 && offset < limit {
			if saveErr := dst.Checkpoint(checkpoint); saveErr != nil {
				return saveErr
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil || (n < size && total >= 0) {
			return errors.New("Incomplete MAX media transfer")
		}
		if n < size {
			break
		}
	}
	if offset == limit {
		if extra, err := io.CopyN(io.Discard, body, 1); extra != 0 || err != io.EOF {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if offset == core.StreamLimit {
				return core.ErrMediaTooLarge
			}
			return core.ErrInvalidMedia
		}
	}
	if offset == 0 {
		return core.ErrInvalidMedia
	}
	return ctx.Err()
}
