package core

import (
	"context"
	"io"
	"os"
)

// StreamLimit is the local, per-attachment ceiling; providers may have lower limits.
const StreamLimit = 256 << 20
const ChunkSize = 256 << 10

// StreamFile is a seekable, private scratch object. Stat never discloses a local path.
// The caller owns any extra scratch objects returned by NewTemp.
type StreamFile interface {
	io.ReadWriteSeeker
	io.ReaderAt
	io.WriterAt
	io.Closer
	Stat() (os.FileInfo, error)
	Truncate(size int64) error
	NewTemp(limit int64) (StreamFile, error)
}

// StreamProvider is optional. No fallback can materialize an entire large file.
type StreamProvider interface {
	UploadStream(context.Context, map[string]any, StreamFile, int64) (any, error)
	DownloadStream(context.Context, map[string]any, StreamFile) error
}

// ResumeSink holds a previously verified prefix on entry. Only checkpoint
// bytes from the same immutable object. A reset discards the prefix on disk.
type ResumeSink interface {
	StreamFile
	Prefix() (offset int64, tag string)
	Checkpoint(tag string) error
	ResetPrefix() error
}

// StreamOwner binds durable transfers to the signed-in identity, not just a slot.
type StreamOwner interface {
	StreamOwner(context.Context) (string, error)
}

// StreamRevision identifies the current downloadable attachment. An empty
// revision opts out of durable storage, for example for expiring messages.
type StreamRevision interface {
	StreamRevision(context.Context, map[string]any) (string, error)
}
