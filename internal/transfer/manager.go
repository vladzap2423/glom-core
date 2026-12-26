package transfer

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"io"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/vladzap2423/pingvela-core/core"
)

const lifetime = 5 * time.Minute
const maxActive = 3

var conflict = errors.New("TRANSFER_STATE")
var missing = errors.New("TRANSFER_NOT_FOUND")

type fields = map[string]any

type job struct {
	journal                    *journal
	owner, revision, tag       string
	saved                      int64
	restored                   bool
	id, state, failure         string
	meta                       fields
	upload, cancelled, release bool
	file                       *scratch
	size                       int64
	result                     any
	cancel                     context.CancelFunc
	expires                    time.Time
}

type Manager struct {
	journal *journal
	core.Provider
	provider core.StreamProvider
	scope    core.Scope
	dir      string
	ctx      context.Context
	stop     context.CancelFunc
	mu       sync.Mutex
	jobs     map[string]*job
	timer    *time.Timer
	worker   sync.WaitGroup
	authBusy int
}

// New runs only after the caller has acquired the exclusive profile lock.
func New(p core.Provider, scope core.Scope, dir string) (*Manager, error) {
	if err := clean(dir); err != nil {
		return nil, err
	}
	ctx, stop := context.WithCancel(context.Background())
	stream, _ := p.(core.StreamProvider)
	return &Manager{Provider: p, provider: stream, scope: scope, dir: dir, ctx: ctx, stop: stop, jobs: make(map[string]*job)}, nil
}

// Stop interrupts provider I/O before Session.Close waits for outstanding calls.
func (m *Manager) Stop() { m.stop() }

func (m *Manager) Close() error {
	m.stop()
	m.mu.Lock()
	if m.timer != nil {
		m.timer.Stop()
	}
	m.mu.Unlock()
	m.worker.Wait()
	m.mu.Lock()
	defer m.mu.Unlock()
	var err error
	for _, j := range m.jobs {
		err = errors.Join(err, j.closeFile())
	}
	if m.journal != nil {
		err = errors.Join(err, m.journal.close())
	}
	return errors.Join(err, m.Provider.Close())
}
func (m *Manager) drop(j *job) error {
	if j.journal != nil {
		if err := j.journal.remove(j.id); err != nil {
			return err
		}
	}
	delete(m.jobs, j.id)
	j.meta = nil
	return j.closeFile()
}
func (m *Manager) expire() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.timer = nil
	if m.ctx.Err() != nil {
		return
	}
	for _, j := range m.jobs {
		if j.cancel == nil && !time.Now().Before(j.expires) {
			_ = m.drop(j)
		}
	}
	m.arm()
}
func (m *Manager) arm() {
	if len(m.jobs) > 0 && m.timer == nil && m.ctx.Err() == nil {
		m.timer = time.AfterFunc(time.Minute, m.expire)
	}
}

func number(x any) int64 {
	switch v := x.(type) {
	case float64:
		if float64(int64(v)) == v {
			return int64(v)
		}
	case int64:
		return v
	case int:
		return int64(v)
	}
	return -1
}

func (m *Manager) Call(op string, in fields) (any, error) {
	switch op {
	case "transferList", "transferResume", "uploadStart", "uploadChunk", "uploadFinish", "downloadStart", "downloadChunk", "transferStatus", "transferCancel", "transferClose":
	case "auth":
		// Do not allow sign-out / re-pairing in the middle of an upload.
		if in["op"] != "poll" {
			m.mu.Lock()
			for _, j := range m.jobs {
				if (j.state == "staging" && j.journal == nil) || j.cancel != nil {
					m.mu.Unlock()
					return nil, errors.New("TRANSFER_BUSY")
				}
			}
			logout := in["op"] == "logout" || in["op"] == "forget"
			for _, j := range m.jobs {
				if j.journal != nil && (in["op"] == "begin" || in["op"] == "answer") {
					j.restored = true
				}
				if logout || j.journal == nil && (in["op"] == "begin" || in["op"] == "answer") {
					if err := m.drop(j); err != nil {
						m.mu.Unlock()
						return nil, err
					}
				}
			}
			m.authBusy++
			m.mu.Unlock()
			defer func() { m.mu.Lock(); m.authBusy--; m.mu.Unlock() }()
		}
		return m.Provider.Call(op, in)
	default:
		return m.Provider.Call(op, in)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ctx.Err() != nil {
		return nil, core.ErrClosed
	}
	if m.provider == nil {
		return nil, errors.New("UNSUPPORTED")
	}
	if m.authBusy != 0 {
		return nil, errors.New("TRANSFER_BUSY")
	}
	if op == "transferList" {
		return m.list()
	}
	if op == "uploadStart" || op == "downloadStart" {
		return m.start(op == "uploadStart", in)
	}
	id, _ := in["transferId"].(string)
	j := m.jobs[id]
	if j == nil {
		return nil, missing
	}
	j.touch()
	if op == "transferResume" {
		return m.resume(j, in)
	}
	if j.restored {
		if owner, err := m.identity(); err != nil || owner != j.owner {
			return nil, missing
		}
		if op != "transferStatus" && op != "transferClose" && op != "transferCancel" {
			return nil, errors.New("TRANSFER_RESUME_REQUIRED")
		}
	}
	switch op {
	case "transferCancel":
		if j.cancel != nil {
			j.cancelled = true
			j.cancel()
		} else if j.state == "staging" || j.state == "ready" || j.state == "paused" {
			if j.journal != nil {
				if err := j.journal.remove(j.id); err != nil {
					return nil, err
				}
				j.journal = nil
			}
			j.state = "cancelled"
			if err := j.closeFile(); err != nil {
				return nil, err
			}
		}
	case "transferClose":
		if j.cancel != nil && j.cancelled {
			// A cancelling worker owns the file until the provider returns.
			j.release = true
			return fields{"ok": true}, nil
		}
		if j.cancel != nil {
			return nil, conflict
		}
		return fields{"ok": true}, m.drop(j)
	case "uploadChunk":
		encoded, _ := in["base64"].(string)
		if len(encoded) > base64.StdEncoding.EncodedLen(core.ChunkSize) {
			return nil, core.ErrMediaTooLarge
		}
		data, err := base64.StdEncoding.Strict().DecodeString(encoded)
		if err != nil {
			return nil, invalid
		}
		defer clear(data)
		if _, err := appendBytes(j, number(in["offset"]), data); err != nil {
			return nil, err
		}
	case "uploadFinish":
		// Retrying finish only observes the first attempt.
		if !j.upload {
			return nil, conflict
		}
		if j.state == "staging" {
			if _, size := j.progress(); size != j.size {
				return nil, errors.New("TRANSFER_INCOMPLETE")
			}
			if err := m.verify(j); err != nil {
				return nil, err
			}
			if err := m.launch(j); err != nil {
				return nil, err
			}
		}
	case "downloadChunk":
		offset := number(in["offset"])
		data, err := readBytes(j, offset)
		if err != nil {
			return nil, err
		}
		defer clear(data)
		return fields{"offset": offset, "base64": base64.StdEncoding.EncodeToString(data), "eof": offset+int64(len(data)) == j.size}, nil
	}
	return status(j), nil
}

func (m *Manager) start(upload bool, in fields) (any, error) {
	if len(m.jobs) >= maxActive || m.authBusy != 0 {
		return nil, errors.New("TRANSFER_BUSY")
	}
	key, _ := in["key"].(string)
	if _, err := m.scope.ChatID(key); err != nil {
		return nil, invalid
	}
	if _, ok := in["base64"]; ok {
		return nil, invalid
	}
	limit := int64(maxScratch)
	if upload {
		name, _ := in["name"].(string)
		limit = number(in["size"])
		if limit > core.StreamLimit {
			return nil, core.ErrMediaTooLarge
		}
		if name == "" || len(name) > 240 || limit <= 0 ||
			strings.TrimSpace(name) != name || strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".") ||
			strings.ContainsAny(name, `/\:<>"|?*`) || strings.IndexFunc(name, unicode.IsControl) >= 0 {
			return nil, invalid
		}
		switch in["kind"] {
		case nil, "", "document", "photo", "video", "audio", "voice":
		case "animation":
			if m.scope.Source != "WhatsApp" {
				return nil, invalid
			}
		default:
			return nil, invalid
		}
	} else if id, _ := in["id"].(string); id == "" || len(id) > 512 || (in["index"] != nil && number(in["index"]) < 0) {
		return nil, invalid
	}
	j := &job{id: rand.Text(), upload: upload, state: "staging", meta: in}
	if upload {
		j.size = limit
	}
	if m.journal != nil && in["resumable"] != false {
		owner, err := m.identity()
		if err != nil {
			return nil, err
		}
		j.journal, j.owner = m.journal, owner
		if !upload {
			revision, err := m.revision(in)
			if err != nil {
				return nil, err
			}
			if revision == "" {
				j.journal = nil
			} else {
				j.revision = revision
			}
		}
	}
	j.touch()
	if !upload || j.journal == nil {
		if err := j.loadFile(m.ctx, m.dir); err != nil {
			return nil, err
		}
	}
	var err error
	if upload {
		err = j.persist(false)
	} else {
		err = m.launch(j)
	}
	if err != nil {
		_ = j.closeFile()
		return nil, err
	}
	m.jobs[j.id] = j
	m.arm()
	return status(j), nil
}

func (j *job) progress() (int64, int64) {
	if j.file == nil {
		return 0, j.saved
	}
	return j.file.progress()
}

func status(j *job) fields {
	pos, n := j.progress()
	count := n
	if j.upload && j.state != "staging" {
		count = pos
	}
	if j.state == "sent" || j.state == "ready" {
		count = j.size
	}
	r := fields{"transferId": j.id, "state": j.state, "size": j.size, "bytes": count, "chunkSize": core.ChunkSize}
	r["direction"] = "download"
	if j.upload {
		r["direction"] = "upload"
	}
	r["resumable"] = j.journal != nil
	r["expiresAt"] = j.expires.UnixMilli()
	for _, k := range []string{"key", "name", "id", "index", "kind"} {
		if v, ok := j.meta[k]; ok {
			r[k] = v
		}
	}
	if j.result != nil {
		r["result"] = j.result
	}
	if j.failure != "" {
		r["error"] = j.failure
	}
	return r
}

func (m *Manager) launch(j *job) error {
	previous, previousFailure := j.state, j.failure
	j.failure = ""
	j.state = "downloading"
	if j.upload {
		j.state = "sending"
	}
	if err := j.persist(false); err != nil {
		j.state, j.failure = previous, previousFailure
		return err
	}
	ctx, cancel := context.WithTimeout(m.ctx, 15*time.Minute)
	j.cancel = cancel
	m.worker.Go(func() {
		defer cancel()
		var result any
		var err error
		var sink *downloadSink
		if j.upload {
			// Materialize the committed prefix off the caller's thread.
			m.mu.Lock()
			f := j.file
			m.mu.Unlock()
			if f == nil {
				f, err = newScratch(m.ctx, m.dir, j.size)
				if err == nil {
					err = j.copySaved(f, j.size)
				}
				m.mu.Lock()
				j.file = f
				m.mu.Unlock()
			}
			if err == nil {
				_, err = f.Seek(0, io.SeekStart)
			}
			if err == nil {
				err = ctx.Err()
			}
			if err == nil {
				result, err = m.provider.UploadStream(ctx, j.meta, f, j.size)
			}
		} else {
			var dest core.StreamFile = j.file
			if j.journal != nil {
				sink = &downloadSink{j.file, j.journal, j.id, j.tag, j.saved}
				dest = sink
			}
			err = m.provider.DownloadStream(ctx, j.meta, dest)
			if err == nil && sink != nil {
				err = sink.Checkpoint(sink.tag)
			}
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		j.cancel = nil
		if j.release {
			_ = m.drop(j)
			return
		}
		j.touch()
		if j.upload {
			receipt, _ := result.(fields)
			id, _ := receipt["id"].(string)
			if err == nil && receipt["receipt"] == "accepted" && id != "" {
				j.state = "sent"
				j.result = result
			} else {
				j.state = "uncertain"
				j.failure = "SEND_UNCONFIRMED"
			}
		} else {
			if sink != nil {
				j.saved, j.tag = sink.saved, sink.tag
			}
			_, n := j.progress()
			switch {
			case j.cancelled:
				j.state = "cancelled"
			case errors.Is(err, core.ErrMediaTooLarge) || n > core.StreamLimit:
				j.state = "failed"
				j.failure = "TOO_LARGE"
			case j.journal != nil && (ctx.Err() != nil || err != nil):
				j.state = "paused"
				j.failure = "DOWNLOAD_INTERRUPTED"
			case ctx.Err() != nil:
				j.state = "cancelled"
			case err != nil || n == 0:
				j.state = "failed"
				j.failure = "DOWNLOAD_FAILED"
			default:
				j.state = "ready"
				j.size = n
				j.failure = ""
			}
		}
		if j.state == "cancelled" && j.journal != nil {
			if j.journal.remove(j.id) == nil {
				j.journal = nil
			}
		} else if e := j.persist(j.state != "ready" && j.state != "paused"); e != nil {
			if j.upload {
				j.state = "uncertain"
				j.failure = "SEND_UNCONFIRMED"
				j.result = nil
			} else {
				j.state = "failed"
				j.failure = "TRANSFER_STORAGE"
			}
		}
		if j.state != "ready" || j.journal != nil {
			_ = j.closeFile()
		}
	})
	return nil
}

func appendBytes(j *job, offset int64, b []byte) (int64, error) {
	if j.restored || j.state != "staging" || !j.upload {
		return 0, conflict
	}
	_, n := j.progress()
	if offset != n {
		return n, errors.New("TRANSFER_OFFSET")
	}
	if len(b) == 0 || len(b) > core.ChunkSize || int64(len(b)) > j.size-n {
		return n, invalid
	}
	if j.journal != nil {
		if err := j.journal.append(j.id, n, "", bytes.NewReader(b), int64(len(b))); err != nil {
			return n, err
		}
		j.saved += int64(len(b))
		return j.saved, nil
	}
	written, err := j.file.Write(b)
	return n + int64(written), err
}
func readBytes(j *job, offset int64) ([]byte, error) {
	if j.restored || j.state != "ready" || j.upload {
		return nil, conflict
	}
	if offset < 0 || offset >= j.size {
		return nil, invalid
	}
	data := make([]byte, min(j.size-offset, core.ChunkSize))
	if j.journal != nil {
		for filled := 0; filled < len(data); {
			pos := offset + int64(filled)
			var ref string
			if err := j.journal.db.QueryRow("select ref from pieces where job=? and part=?", j.id, pos/core.ChunkSize).Scan(&ref); err != nil {
				return nil, storage
			}
			part, err := j.journal.readPart(j.id, pos/core.ChunkSize, ref)
			if err != nil || int64(len(part)) != min(int64(core.ChunkSize), j.size-(pos/core.ChunkSize)*core.ChunkSize) {
				return nil, storage
			}
			filled += copy(data[filled:], part[pos%core.ChunkSize:])
			clear(part)
			clear(part)
		}
		return data, nil
	}
	if _, err := j.file.ReadAt(data, offset); err != nil {
		return nil, err
	}
	return data, nil
}
func (m *Manager) WriteChunk(id string, offset int64, b []byte) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j := m.jobs[id]
	if j == nil {
		return 0, missing
	}
	j.touch()
	return appendBytes(j, offset, b)
}
func (m *Manager) ReadChunk(id string, offset int64) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j := m.jobs[id]
	if j == nil {
		return nil, missing
	}
	j.touch()
	return readBytes(j, offset)
}
