package transfer

import (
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
		err = errors.Join(err, m.drop(j))
	}
	return errors.Join(err, m.Provider.Close())
}
func (m *Manager) drop(j *job) error {
	delete(m.jobs, j.id)
	j.meta = nil
	return j.file.Close()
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
	case "uploadStart", "uploadChunk", "uploadFinish", "downloadStart", "downloadChunk", "transferStatus", "transferCancel", "transferClose":
	case "auth":
		// Do not allow sign-out / re-pairing in the middle of an upload.
		if in["op"] != "poll" {
			m.mu.Lock()
			for _, j := range m.jobs {
				if j.state == "staging" || j.cancel != nil {
					m.mu.Unlock()
					return nil, errors.New("TRANSFER_BUSY")
				}
			}
			if in["op"] == "logout" || in["op"] == "forget" || in["op"] == "begin" || in["op"] == "answer" {
				for _, j := range m.jobs {
					_ = m.drop(j)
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
	if op == "uploadStart" || op == "downloadStart" {
		return m.start(op == "uploadStart", in)
	}
	id, _ := in["transferId"].(string)
	j := m.jobs[id]
	if j == nil {
		return nil, missing
	}
	j.expires = time.Now().Add(lifetime)
	switch op {
	case "transferCancel":
		if j.cancel != nil {
			j.cancelled = true
			j.cancel()
		} else if j.state == "staging" || j.state == "ready" {
			j.state = "cancelled"
			if err := j.file.Close(); err != nil {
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
			if _, size := j.file.progress(); size != j.size {
				return nil, errors.New("TRANSFER_INCOMPLETE")
			}
			if _, err := j.file.Seek(0, io.SeekStart); err != nil {
				return nil, err
			}
			m.launch(j)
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
	file, err := newScratch(m.ctx, m.dir, limit)
	if err != nil {
		return nil, err
	}
	j := &job{id: rand.Text(), upload: upload, file: file, state: "staging", meta: in, expires: time.Now().Add(lifetime)}
	m.jobs[j.id] = j
	m.arm()
	if upload {
		j.size = limit
	} else {
		m.launch(j)
	}
	return status(j), nil
}

func status(j *job) fields {
	pos, n := j.file.progress()
	count := n
	if j.upload && j.state != "staging" {
		count = pos
	}
	if j.state == "sent" || j.state == "ready" {
		count = j.size
	}
	r := fields{"transferId": j.id, "state": j.state, "size": j.size, "bytes": count, "chunkSize": core.ChunkSize}
	if j.result != nil {
		r["result"] = j.result
	}
	if j.failure != "" {
		r["error"] = j.failure
	}
	return r
}

func (m *Manager) launch(j *job) {
	ctx, cancel := context.WithTimeout(m.ctx, 15*time.Minute)
	j.cancel = cancel
	j.state = "downloading"
	if j.upload {
		j.state = "sending"
	}
	m.worker.Go(func() {
		defer cancel()
		var result any
		var err error
		if j.upload {
			result, err = m.provider.UploadStream(ctx, j.meta, j.file, j.size)
		} else {
			err = m.provider.DownloadStream(ctx, j.meta, j.file)
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		j.meta = nil
		j.cancel = nil
		if j.release {
			_ = m.drop(j)
			return
		}
		j.expires = time.Now().Add(lifetime)
		if j.upload {
			// An interrupted send may already have reached the remote service.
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
			_, j.size = j.file.progress()
			switch {
			case ctx.Err() != nil:
				j.state = "cancelled"
			case errors.Is(err, core.ErrMediaTooLarge) || j.size > core.StreamLimit:
				j.state = "failed"
				j.failure = "TOO_LARGE"
			case err != nil || j.size == 0:
				j.state = "failed"
				j.failure = "DOWNLOAD_FAILED"
			default:
				j.state = "ready"
				return
			}
		}
		_ = j.file.Close()
	})
}

func appendBytes(j *job, offset int64, b []byte) (int64, error) {
	if j.state != "staging" || !j.upload {
		return 0, conflict
	}
	_, n := j.file.progress()
	if offset != n {
		return n, errors.New("TRANSFER_OFFSET")
	}
	if len(b) == 0 || len(b) > core.ChunkSize || int64(len(b)) > j.size-n {
		return n, invalid
	}
	written, err := j.file.Write(b)
	return n + int64(written), err
}
func readBytes(j *job, offset int64) ([]byte, error) {
	if j.state != "ready" || j.upload {
		return nil, conflict
	}
	if offset < 0 || offset >= j.size {
		return nil, invalid
	}
	data := make([]byte, min(j.size-offset, core.ChunkSize))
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
	j.expires = time.Now().Add(lifetime)
	return appendBytes(j, offset, b)
}
func (m *Manager) ReadChunk(id string, offset int64) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j := m.jobs[id]
	if j == nil {
		return nil, missing
	}
	j.expires = time.Now().Add(lifetime)
	return readBytes(j, offset)
}
