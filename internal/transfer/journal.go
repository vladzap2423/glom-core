package transfer

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	_ "github.com/mutecomm/go-sqlcipher/v4"
	"github.com/vladzap2423/pingvela-core/core"
	"github.com/vladzap2423/pingvela-core/internal/sqlfile"
)

// The journal is independent of messages.db and intentionally excluded from
// backups. SQLCipher commits offsets and authenticated block references
// together after the corresponding encrypted files have been flushed.
const resumeLifetime = 24 * time.Hour
const journalName = "transfers.db"

type savedJob struct {
	State, Owner, Revision, Failure string
	Upload                          bool
	Meta                            fields
	Size, Expires                   int64
	Result                          any
}

func openJournal(dir string, scope core.Scope, key []byte) (*journal, error) {
	if len(key) != 32 || scope.Source == "" || scope.Slot == "" {
		return nil, invalid
	}
	path := filepath.Join(dir, journalName)
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		fi, e := os.Lstat(path + suffix)
		if e != nil && !os.IsNotExist(e) || e == nil && !fi.Mode().IsRegular() {
			return nil, storage
		}
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("pingvela/transfer/v1/" + scope.Source + "/" + scope.Slot))
	u := sqlfile.URL(path)
	db, e := sql.Open("sqlite3", u.String()+"?_pragma_key=x'"+hex.EncodeToString(mac.Sum(nil))+"'&_busy_timeout=5000&_foreign_keys=1")
	if e != nil {
		return nil, storage
	}
	db.SetMaxOpenConns(1)
	var cipher string
	if err := db.QueryRow("pragma cipher_version").Scan(&cipher); err != nil || cipher == "" {
		db.Close()
		return nil, storage
	}
	_, e = db.Exec(`pragma temp_store=memory;pragma secure_delete=on;pragma auto_vacuum=FULL;
 pragma journal_mode=WAL; pragma synchronous=FULL;
 create table if not exists transfers(id text primary key, snapshot blob not null,saved integer not null default 0, touched integer not null default 0, tag text not null default '');
 create table if not exists pieces(job text references transfers(id) on delete cascade,part integer not null,ref text not null,primary key(job,part)) without rowid;`)
	if e != nil {
		db.Close()
		return nil, storage
	}
	j, err := openBlocks(db, dir, scope, key)
	if err != nil {
		db.Close()
		return nil, storage
	}
	return j, nil
}

// NewPersistent is used only for live, exclusively locked profiles.
func NewPersistent(p core.Provider, scope core.Scope, dir string, key []byte) (*Manager, error) {
	m, err := New(p, scope, dir)
	if err != nil {
		return nil, err
	}
	m.journal, err = openJournal(dir, scope, key)
	if err == nil {
		err = m.restore()
	}
	if err != nil {
		m.stop()
		if m.journal != nil {
			_ = m.journal.close()
		}
		return nil, storage
	}
	m.arm()
	return m, nil
}

func (m *Manager) restore() error {
	rows, e := m.journal.db.Query("select id,snapshot,saved,tag,touched from transfers order by id")
	if e != nil {
		return e
	}
	defer rows.Close()
	var expired []string
	var interrupted []*job
	for rows.Next() {
		var r savedJob
		var raw []byte
		var touched int64
		j := &job{journal: m.journal, restored: true}
		if e = rows.Scan(&j.id, &raw, &j.saved, &j.tag, &touched); e != nil {
			return e
		}
		if json.Unmarshal(raw, &r) != nil || r.Owner == "" || j.id == "" || j.saved < 0 || j.saved > core.StreamLimit || r.Size < 0 || r.Size > core.StreamLimit || (r.Upload && (r.Size == 0 || j.saved > r.Size)) {
			return storage
		}
		if _, err := m.scope.ChatID(stringField(r.Meta, "key")); err != nil {
			return storage
		}
		j.expires = time.UnixMilli(max(r.Expires, touched))
		if !j.expires.After(time.Now()) {
			expired = append(expired, j.id)
			continue
		}
		j.state, j.failure, j.result = r.State, r.Failure, r.Result
		j.owner, j.revision, j.upload, j.size, j.meta = r.Owner, r.Revision, r.Upload, r.Size, r.Meta
		switch j.state {
		case "sending":
			// A packet could have reached the server immediately before exit.
			j.state, j.failure = "uncertain", "SEND_UNCONFIRMED"
			interrupted = append(interrupted, j)
		case "downloading":
			j.state = "paused"
		case "ready":
			if j.saved == 0 || j.saved != j.size {
				return storage
			}
		case "staging", "sent", "uncertain", "paused", "failed":
		default:
			return storage
		}
		m.jobs[j.id] = j
	}
	if e = rows.Err(); e != nil {
		return e
	}
	if e = rows.Close(); e != nil {
		return e
	}
	for _, id := range expired {
		if e = m.journal.remove(id); e != nil {
			return e
		}
	}
	for _, j := range interrupted {
		if e = j.persist(true); e != nil {
			return e
		}
	}
	return nil
}
func stringField(in fields, k string) string { s, _ := in[k].(string); return s }
func (d *journal) remove(id string) error {
	tx, e := d.db.Begin()
	if e != nil {
		return storage
	}
	defer tx.Rollback()
	old, e := unlinkParts(tx, id)
	if e != nil {
		return e
	}
	if _, e = tx.Exec("delete from transfers where id=?", id); e != nil || tx.Commit() != nil {
		return storage
	}
	d.discard(old)
	return nil
}
func (j *job) touch() {
	life := lifetime
	if j.journal != nil {
		life = resumeLifetime
	}
	j.expires = time.Now().Add(life)
}
func (j *job) persist(clearData bool) error {
	if j.journal == nil {
		return nil
	}
	b, e := json.Marshal(savedJob{State: j.state, Owner: j.owner, Revision: j.revision, Failure: j.failure, Upload: j.upload, Meta: j.meta, Size: j.size, Expires: j.expires.UnixMilli(), Result: j.result})
	if e != nil {
		return storage
	}
	tx, e := j.journal.db.Begin()
	if e != nil {
		return storage
	}
	defer tx.Rollback()
	if _, e = tx.Exec("insert into transfers(id,snapshot) values(?,?) on conflict(id) do update set snapshot=excluded.snapshot", j.id, b); e != nil {
		return storage
	}
	var old []string
	if clearData {
		if old, e = unlinkParts(tx, j.id); e != nil {
			return storage
		}
		if _, e = tx.Exec("update transfers set saved=0,tag='' where id=?", j.id); e != nil {
			return storage
		}
	}
	if e = tx.Commit(); e != nil {
		return storage
	}
	if clearData {
		j.journal.discard(old)
		j.saved = 0
		j.tag = ""
	}
	return nil
}

func (d *journal) append(id string, offset int64, tag string, src io.ReaderAt, n int64) error {
	if n < 1 || offset < 0 || n > core.StreamLimit-offset || len(tag) > 4096 {
		return invalid
	}
	tx, err := d.db.Begin()
	if err != nil {
		return storage
	}
	defer tx.Rollback()
	r, err := tx.Exec("update transfers set saved=?,tag=?,touched=? where id=? and saved=?", offset+n, tag, time.Now().Add(resumeLifetime).UnixMilli(), id, offset)
	if err != nil {
		return storage
	}
	if count, e := r.RowsAffected(); e != nil || count != 1 {
		return storage
	}
	var created, old []string
	// Errors before commit leave the previous generation active. In case
	// commit itself fails, let startup reconcile any ambiguous references.
	defer func() { d.discard(created) }()
	buf := make([]byte, core.ChunkSize)
	defer clear(buf)
	for written := int64(0); written < n; {
		part, skip := (offset+written)/core.ChunkSize, (offset+written)%core.ChunkSize
		if skip != 0 {
			var previous string
			if tx.QueryRow("select ref from pieces where job=? and part=?", id, part).Scan(&previous) != nil {
				return storage
			}
			old = append(old, previous)
			prefix, e := d.readPart(id, part, previous)
			if e != nil || int64(len(prefix)) != skip {
				return storage
			}
			copy(buf, prefix)
			clear(prefix)
		}
		amount := min(n-written, core.ChunkSize-skip)
		if count, e := src.ReadAt(buf[skip:skip+amount], written); e != nil || int64(count) != amount {
			return storage
		}
		ref, e := d.writePart(id, part, buf[:skip+amount])
		if e != nil {
			return e
		}
		created = append(created, ref)
		if _, err = tx.Exec("insert or replace into pieces(job,part,ref) values(?,?,?)", id, part, ref); err != nil {
			return storage
		}
		written += amount
	}
	if dir, e := d.root.Open("."); e == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	created = nil
	if tx.Commit() != nil {
		return storage
	}
	d.discard(old)
	return nil
}
func (j *job) copySaved(dst io.Writer, n int64) error {
	if n < 0 || n > j.saved {
		return invalid
	}
	if n == 0 {
		return nil
	}
	rows, e := j.journal.db.Query("select part,ref from pieces where job=? order by part", j.id)
	if e != nil {
		return storage
	}
	defer rows.Close()
	var copied int64
	for copied < n && rows.Next() {
		var part int64
		var ref string
		if rows.Scan(&part, &ref) != nil || part != copied/core.ChunkSize {
			return storage
		}
		data, e := j.journal.readPart(j.id, part, ref)
		if e != nil || int64(len(data)) != min(j.saved-copied, int64(core.ChunkSize)) {
			return storage
		}
		size := min(n-copied, int64(len(data)))
		k, err := dst.Write(data[:size])
		clear(data)
		if err != nil || int64(k) != size {
			return storage
		}
		copied += size
	}
	if rows.Err() != nil || copied != n {
		return storage
	}
	return nil
}

func (j *job) loadFile(ctx context.Context, dir string) error {
	if j.file != nil {
		return nil
	}
	limit := int64(maxScratch)
	if j.upload {
		limit = j.size
	}
	f, err := newScratch(ctx, dir, limit)
	if err != nil {
		return err
	}
	if j.saved > 0 {
		if err := j.copySaved(f, j.saved); err != nil {
			f.Close()
			return err
		}
	}
	j.file = f
	return nil
}
func (j *job) closeFile() error {
	if j.file == nil {
		return nil
	}
	e := j.file.Close()
	j.file = nil
	return e
}

type downloadSink struct {
	*scratch
	db      *journal
	id, tag string
	saved   int64
}

func (w *downloadSink) Prefix() (int64, string) { return w.saved, w.tag }
func (w *downloadSink) ResetPrefix() error {
	tx, e := w.db.db.Begin()
	if e != nil {
		return storage
	}
	defer tx.Rollback()
	old, e := unlinkParts(tx, w.id)
	if e != nil {
		return storage
	}
	if _, e = tx.Exec("update transfers set tag='', saved=0 where id=?", w.id); e != nil {
		return storage
	}
	if tx.Commit() != nil {
		return storage
	}
	w.db.discard(old)
	w.saved, w.tag = 0, ""
	if err := w.Truncate(0); err != nil {
		return err
	}
	_, e = w.Seek(0, io.SeekStart)
	return e
}
func (w *downloadSink) Checkpoint(tag string) error {
	_, size := w.progress()
	if size < w.saved || size > core.StreamLimit || (w.saved > 0 && w.tag != tag) {
		return storage
	}
	if size == w.saved {
		return nil
	}
	n := size - w.saved
	if err := w.db.append(w.id, w.saved, tag, io.NewSectionReader(w, w.saved, n), n); err != nil {
		return err
	}
	w.tag, w.saved = tag, size
	return nil
}

func (m *Manager) identity() (string, error) {
	p, ok := m.Provider.(core.StreamOwner)
	if !ok {
		return "", errors.New("UNSUPPORTED")
	}
	ctx, cancel := context.WithTimeout(m.ctx, 8*time.Second)
	defer cancel()
	owner, err := p.StreamOwner(ctx)
	if err != nil || owner == "" {
		return "", errors.New("NOT_AUTHORIZED")
	}
	return owner, nil
}
func (m *Manager) revision(in fields) (string, error) {
	if p, ok := m.Provider.(core.StreamRevision); ok {
		ctx, cancel := context.WithTimeout(m.ctx, 8*time.Second)
		defer cancel()
		v, err := p.StreamRevision(ctx, in)
		if err != nil {
			return "", errors.New("NOT_FOUND")
		}
		return v, nil
	}
	return "", nil
}
func (m *Manager) verify(j *job) error {
	if j.journal == nil {
		return nil
	}
	owner, e := m.identity()
	if e != nil {
		return e
	}
	if owner != j.owner {
		return missing
	}
	if j.revision != "" {
		rev, err := m.revision(j.meta)
		if err != nil || rev != j.revision {
			return errors.New("ATTACHMENT_CHANGED")
		}
	}
	return nil
}
func (m *Manager) list() (any, error) {
	items := []fields{}
	if len(m.jobs) == 0 {
		return items, nil
	}
	owner, e := m.identity()
	if e != nil {
		return nil, e
	}
	for _, j := range m.jobs {
		if j.journal != nil && j.owner == owner {
			items = append(items, status(j))
		}
	}
	return items, nil
}
func (m *Manager) resume(j *job, in fields) (any, error) {
	if j.journal == nil {
		return nil, conflict
	}
	if err := m.verify(j); err != nil {
		return nil, err
	}
	if j.state == "paused" {
		// Only a provider-validated tag makes a partial remote object reusable.
		if j.saved > 0 && j.tag == "" {
			if err := j.persist(true); err != nil {
				return nil, err
			}
		}
		if err := j.loadFile(m.ctx, m.dir); err != nil {
			return nil, err
		}
		if err := m.launch(j); err != nil {
			return nil, err
		}
	}
	r := status(j)
	if j.state == "staging" || j.state == "ready" {
		n := j.saved
		if !j.upload {
			n = 0
			if in["offset"] != nil {
				n = number(in["offset"])
			}
		}
		h := sha256.New()
		if err := j.copySaved(h, n); err != nil {
			return nil, err
		}
		r["prefixSha256"] = hex.EncodeToString(h.Sum(nil))
		if err := j.persist(false); err != nil {
			return nil, err
		}
	}
	j.restored = false
	return r, nil
}
