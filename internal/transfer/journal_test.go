package transfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
)

var testScope = core.Scope{Source: "test", Slot: "fixture"}
var testKey = bytes.Repeat([]byte{0xbb}, 32)
var payload = bytes.Repeat([]byte("private-file-contents/"), 18000)

const split = core.ChunkSize - 123

type resumeFake struct {
	streamFake
	owner, rev  string
	uploaded    []byte
	sends, gets int
	crash       bool
}

func (p *resumeFake) StreamOwner(context.Context) (string, error)            { return p.owner, nil }
func (p *resumeFake) StreamRevision(context.Context, fields) (string, error) { return p.rev, nil }
func (p *resumeFake) UploadStream(_ context.Context, _ fields, f core.StreamFile, size int64) (any, error) {
	p.sends++
	if p.crash {
		os.Exit(29)
	}
	b, err := io.ReadAll(f)
	if err != nil || int64(len(b)) != size {
		return nil, errors.New("bad size")
	}
	p.uploaded = b
	return fields{"receipt": "accepted", "id": "100"}, nil
}
func (p *resumeFake) DownloadStream(_ context.Context, _ fields, f core.StreamFile) error {
	p.gets++
	sink := f.(core.ResumeSink)
	n, tag := sink.Prefix()
	if p.gets == 1 {
		if _, err := f.Write(payload[:split]); err != nil {
			return err
		}
		if err := sink.Checkpoint("immutable"); err != nil {
			return err
		}
		if _, err := f.Write([]byte("uncommitted")); err != nil {
			return err
		}
		return io.ErrUnexpectedEOF
	}
	if n != split || tag != "immutable" {
		return errors.New("wrong prefix")
	}
	_, err := f.Write(payload[split:])
	return err
}
func persistent(t *testing.T, dir string, p *resumeFake) *Manager {
	t.Helper()
	m, err := NewPersistent(p, testScope, dir, testKey)
	if err != nil {
		t.Fatal(err)
	}
	return m
}
func saved(t *testing.T, m *Manager) []fields {
	t.Helper()
	r, e := m.Call("transferList", fields{})
	if e != nil {
		t.Fatal(e)
	}
	return r.([]fields)
}
func stage(t *testing.T, m *Manager) string {
	t.Helper()
	id := call(t, m, "uploadStart", fields{"name": "private-file-name.bin", "key": testScope.Key("one"), "size": int64(len(payload))})["transferId"].(string)
	if n, err := m.WriteChunk(id, 0, payload[:split]); err != nil || n != split {
		t.Fatal(n, err)
	}
	return id
}
func expectedPrefix(n int) string {
	sum := sha256.Sum256(payload[:n])
	return hex.EncodeToString(sum[:])
}

func TestRestartStagingAndReceipt(t *testing.T) {
	dir := t.TempDir()
	p := &resumeFake{owner: "owner"}
	m := persistent(t, dir, p)
	id := stage(t, m)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(dir, journalName+"*"))
	if len(files) == 0 {
		t.Fatal("no journal")
	}
	for _, path := range files {
		data, err := os.ReadFile(path)
		if err != nil || bytes.Contains(data, []byte("private-file-")) || bytes.Contains(data, []byte(id)) {
			t.Fatal("unencrypted journal", err)
		}
	}
	if wrong, err := NewPersistent(p, testScope, dir, make([]byte, 32)); err == nil {
		wrong.Close()
		t.Fatal("wrong key accepted")
	}
	m = persistent(t, dir, p)
	in := fields{"transferId": id}
	p.owner = "other"
	if len(saved(t, m)) != 0 {
		t.Fatal("foreign transfer")
	}
	if _, err := m.Call("transferResume", in); err == nil {
		t.Fatal("foreign resume")
	}
	p.owner = "owner"
	if _, err := m.WriteChunk(id, split, payload[split:]); err == nil {
		t.Fatal("resume required")
	}
	r := call(t, m, "transferResume", in)
	if r["prefixSha256"] != expectedPrefix(split) || r["bytes"] != int64(split) {
		t.Fatal("wrong prefix")
	}
	if _, err := m.WriteChunk(id, 0, payload[split:]); err == nil {
		t.Fatal("wrong offset")
	}
	if n, err := m.WriteChunk(id, split, payload[split:]); err != nil || n != int64(len(payload)) {
		t.Fatal(n, err)
	}
	call(t, m, "uploadFinish", in)
	m.worker.Wait()
	if !bytes.Equal(p.uploaded, payload) {
		t.Fatal("upload corrupt")
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m = persistent(t, dir, p)
	if r = call(t, m, "transferResume", in); r["state"] != "sent" || r["result"].(fields)["id"] != "100" {
		t.Fatal("receipt lost")
	}
	call(t, m, "uploadFinish", in)
	call(t, m, "transferClose", in)
	if p.sends != 1 || len(saved(t, m)) != 0 {
		t.Fatal("resent")
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
}
func TestResumeDownloadAfterTwoRestarts(t *testing.T) {
	dir := t.TempDir()
	p := &resumeFake{owner: "owner", rev: "r"}
	m := persistent(t, dir, p)
	id := call(t, m, "downloadStart", fields{"key": testScope.Key("one"), "id": "99"})["transferId"].(string)
	m.worker.Wait()
	if s := saved(t, m)[0]; s["state"] != "paused" || s["bytes"] != int64(split) {
		t.Fatal("uncommitted bytes")
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m = persistent(t, dir, p)
	in := fields{"transferId": id}
	p.rev = "other"
	if _, err := m.Call("transferResume", in); err == nil || err.Error() != "ATTACHMENT_CHANGED" {
		t.Fatal("stale revision accepted")
	}
	p.rev = "r"
	call(t, m, "transferResume", in)
	m.worker.Wait()
	if s := saved(t, m)[0]; s["state"] != "ready" || s["error"] != nil {
		t.Fatal("download failed", s["error"])
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m = persistent(t, dir, p)
	in["offset"] = int64(len(payload) + 1)
	if _, err := m.Call("transferResume", in); err == nil {
		t.Fatal("out of range")
	}
	if _, err := m.ReadChunk(id, 0); err == nil {
		t.Fatal("invalid resume enabled reading")
	}
	in["offset"] = int64(split)
	if s := call(t, m, "transferResume", in); s["prefixSha256"] != expectedPrefix(split) {
		t.Fatal("prefix digest")
	}
	b, err := m.ReadChunk(id, split)
	if err != nil || !bytes.Equal(b, payload[split:]) || p.gets != 2 {
		t.Fatal("download mismatch", err)
	}
	call(t, m, "transferCancel", in)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m = persistent(t, dir, p)
	defer m.Close()
	if len(saved(t, m)) != 0 {
		t.Fatal("cancelled job survived")
	}
}
func TestKilledProcessRecovery(t *testing.T) {
	p := &resumeFake{owner: "owner"}
	if dir := os.Getenv("PV_TEST_CRASH_PROFILE"); dir != "" {
		p.crash = true
		m := persistent(t, dir, p)
		stage(t, m)
		id := stage(t, m)
		if _, err := m.WriteChunk(id, split, payload[split:]); err != nil {
			t.Fatal(err)
		}
		call(t, m, "uploadFinish", fields{"transferId": id})
		m.worker.Wait()
		t.Fatal("expected abrupt exit")
	}
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestKilledProcessRecovery$")
	cmd.Env = append(os.Environ(), "PV_TEST_CRASH_PROFILE="+dir)
	if b, err := cmd.CombinedOutput(); err == nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 29 {
		t.Fatalf("child did not exit at send: %s %v", b, err)
	}
	m := persistent(t, dir, p)
	defer m.Close()
	states := map[string]bool{}
	for _, s := range saved(t, m) {
		in := fields{"transferId": s["transferId"]}
		r := call(t, m, "transferResume", in)
		states[r["state"].(string)] = true
		if r["state"] == "uncertain" {
			if call(t, m, "uploadFinish", in)["state"] != "uncertain" {
				t.Fatal("send retried")
			}
		}
		if r["state"] == "staging" && r["prefixSha256"] != expectedPrefix(split) {
			t.Fatal("staging lost")
		}
	}
	if !states["staging"] || !states["uncertain"] || p.sends != 0 {
		t.Fatal("unsafe recovery", states)
	}
}

func TestResumeExpiryLogoutAndOptOut(t *testing.T) {
	dir := t.TempDir()
	p := &resumeFake{owner: "owner"}
	m := persistent(t, dir, p)
	id := stage(t, m)
	if _, err := m.journal.db.Exec("UPDATE transfers SET touched=0"); err != nil {
		t.Fatal(err)
	}
	m.jobs[id].expires = time.Now().Add(-time.Hour)
	if err := m.jobs[id].persist(false); err != nil {
		t.Fatal(err)
	}
	call(t, m, "uploadStart", fields{"name": "temporary", "key": testScope.Key("one"), "size": int64(44), "resumable": false})
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m = persistent(t, dir, p)
	if len(saved(t, m)) != 0 {
		t.Fatal("opt-out or expired transfer restored")
	}
	stage(t, m)
	if _, err := m.Call("auth", fields{"op": "logout"}); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m = persistent(t, dir, p)
	defer m.Close()
	var pieces int
	if err := m.journal.db.QueryRow("SELECT count(*) FROM pieces").Scan(&pieces); err != nil || pieces != 0 || len(saved(t, m)) != 0 {
		t.Fatal("leftover pieces", err)
	}
}

func TestDurableBlockAuthenticationAndOrphans(t *testing.T) {
	dir := t.TempDir()
	p := &resumeFake{owner: "owner"}
	m := persistent(t, dir, p)
	id := stage(t, m)
	other := stage(t, m)
	path := func(job string) string {
		var ref string
		if err := m.journal.db.QueryRow("SELECT ref FROM pieces WHERE job=? AND part=0", job).Scan(&ref); err != nil {
			t.Fatal(err)
		}
		return filepath.Join(dir, blockDirectory, ref)
	}
	a, b := path(id), path(other)
	read := func(name string) []byte {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	write := func(name string, data []byte) {
		if e := os.WriteFile(name, data, 0600); e != nil {
			t.Fatal(e)
		}
	}
	original, foreign := read(a), read(b)
	if bytes.Equal(original, foreign) || bytes.Contains(original, payload[:64]) || bytes.Contains(original, []byte(id)) {
		t.Fatal("not independently encrypted")
	}
	// A new block is flushed, but the client dies before publishing its reference.
	orphan, e := m.journal.writePart(id, 0, []byte("discard"))
	if e != nil {
		t.Fatal(e)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m = persistent(t, dir, p)
	defer m.Close()
	if _, err := os.Stat(filepath.Join(dir, blockDirectory, orphan)); !os.IsNotExist(err) {
		t.Fatal("uncommitted block still on disk")
	}
	in := fields{"transferId": id}
	damaged := bytes.Clone(original)
	damaged[len(damaged)-1] ^= 1
	for _, bad := range [][]byte{foreign, damaged, original[:len(original)-1]} {
		write(a, bad)
		if _, err := m.Call("transferResume", in); !errors.Is(err, storage) {
			t.Fatal("bad block accepted", err)
		}
		if _, err := m.WriteChunk(id, split, payload[split:]); err == nil {
			t.Fatal("invalid resume accepted")
		}
	}
	write(a, original)
	if r := call(t, m, "transferResume", in); r["prefixSha256"] != expectedPrefix(split) {
		t.Fatal("incorrect restored bytes")
	}
	if _, err := m.WriteChunk(id, split, payload[split:]); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(a); !os.IsNotExist(err) {
		t.Fatal("previous generation survived")
	}
	call(t, m, "transferClose", in)
	call(t, m, "transferClose", fields{"transferId": other})
	if entries, err := os.ReadDir(filepath.Join(dir, blockDirectory)); err != nil || len(entries) != 0 {
		t.Fatal("discard left blocks", err)
	}
}

func TestBlockStorageSymlinkRejected(t *testing.T) {
	dir := t.TempDir()
	if err := os.Symlink(t.TempDir(), filepath.Join(dir, blockDirectory)); err != nil {
		t.Skip("symlink not available")
	}
	if m, err := NewPersistent(&resumeFake{owner: "test"}, testScope, dir, testKey); err == nil {
		m.Close()
		t.Fatal("followed symlink")
	}
}
