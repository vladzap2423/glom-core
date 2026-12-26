package transfer

import (
	"context"
	"encoding/binary"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/vladzap2423/pingvela-core/core"
)

// These subprocess tests exit without Manager.Close, so the next process sees
// exactly the durable state left by an interrupted process.
func TestProcessRestartAfterRemoteAcceptance(t *testing.T) {
	dir := os.Getenv("PV_TRANSFER_RESTART_DIR")
	if dir != "" {
		if os.Getenv("PV_TRANSFER_RESTART_MODE") != "upload" {
			return
		}
		p := &acceptedBeforeExit{dir: dir, crash: true}
		m, err := NewPersistent(p, testScope, dir, testKey)
		if err != nil {
			t.Fatal(err)
		}
		id := call(t, m, "uploadStart", fields{"name": "accepted.bin", "key": testScope.Key("one"), "size": int64(len(payload))})["transferId"].(string)
		for off := 0; off < len(payload); off += core.ChunkSize {
			end := min(off+core.ChunkSize, len(payload))
			if _, err := m.WriteChunk(id, int64(off), payload[off:end]); err != nil {
				t.Fatal(err)
			}
		}
		call(t, m, "uploadFinish", fields{"transferId": id})
		m.worker.Wait()
		t.Fatal("expected process exit after remote acceptance")
	}

	dir = t.TempDir()
	runTransferCrashChild(t, dir, "upload", 31)
	if _, err := os.Stat(filepath.Join(dir, "accepted")); err != nil {
		t.Fatalf("fake remote did not persist acceptance: %v", err)
	}
	p := &acceptedBeforeExit{dir: dir}
	m, err := NewPersistent(p, testScope, dir, testKey)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	items := saved(t, m)
	if len(items) != 1 || items[0]["state"] != "uncertain" {
		t.Fatalf("accepted send was not recovered as uncertain: %#v", items)
	}
	in := fields{"transferId": items[0]["transferId"]}
	call(t, m, "transferResume", in)
	if got := call(t, m, "uploadFinish", in)["state"]; got != "uncertain" {
		t.Fatalf("uncertain send became retryable: %v", got)
	}
	if got := readAttemptCount(t, dir); got != 1 {
		t.Fatalf("provider was called again after restart: %d attempts", got)
	}
}

type acceptedBeforeExit struct {
	streamFake
	dir   string
	crash bool
}

func (p *acceptedBeforeExit) StreamOwner(context.Context) (string, error) { return "owner", nil }
func (p *acceptedBeforeExit) UploadStream(context.Context, fields, core.StreamFile, int64) (any, error) {
	count := readAttemptCountRaw(p.dir) + 1
	if err := writeAttemptCount(p.dir, count); err != nil {
		return nil, err
	}
	if p.crash {
		if err := os.WriteFile(filepath.Join(p.dir, "accepted"), []byte("accepted"), 0600); err != nil {
			return nil, err
		}
		os.Exit(31)
	}
	return fields{"receipt": "accepted", "id": "remote-accepted"}, nil
}

func TestProcessRestartDuringDownload(t *testing.T) {
	dir := os.Getenv("PV_TRANSFER_RESTART_DIR")
	if dir != "" {
		if os.Getenv("PV_TRANSFER_RESTART_MODE") != "download" {
			return
		}
		p := &downloadCrashBeforeExit{dir: dir}
		m, err := NewPersistent(p, testScope, dir, testKey)
		if err != nil {
			t.Fatal(err)
		}
		call(t, m, "downloadStart", fields{"key": testScope.Key("one"), "id": "remote"})
		m.worker.Wait()
		t.Fatal("expected process exit after download checkpoint")
	}

	dir = t.TempDir()
	runTransferCrashChild(t, dir, "download", 32)
	if _, err := os.Stat(filepath.Join(dir, "download-checkpointed")); err != nil {
		t.Fatalf("fake remote did not reach download checkpoint: %v", err)
	}
	p := &resumeAfterDownloadCrash{}
	m, err := NewPersistent(p, testScope, dir, testKey)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	items := saved(t, m)
	if len(items) != 1 || items[0]["state"] != "paused" || items[0]["bytes"] != int64(split) {
		t.Fatalf("download checkpoint was not recovered: %#v", items)
	}
	in := fields{"transferId": items[0]["transferId"]}
	call(t, m, "transferResume", in)
	m.worker.Wait()
	items = saved(t, m)
	if len(items) != 1 || items[0]["state"] != "ready" || items[0]["bytes"] != int64(len(payload)) {
		t.Fatalf("download did not finish from durable prefix: %#v", items)
	}
	got := make([]byte, len(payload))
	for off := 0; off < len(got); off += core.ChunkSize {
		chunk, err := m.ReadChunk(items[0]["transferId"].(string), int64(off))
		if err != nil {
			t.Fatal(err)
		}
		copy(got[off:], chunk)
	}
	if string(got) != string(payload) {
		t.Fatal("recovered download content differs")
	}
}

type downloadCrashBeforeExit struct {
	streamFake
	dir string
}

func (p *downloadCrashBeforeExit) StreamOwner(context.Context) (string, error) { return "owner", nil }
func (p *downloadCrashBeforeExit) StreamRevision(context.Context, fields) (string, error) {
	return "rev", nil
}
func (p *downloadCrashBeforeExit) DownloadStream(_ context.Context, _ fields, dst core.StreamFile) error {
	sink := dst.(core.ResumeSink)
	if _, err := dst.Write(payload[:split]); err != nil {
		return err
	}
	if err := sink.Checkpoint("stable-revision"); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(p.dir, "download-checkpointed"), []byte("yes"), 0600); err != nil {
		return err
	}
	os.Exit(32)
	return io.ErrUnexpectedEOF
}

type resumeAfterDownloadCrash struct{ streamFake }

func (*resumeAfterDownloadCrash) StreamOwner(context.Context) (string, error) { return "owner", nil }
func (*resumeAfterDownloadCrash) StreamRevision(context.Context, fields) (string, error) {
	return "rev", nil
}
func (*resumeAfterDownloadCrash) DownloadStream(_ context.Context, _ fields, dst core.StreamFile) error {
	sink := dst.(core.ResumeSink)
	n, tag := sink.Prefix()
	if n != split || tag != "stable-revision" {
		return io.ErrUnexpectedEOF
	}
	_, err := dst.Write(payload[split:])
	return err
}

func runTransferCrashChild(t *testing.T, dir, mode string, exitCode int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProcessRestart")
	cmd.Env = append(os.Environ(), "PV_TRANSFER_RESTART_DIR="+dir, "PV_TRANSFER_RESTART_MODE="+mode)
	output, err := cmd.CombinedOutput()
	if err == nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != exitCode {
		t.Fatalf("child did not exit at injected crash: %s (%v)", output, err)
	}
}

func writeAttemptCount(dir string, n uint32) error {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], n)
	return os.WriteFile(filepath.Join(dir, "attempts"), b[:], 0600)
}

func readAttemptCount(t *testing.T, dir string) uint32 {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "attempts"))
	if err != nil || len(b) != 4 {
		t.Fatalf("read provider attempt count: %v", err)
	}
	return binary.BigEndian.Uint32(b)
}

func readAttemptCountRaw(dir string) uint32 {
	b, err := os.ReadFile(filepath.Join(dir, "attempts"))
	if err != nil || len(b) != 4 {
		return 0
	}
	return binary.BigEndian.Uint32(b)
}
