//go:build darwin || linux || windows

package sqlfile

import (
	"errors"
	"os"
	"os/exec"
	"testing"
)

func TestLockProfileAcrossProcesses(t *testing.T) {
	const childDir = "PINGVELA_TEST_LOCK_DIR"
	if path := os.Getenv(childDir); path != "" {
		if f, err := LockProfile(path); !errors.Is(err, ErrBusy) {
			if f != nil {
				f.Close()
			}
			t.Fatalf("second process acquired profile or wrong error: %v", err)
		}
		return
	}
	dir := t.TempDir()
	first, err := LockProfile(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestLockProfileAcrossProcesses$")
	cmd.Env = append(os.Environ(), childDir+"="+dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child: %v %s", err, out)
	}
	if err = first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := LockProfile(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err = second.Close(); err != nil {
		t.Fatal(err)
	}
}
