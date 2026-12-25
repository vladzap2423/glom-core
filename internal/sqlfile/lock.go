package sqlfile

import (
	"errors"
	"os"
	"path/filepath"
)

var ErrBusy = errors.New("BUSY")
var errLock = errors.New("STORAGE_ERROR")

// LockProfile guards the entire slot, including the provider's session files.
// Close releases ownership even after a crash. Never unlink a live lockfile:
// a second process could otherwise lock a different inode at the same path.
func LockProfile(dir string) (*os.File, error) {
	path := filepath.Join(dir, ".pingvela.lock")
	if info, err := os.Lstat(path); err == nil && !info.Mode().IsRegular() || err != nil && !os.IsNotExist(err) {
		return nil, errLock
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, errLock
	}
	file, statErr := f.Stat()
	entry, entryErr := os.Lstat(path)
	if statErr != nil || entryErr != nil || !file.Mode().IsRegular() || !os.SameFile(file, entry) {
		f.Close()
		return nil, errLock
	}
	if err = lockFile(f); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}
