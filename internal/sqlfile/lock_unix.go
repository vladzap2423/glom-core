//go:build darwin || linux || freebsd || netbsd || openbsd || dragonfly

package sqlfile

import (
	"os"

	"golang.org/x/sys/unix"
)

func lockFile(f *os.File) error {
	err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if err == unix.EWOULDBLOCK {
		return ErrBusy
	}
	if err != nil {
		return errLock
	}
	return nil
}
