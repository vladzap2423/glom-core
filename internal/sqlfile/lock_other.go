//go:build !windows && !darwin && !linux && !freebsd && !netbsd && !openbsd && !dragonfly

package sqlfile

import "os"

func lockFile(*os.File) error { return errLock }
