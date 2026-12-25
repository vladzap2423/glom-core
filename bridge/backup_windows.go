package bridge

import "golang.org/x/sys/windows"

// Both directories share a parent. MoveFile does not replace an existing target.
func publishBackupExclusive(from, to string) error {
	src, err := windows.UTF16PtrFromString(from)
	if err != nil {
		return err
	}
	dst, err := windows.UTF16PtrFromString(to)
	if err != nil {
		return err
	}
	return windows.MoveFile(src, dst)
}
