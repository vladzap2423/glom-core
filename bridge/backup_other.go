//go:build !darwin && !linux

package bridge

import "errors"

func publishBackupExclusive(from, to string) error {
	return errors.New("atomic directory publication is unavailable")
}
