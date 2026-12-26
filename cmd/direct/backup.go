package main

import (
	"encoding/json"
	"io"

	"github.com/vladzap2423/pingvela-core/bridge"
)

// One-shot pipe, distinct from an open profile. No secrets in command-line
// arguments, JSON or diagnostics. On successful restore the host receives the
// authenticated profile key over the original private pipe.
func backupCommand(in io.Reader, out io.Writer, recovery []byte) {
	var req struct{ Op, Source, Slot, Dir, File string }
	var key [32]byte
	defer clear(key[:])
	if _, err := io.ReadFull(in, key[:]); err != nil {
		return
	}
	data, err := io.ReadAll(io.LimitReader(in, 64<<10))
	if err != nil || len(data) >= 64<<10 || json.Unmarshal(data, &req) != nil {
		return
	}
	switch req.Op {
	case "export":
		err = bridge.ExportBackup(req.Source, req.Dir, req.Slot, req.File, key[:], recovery)
	case "restore":
		var original []byte
		original, err = bridge.BackupProfileKey(req.Source, req.Slot, req.File, recovery)
		if err == nil {
			defer clear(original)
			err = bridge.RestoreBackup(req.Source, req.Dir, req.Slot, req.File, original, recovery)
			if err == nil {
				copy(key[:], original)
			}
		}
	default:
		return
	}
	if err != nil {
		_, _ = io.WriteString(out, "-"+failure(err).Error)
		return
	}
	if _, err = io.WriteString(out, "+"); err == nil && req.Op == "restore" {
		_, _ = out.Write(key[:])
	}
}
