//go:build !pingvela_no_whatsapp

package bridge

import (
	"github.com/vladzap2423/pingvela-core/core"
	"github.com/vladzap2423/pingvela-core/walocal"
)

const hasWhatsApp = true

func newWhatsApp(dir, slot string, key []byte, restored bool) (core.Provider, error) {
	if restored {
		return walocal.NewRestored(dir, slot, key)
	}
	return walocal.New(dir, slot, key)
}
