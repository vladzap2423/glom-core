//go:build !glom_no_whatsapp

package bridge

import (
	"github.com/vladzap2423/glom-core/core"
	"github.com/vladzap2423/glom-core/walocal"
)

const hasWhatsApp = true

func newWhatsApp(dir, slot string, key []byte, restored bool) (core.Provider, error) {
	if restored {
		return walocal.NewRestored(dir, slot, key)
	}
	return walocal.New(dir, slot, key)
}
