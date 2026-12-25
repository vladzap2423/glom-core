package bridge

import (
	"github.com/vladzap2423/pingvela-core/core"
	"github.com/vladzap2423/pingvela-core/maxlocal"
)

func create(source, dir, slot string, key []byte, restored bool) (core.Provider, error) {
	if source == "MAX" {
		if restored {
			return maxlocal.NewRestored(dir, slot, key)
		}
		return maxlocal.New(dir, slot, key)
	}
	return newWhatsApp(dir, slot, key, restored)
}
