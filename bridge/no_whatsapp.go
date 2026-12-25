//go:build pingvela_no_whatsapp

package bridge

import (
	"errors"
	"github.com/vladzap2423/pingvela-core/core"
)

const hasWhatsApp = false

func newWhatsApp(string, string, []byte, bool) (core.Provider, error) {
	return nil, errors.New("PROVIDER_DISABLED")
}
