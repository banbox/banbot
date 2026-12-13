package live

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/op"
)

// OpMounts lists the operation routes a live robot can serve, for the generated TypeScript types.
func OpMounts() []op.Mount {
	return newAPIHandlers(nil).ApiMounts(config.LiveMCPConfig{})
}
