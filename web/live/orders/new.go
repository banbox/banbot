package orders

import (
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/portfolio"
)

// New builds the order read and write handlers.
func New(core *common.Core, accounts *portfolio.Portfolio) *Orders {
	return &Orders{Core: core, Portfolio: accounts}
}
