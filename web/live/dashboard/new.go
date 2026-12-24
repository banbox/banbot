package dashboard

import (
	"github.com/banbox/banbot/web/live/advice"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/orders"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/banbox/banbot/web/live/safeguard"
)

// New builds the dashboard status and diagnostics handlers.
func New(core *common.Core, accounts *portfolio.Portfolio, ord *orders.Orders, guard *safeguard.Safeguard) *Dashboard {
	return &Dashboard{Core: core, Portfolio: accounts, Orders: ord, Safeguard: guard,
		Advice: advice.New(core)}
}
