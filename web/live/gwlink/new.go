package gwlink

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/dashboard"
	"github.com/banbox/banbot/web/live/orders"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/banbox/banbot/web/live/safeguard"
)

// NewLink composes every domain handler of one robot over a fresh shared core. The gateway paths build their
// own set (gateway-read behavior) while the main API server composes its own.
func NewLink(deps *biz.RuntimeDeps) *Link {
	core := common.NewCore(deps)
	acc := access.New(core)
	guard := safeguard.New(core, acc)
	accounts := portfolio.New(core)
	ord := orders.New(core, accounts)
	dash := dashboard.New(core, accounts, ord, guard)
	return &Link{Core: core, Access: acc, Portfolio: accounts, Dashboard: dash, Orders: ord, Safeguard: guard}
}
