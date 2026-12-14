package runtime

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/control"
	rpc "github.com/banbox/banbot/notify/channel"
)

// newNotificationSession assembles the rpc session of one runtime: delivery
// channels plus the runtime services its bot commands operate on.
func newNotificationSession(deps *biz.RuntimeDeps) *rpc.Session {
	session := rpc.NewSession(deps.Config, deps.AccountConfigs())
	session.Core, session.Clock = deps.Core, deps.Clock
	session.Orders = control.NewTelegramOrderManager(deps)
	session.Wallets = control.NewRuntimeWalletInfoProvider(deps.Trading)
	return session
}
