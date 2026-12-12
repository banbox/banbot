package runtime

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/rpc"
)

// newNotificationSession assembles the rpc session of one runtime: delivery
// channels plus the runtime services its bot commands operate on.
func newNotificationSession(deps *biz.RuntimeDeps) *rpc.Session {
	session := rpc.NewSession(deps.Config, deps.Accounts)
	session.Core, session.Clock = deps.Core, deps.Clock
	session.Orders = biz.NewTelegramOrderManagerWithRuntimeDeps(deps)
	session.Wallets = biz.NewRuntimeWalletInfoProvider(deps.Trading)
	return session
}
