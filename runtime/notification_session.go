package runtime

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/control"
	rpc "github.com/banbox/banbot/notify/channel"
)

// newNotificationSession assembles the rpc session of one runtime: delivery
// channels plus the runtime services its bot commands operate on.
func newNotificationSession(deps *biz.RuntimeDeps, dir *rpc.Directory) (*rpc.Session, func()) {
	session := rpc.NewSession(deps.Config, deps.AccountConfigs())
	session.Core, session.Clock = deps.Core, deps.Clock
	session.Orders = control.NewTelegramOrderManager(deps)
	session.Wallets = ledgerWallets{deps: deps, wallets: control.NewRuntimeWalletInfoProvider(deps.Trading)}
	// every account of the runtime joins the process directory, so the one bot command listener of the process can
	// serve each account through that account's own runtime
	var removes []func()
	for name, account := range deps.AccountConfigs() {
		removes = append(removes, dir.Register(name, rpc.AccountServices{Config: account, Orders: session.Orders,
			Wallets: session.Wallets, Core: deps.Core, Scripts: session.ScriptProvider}))
	}
	session.Directory = dir
	return session, func() {
		for _, remove := range removes {
			remove()
		}
	}
}
