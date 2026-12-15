package channel

import (
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/pkg/banio"
)

// Runtime views of one Telegram channel: everything comes from the owning
// Session (orders, wallets, config, clock); a Telegram without a session sees
// empty state.

func (t *Telegram) orders() OrderManagerInterface {
	if t.session == nil {
		return nil
	}
	if t.session.Directory.Len() > 0 {
		return routedOrders{t.session.Directory}
	}
	return t.session.Orders
}

func (t *Telegram) wallets() WalletInfoProvider {
	if t.session == nil {
		return nil
	}
	if t.session.Directory.Len() > 0 {
		return routedWallets{t.session.Directory}
	}
	return t.session.Wallets
}

func (t *Telegram) accountConfigs() map[string]*config.AccountConfig {
	if t.session == nil {
		return nil
	}
	if t.session.Directory.Len() > 0 {
		return t.session.Directory.Configs()
	}
	return t.session.accounts
}

func (t *Telegram) configView() *config.Config {
	if t.session != nil {
		return t.session.config
	}
	return &config.Config{}
}

func (t *Telegram) langMsg(code, fallback string) string {
	if t.session != nil {
		if message := t.session.messages[code]; message != "" {
			return message
		}
	}
	return fallback
}

func (t *Telegram) readLangFile(name string) (string, error) {
	s := t.session
	if s == nil {
		return "", errNoSession
	}
	return readLangFileFrom(s.dataDir, s.config.ShowLangCode, name)
}

func (t *Telegram) nowMS() int64 {
	if t.session != nil && t.session.Clock != nil {
		return t.session.Clock.TimeMS()
	}
	return time.Now().UnixMilli()
}

func (t *Telegram) noEnterUntilFor(account string) (int64, bool) {
	if t.session != nil {
		if svc, ok := t.session.Directory.Lookup(account); ok {
			if svc.Core == nil {
				return 0, false
			}
			return svc.Core.NoEnterUntilFor(account)
		}
	}
	if t.session != nil && t.session.Core != nil {
		return t.session.Core.NoEnterUntilFor(account)
	}
	return 0, false
}

// currentDashboard is the official-bot connection owned by this channel (nil for custom bots).
func (t *Telegram) currentDashboard() *banio.ClientIO {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.dashboard
}
