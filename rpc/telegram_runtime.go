package rpc

import (
	"time"

	"github.com/banbox/banbot/config"
	utils2 "github.com/banbox/banbot/utils"
)

// Runtime views of one Telegram channel: everything comes from the owning
// Session (orders, wallets, config, clock); a Telegram without a session sees
// empty state.

func (t *Telegram) orders() OrderManagerInterface {
	if t.session != nil {
		return t.session.Orders
	}
	return nil
}

func (t *Telegram) wallets() WalletInfoProvider {
	if t.session != nil {
		return t.session.Wallets
	}
	return nil
}

func (t *Telegram) accountConfigs() map[string]*config.AccountConfig {
	if t.session != nil {
		return t.session.accounts
	}
	return nil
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
	return config.ReadLangFileFrom(s.dataDir, s.config.ShowLangCode, name)
}

func (t *Telegram) nowMS() int64 {
	if t.session != nil && t.session.Clock != nil {
		return t.session.Clock.TimeMS()
	}
	return time.Now().UnixMilli()
}

func (t *Telegram) noEnterUntil() map[string]int64 {
	if t.session != nil && t.session.Core != nil {
		return t.session.Core.NoEnterUntilSnapshot()
	}
	return nil
}

func (t *Telegram) noEnterUntilFor(account string) (int64, bool) {
	if t.session != nil && t.session.Core != nil {
		return t.session.Core.NoEnterUntilFor(account)
	}
	return 0, false
}

// currentDashboard is the official-bot connection owned by this channel (nil for custom bots).
func (t *Telegram) currentDashboard() *utils2.ClientIO {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.dashboard
}
