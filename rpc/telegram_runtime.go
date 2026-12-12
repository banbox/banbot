package rpc

import (
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	utils2 "github.com/banbox/banbot/utils"
	"time"
)

func (t *Telegram) orders() OrderManagerInterface {
	if t.session != nil {
		return t.session.Orders
	}
	return orderManager
}

func (t *Telegram) wallets() WalletInfoProvider {
	if t.session != nil {
		return t.session.Wallets
	}
	return walletProvider
}

func (t *Telegram) accountConfigs() map[string]*config.AccountConfig {
	if t.session != nil {
		return t.session.accounts
	}
	return defaultConfig().Accounts
}

func (t *Telegram) configView() *config.Config {
	if t.session != nil {
		return t.session.config
	}
	return defaultConfig()
}

func (t *Telegram) langMsg(code, fallback string) string {
	if t.session != nil {
		if message := t.session.messages[code]; message != "" {
			return message
		}
		return fallback
	}
	return config.GetLangMsgBy(defaultConfig().ShowLangCode, code, fallback)
}

func (t *Telegram) readLangFile(name string) (string, error) {
	if t.session != nil {
		return config.ReadLangFileFrom(t.session.dataDir, t.session.config.ShowLangCode, name)
	}
	return config.ReadLangFile(defaultConfig().ShowLangCode, name)
}

func (t *Telegram) nowMS() int64 {
	if t.session != nil {
		if t.session.Clock != nil {
			return t.session.Clock.TimeMS()
		}
		return time.Now().UnixMilli()
	}
	return btime.UTCStamp()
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

func (t *Telegram) currentDashboard() *utils2.ClientIO {
	if t.session != nil {
		return t.dashboard
	}
	return currentDashBot()
}
