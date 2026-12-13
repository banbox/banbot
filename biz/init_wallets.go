package biz

import (
	"maps"

	accountpkg "github.com/banbox/banbot/biz/account"
)

// InitFakeWallets initializes the simulated account owned by an explicit runtime from its
// configured wallet amounts (config wallet_amounts): the account ledger is emptied and the amounts deposited.
func InitFakeWallets(deps *RuntimeDeps, symbols ...string) *accountpkg.VenueBalances {
	if deps.Trading == nil {
		// This constructor returns no error, and allocating into this value copy
		// would make the new wallet unreachable by the runtime owner.
		panic("runtime fake wallets require trading state")
	}
	account := deps.DefaultAccount
	if account == "" {
		account = "default"
	}
	wallet := deps.Trading.Wallet(account)
	BindWalletOf(wallet, deps)
	var amounts map[string]float64
	if deps.Config != nil {
		if cfg := deps.Config.View(); cfg != nil {
			amounts = cfg.WalletAmounts
		}
	}
	updates := make(map[string]float64)
	if len(symbols) == 0 {
		updates = maps.Clone(amounts)
	} else {
		for _, symbol := range symbols {
			if amount, ok := amounts[symbol]; ok {
				updates[symbol] = amount
			}
		}
	}
	wallet.SetWallets(updates)
	wallet.TryUpdateStakePctAmt()
	return wallet
}
