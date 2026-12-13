package biz

import (
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/refdata"
	ormSeries "github.com/banbox/banbot/orm/series"
)

// accountsRenamed reports that every execution account is served by the default account: a simulated runtime
// keeps its orders, manager and wallet under DefaultAccount.
func (d *RuntimeDeps) AccountsRenamed() bool {
	return d.Core != nil && !d.Core.IsReal() && d.DefaultAccount != ""
}

// accountKey maps an execution account to the account owning its manager, wallet and open orders.
func (d *RuntimeDeps) AccountKey(account string) string {
	if d.AccountsRenamed() {
		return d.DefaultAccount
	}
	return account
}

// openOrdersOf snapshots the open orders of an account of the runtime and reports whether they are in sync.
func (d *RuntimeDeps) OpenOrdersOf(account string) ([]*ormo.InOutOrder, bool) {
	var open []*ormo.InOutOrder
	ordersSynced := d.Core == nil || !d.Core.IsReal()
	if d.Orders != nil {
		if d.Orders.GetSyncStamp(account) > 0 {
			ordersSynced = true
		}
		openOds, lock := d.Orders.GetOpenODs(account)
		lock.Lock()
		open = accountpkg.SnapshotOpenOrdersSlice(openOds)
		lock.Unlock()
	}
	return open, ordersSynced
}

// BaseConv converts amounts of the account's orders to its base currency for reports: the wallet's base, else
// base_currency, else the currency of the first order. Rates come from the fixed fx_rates, the stored FX series as
// of the time asked, and last the wallet's current rate; a currency none of them knows is unavailable
// (ormo.BaseConv.Convert reports ok=false and the report flags it).
func (d *RuntimeDeps) BaseConv(account string, orders []*ormo.InOutOrder) *ormo.BaseConv {
	var w *accountpkg.VenueBalances
	base := ""
	var fixed map[string]float64
	if d != nil {
		if d.Trading != nil {
			w = d.Trading.Wallet(account)
		}
		if w != nil {
			base = w.Base()
		}
		if cfg := d.ConfigView(); cfg != nil {
			fixed = cfg.FxRates
			if base == "" {
				base = cfg.BaseCurrency
			}
		}
	}
	for i := 0; base == "" && i < len(orders); i++ {
		base = orders[i].Currency()
	}
	var rates *refdata.FXRates
	if d != nil && d.Storage != nil && d.Symbols != nil {
		rates = refdata.NewFXRates(d.Context(), refdata.FXOptions{Base: base, Loader: refdata.NewFXStoreLoader(
			ormSeries.NewSeriesStore(ormSeries.NewSeriesRepo(d.Storage)), d.Symbols, refdata.FXStoreOptions{})})
	}
	return &ormo.BaseConv{Base: base, Rate: func(from, to string, tsMS int64) (float64, bool) {
		if r, ok := fixed[from+"/"+to]; ok && r > 0 {
			return r, true
		}
		if r, ok := fixed[to+"/"+from]; ok && r > 0 {
			return 1 / r, true
		}
		if rates != nil {
			if r, ok := rates.Rate(from, to, tsMS); ok && r > 0 {
				return r, true
			}
		}
		// only a wallet that really holds this base can convert to it: a wallet without a base (a Hub account
		// has none; Trading.Wallet allocates an empty one) answers 1 for every currency
		if to == base && w != nil && w.Base() == base {
			return w.RateToBase(from)
		}
		return 0, false
	}}
}
