package biz

import (
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/orm/series"
)

// BaseConv converts amounts of the account's orders to its base currency for reports: the wallet's base, else
// base_currency, else the currency of the first order. Rates come from the fixed fx_rates, the stored FX series as
// of the time asked, and last the wallet's current rate; a currency none of them knows is unavailable
// (ormo.BaseConv.Convert reports ok=false and the report flags it).
func (d *RuntimeDeps) BaseConv(account string, orders []*ormo.InOutOrder) *ormo.BaseConv {
	var w *VenueBalances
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
		rates = refdata.NewFXRates(refdata.FXOptions{Base: base, Loader: refdata.NewFXStoreLoader(
			series.NewSeriesStore(series.NewSeriesRepo(d.Storage)), d.Symbols, refdata.FXStoreOptions{})})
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
