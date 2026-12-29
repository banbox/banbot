package biz

import (
	"context"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/marketstate"
)

// PairPrice is the latest price of a pair name (`label@symbol`, or a symbol one market lists); 0 when unknown or
// the symbol is ambiguous across markets.
func (d *RuntimeDeps) PairPrice(pair string) float64 {
	if d.Market == nil || d.Market.Prices == nil || d.Symbols == nil || d.Clock == nil {
		return 0
	}
	label, symbol := d.Symbols.SplitPairName(pair)
	// Lookup treats a market argument, even "", as a filter: pass it only when the name states one
	var market []string
	if label != "" {
		market = []string{label}
	}
	ins, err := d.Symbols.Lookup(symbol, market...)
	if err != nil || ins == nil {
		return 0
	}
	return d.Market.Prices.GetPriceSafeExpAt(d.Clock.TimeMS(), ins.ID, "", marketstate.PriceExpireMS)
}

// OpenProfit is the open profit of the bound execution account's positions in its base currency. ok is false
// without a readable ledger, or while a position has no price or conversion rate.
func (l DashboardLedger) OpenProfit(ctx context.Context, deps *RuntimeDeps) (profit float64, ok bool) {
	l = l.Read(ctx)
	if l.Snapshot == nil {
		return 0, false
	}
	symbols := map[string]string{}
	if bridge := deps.LedgerBridge(); bridge != nil {
		for symbol, instrument := range bridge.Instruments {
			symbols[instrument.ID] = symbol
		}
	}
	marks := ledger.MarkTable{}
	for _, pos := range l.Snapshot.ActualPositions {
		if pos.SignedSteps == 0 {
			continue
		}
		id := pos.Instrument.ID
		if l.Hub != nil {
			if q, err := l.Hub.VisibleQuote(ctx, l.Account, id); err == nil && q.Bid.IsPositive() && q.Ask.GreaterThanOrEqual(q.Bid) {
				marks[id] = q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2))
				continue
			}
		}
		for _, name := range []string{symbols[id], id} {
			if price := deps.PairPrice(name); name != "" && price > 0 {
				marks[id] = dnum.NewFromFloat(price)
				break
			}
		}
	}
	for _, pos := range exacct.SnapshotAccountView(*l.Snapshot, marks).Positions {
		if pos.UnrealizedBase == nil {
			return 0, false
		}
		profit += *pos.UnrealizedBase
	}
	return profit, true
}
