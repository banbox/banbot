package execution

import (
	"context"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
)

// CashView is the cash of one currency of an account, in that currency. Total is settled plus unsettled cash;
// Free is settled cash less the part reserved by working orders (it may be negative while purchases are funded
// by unsettled proceeds, and it does not deduct the margin of open positions); Unsettled is T+N sale proceeds not yet usable as settled cash; Receivable is declared,
// unpaid cash (not part of Total). Margin is the initial margin of the positions settled in this currency and
// Unrealized their open profit; either is nil when the ledger behind the view does not provide it (Margin is
// computed from the rule sets at their default leverage; a simulated-account ledger replaces it with its own
// leverage-aware figure) or a position's mark is missing. Rate is the base currency per unit of Currency and TotalBase / FreeBase are
// the amounts converted with it; all three are nil while no rate is known (never 0).
type CashView struct {
	Currency   string   `json:"currency"`
	Total      float64  `json:"total"`
	Free       float64  `json:"free"`
	Frozen     float64  `json:"frozen"`
	Unsettled  float64  `json:"unsettled"`
	Receivable float64  `json:"receivable"`
	Margin     *float64 `json:"margin"`
	Unrealized *float64 `json:"unrealized"`
	Rate       *float64 `json:"rate"`
	TotalBase  *float64 `json:"total_base"`
	FreeBase   *float64 `json:"free_base"`
}

// SideView is one direction of a position, in instrument quantity units (steps x quantity step). Sellable
// excludes T+N locked and working-order reserved quantity; Today / Yesterday are the opened-this-trading-day
// and carried-over parts; Cost is the open basis in the settlement currency and AvgPrice the entry price it
// implies (nil when flat).
type SideView struct {
	Qty       float64  `json:"qty"`
	Sellable  float64  `json:"sellable"`
	Today     float64  `json:"today"`
	Yesterday float64  `json:"yesterday"`
	Frozen    float64  `json:"frozen"`
	Locked    float64  `json:"locked"`
	Cost      float64  `json:"cost"`
	AvgPrice  *float64 `json:"avg_price"`
}

// PositionView is the holding of one instrument. Mark is the valuation price (nil when none is available);
// Value is the signed market value (long less short notional at Mark) and Unrealized the open profit, both in
// the settlement Currency, and ValueBase / UnrealizedBase the same in the base currency (nil while the mark or
// the rate is unknown). BucketsAssumed: the today / yesterday split follows a bookkeeping assumption.
type PositionView struct {
	Instrument     string   `json:"instrument"`
	Symbol         string   `json:"symbol,omitempty"`
	Currency       string   `json:"currency"`
	Long           SideView `json:"long"`
	Short          SideView `json:"short"`
	Mark           *float64 `json:"mark"`
	Value          *float64 `json:"value"`
	ValueBase      *float64 `json:"value_base"`
	Unrealized     *float64 `json:"unrealized"`
	UnrealizedBase *float64 `json:"unrealized_base"`
	BucketsAssumed bool     `json:"buckets_assumed,omitempty"`
}

// AccountView is an account as one ledger shows it: cash per currency and positions per instrument. Equity is
// the account value in Base (nil while a rate or mark is missing, listed in MissingRates / MissingMarks).
type AccountView struct {
	Base         string         `json:"base"`
	Cash         []CashView     `json:"cash"`
	Positions    []PositionView `json:"positions"`
	Equity       *float64       `json:"equity"`
	MissingRates []string       `json:"missing_rates,omitempty"`
	MissingMarks []string       `json:"missing_marks,omitempty"`
}

func decPtr(d dnum.Dec) *float64 {
	v := d.InexactFloat64()
	return &v
}

// AccountView reads the cash of every currency and every non-flat position of the ledger. marks and fx may be
// nil: what they would value is then reported as unavailable.
func (b *Book) AccountView(marks Marks, fx FXRates) AccountView {
	view := AccountView{Base: b.base, Cash: []CashView{}, Positions: []PositionView{}}
	rateOf := func(currency string) (dnum.Dec, bool) {
		if currency == b.base {
			return dnum.NewFromInt(1), true
		}
		if fx == nil {
			return dnum.Zero, false
		}
		rate, ok := fx.Rate(currency, b.base)
		return rate, ok && rate.IsPositive()
	}
	for _, currency := range b.Currencies() {
		c := b.Cash(currency)
		free := c.Available.Sub(c.Frozen)
		row := CashView{Currency: currency, Total: c.Total().InexactFloat64(), Free: free.InexactFloat64(),
			Frozen: c.Frozen.InexactFloat64(), Unsettled: c.UnsettledTotal().InexactFloat64(), Receivable: c.Receivable.InexactFloat64()}
		if rate, ok := rateOf(currency); ok {
			row.Rate, row.TotalBase, row.FreeBase = decPtr(rate), decPtr(c.Total().Mul(rate)), decPtr(free.Mul(rate))
		}
		view.Cash = append(view.Cash, row)
	}
	ids := make([]string, 0, len(b.pos))
	unreal := map[string]*float64{} // per settlement currency; nil once a mark is missing
	margin := map[string]*float64{} // initial margin, same rule
	for id := range b.pos {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		p := b.pos[id]
		bi := b.insts[id]
		if bi == nil || (p.Long.Total() == 0 && p.Short.Total() == 0) {
			continue
		}
		row := PositionView{Instrument: id, Currency: bi.SettlementCurrency, BucketsAssumed: p.BucketsAssumed,
			Long: buildSideView(bi.Instrument, &p.Long), Short: buildSideView(bi.Instrument, &p.Short)}
		var mark dnum.Dec
		ok := false
		if marks != nil {
			mark, ok = marks.Mark(id)
		}
		if ok && bi.ValidMark(mark) {
			row.Mark = decPtr(mark)
			value, unrealized := dnum.Zero, dnum.Zero
			for k, sp := range [2]*SidePosition{&p.Long, &p.Short} {
				steps := sp.Total()
				if steps == 0 {
					continue
				}
				notional := bi.Notional(steps, mark)
				pnl := bi.pnl(k == 0, sp.Cost, notional)
				if k == 0 {
					value, unrealized = value.Add(notional), unrealized.Add(pnl)
				} else {
					value, unrealized = value.Sub(notional), unrealized.Add(pnl)
				}
			}
			row.Value, row.Unrealized = decPtr(value), decPtr(unrealized)
			var under dnum.Dec
			if bi.IsOption() && bi.Option != nil && marks != nil {
				under, _ = marks.Mark(bi.Option.UnderlyingID)
			}
			init := dnum.Zero // a fully paid holding (spot model, cash margin mode) commits no margin
			if !bi.IsSpot() && bi.MarginLiquidates() {
				init = b.positionValue(id, bi, p, mark, under).init
			}
			if m := margin[bi.SettlementCurrency]; m != nil {
				*m += init.InexactFloat64()
			} else if _, seen := margin[bi.SettlementCurrency]; !seen {
				v := init.InexactFloat64()
				margin[bi.SettlementCurrency] = &v
			}
			if rate, ok := rateOf(bi.SettlementCurrency); ok {
				row.ValueBase, row.UnrealizedBase = decPtr(value.Mul(rate)), decPtr(unrealized.Mul(rate))
			}
		}
		view.Positions = append(view.Positions, row)
		if row.Mark == nil {
			margin[row.Currency] = nil
		}
		sum, seen := unreal[row.Currency]
		switch {
		case row.Unrealized == nil:
			unreal[row.Currency] = nil
		case seen && sum == nil:
		case seen:
			*sum += *row.Unrealized
		default:
			v := *row.Unrealized
			unreal[row.Currency] = &v
		}
	}
	for i := range view.Cash {
		sum, held := unreal[view.Cash[i].Currency]
		if !held { // no position settles in this currency
			zero := 0.0
			sum = &zero
		}
		view.Cash[i].Unrealized = sum
		if m, ok := margin[view.Cash[i].Currency]; ok {
			view.Cash[i].Margin = m
		} else {
			zero := 0.0
			view.Cash[i].Margin = &zero
		}
	}
	if v, err := b.Value(marks, fx); err == nil {
		view.MissingRates, view.MissingMarks = v.MissingRates, v.MissingMarks
		if v.Available {
			view.Equity = decPtr(v.Equity)
		}
	}
	return view
}

func buildSideView(inst Instrument, sp *SidePosition) SideView {
	if sp.Total() == 0 {
		return SideView{Cost: sp.Cost.InexactFloat64()}
	}
	out := SideView{Qty: inst.Quantity(sp.Total()), Sellable: inst.Quantity(sp.Sellable()), Today: inst.Quantity(sp.Today),
		Yesterday: inst.Quantity(sp.Yesterday), Frozen: inst.Quantity(sp.Frozen), Locked: inst.Quantity(sp.Locked()),
		Cost: sp.Cost.InexactFloat64()}
	units := dnum.NewFromInt(sp.Total()).Mul(inst.QuantityStep).Mul(inst.ContractSize).InexactFloat64()
	cost := sp.Cost.InexactFloat64()
	switch {
	case units > 0 && cost > 0 && inst.IsInverse():
		avg := units / cost
		out.AvgPrice = &avg
	case units > 0 && cost > 0:
		avg := cost / units
		out.AvgPrice = &avg
	}
	return out
}

// AccountView reads the account's cash per currency and positions per instrument from its Book, valued with
// marks and the account's FX rates (LedgerEnv.SetFX).
func (s *Store) AccountView(ctx context.Context, marks Marks) (AccountView, error) {
	var out AccountView
	err := s.BookView(ctx, func(b *Book) error {
		out = b.AccountView(marks, s.Env().FX())
		return nil
	})
	return out, err
}

// AccountView reads the account's cash and positions (Store.AccountView).
func (b *SharedAccountBorrow) AccountView(ctx context.Context, marks Marks) (AccountView, error) {
	var out AccountView
	err := b.use(func(s *SharedAccount) error {
		return s.owner.DoLocal(s.owner.Token(), func(ownerCtx context.Context) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var err error
			out, err = s.store.AccountView(ownerCtx, marks)
			return err
		})
	})
	return out, err
}

// SnapshotAccountView builds the view from an AccountSnapshot, for an account whose Book is not reachable (a
// remote Hub account). The snapshot carries signed lots per instrument only: the today / yesterday / sellable
// split is not known and left zero (Qty and Cost are set), cash has no frozen / unsettled breakdown, and a
// snapshot that reached the caller without its FX rates values only base-currency cash and positions (other
// currencies have a nil Rate). Equity is not computed.
func SnapshotAccountView(snapshot AccountSnapshot, marks Marks) AccountView {
	view := AccountView{Base: snapshot.Base, Cash: []CashView{}, Positions: []PositionView{}, MissingRates: snapshot.MissingRates}
	add := func(currency string, total dnum.Dec) {
		row := CashView{Currency: currency, Total: total.InexactFloat64(), Free: total.InexactFloat64()}
		if currency == snapshot.Base || snapshot.Base == "" {
			one := 1.0
			row.Rate, row.TotalBase, row.FreeBase = &one, decPtr(total), decPtr(total)
		} else if base := snapshot.toBase(currency, total); !snapshot.rates[currency].IsZero() {
			row.Rate, row.TotalBase, row.FreeBase = decPtr(snapshot.rates[currency]), decPtr(base), decPtr(base)
		}
		view.Cash = append(view.Cash, row)
	}
	if snapshot.Base != "" {
		add(snapshot.Base, snapshot.AccountSettledCash)
	}
	for _, c := range snapshot.Currencies {
		add(c.Currency, c.Settled)
	}
	sort.Slice(view.Cash, func(i, j int) bool { return view.Cash[i].Currency < view.Cash[j].Currency })
	for _, lot := range snapshot.ActualPositions {
		if lot.SignedSteps == 0 {
			continue
		}
		inst := lot.Instrument
		row := PositionView{Instrument: inst.ID, Currency: inst.SettlementCurrency}
		side := &row.Long
		if lot.SignedSteps < 0 {
			side = &row.Short
		}
		steps := lot.SignedSteps
		if steps < 0 {
			steps = -steps
		}
		sp := SidePosition{Today: steps, Cost: lot.CostBasis}
		*side = buildSideView(inst, &sp)
		side.Sellable, side.Today, side.Yesterday, side.Frozen, side.Locked = 0, 0, 0, 0, 0
		if marks != nil {
			if mark, ok := marks.Mark(inst.ID); ok && inst.ValidMark(mark) {
				row.Mark = decPtr(mark)
				notional := inst.Notional(lot.SignedSteps, mark)
				pnl := inst.pnl(lot.SignedSteps > 0, lot.CostBasis, inst.Notional(steps, mark))
				row.Value, row.Unrealized = decPtr(notional), decPtr(pnl)
				if valued, err := snapshot.Valued(inst); err == nil {
					row.ValueBase = decPtr(valued.BaseNotional(lot.SignedSteps, mark))
					row.UnrealizedBase = decPtr(valued.inBase(pnl))
				}
			}
		}
		view.Positions = append(view.Positions, row)
	}
	sort.Slice(view.Positions, func(i, j int) bool { return view.Positions[i].Instrument < view.Positions[j].Instrument })
	return view
}
