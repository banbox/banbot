package account

import (
	"context"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// AccountView reads the account's cash and positions (Store.AccountView).
func (b *SharedAccountBorrow) AccountView(ctx context.Context, marks ledger.Marks) (ledger.AccountView, error) {
	var out ledger.AccountView
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var err error
			out, err = s.AccountStore.AccountView(ownerCtx, marks)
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
func SnapshotAccountView(snapshot ledger.AccountSnapshot, marks ledger.Marks) ledger.AccountView {
	view := ledger.AccountView{Base: snapshot.Base, Cash: []ledger.CashView{}, Positions: []ledger.PositionView{}, MissingRates: snapshot.MissingRates}
	add := func(currency string, total dnum.Dec) {
		row := ledger.CashView{Currency: currency, Total: total.InexactFloat64(), Free: total.InexactFloat64()}
		if currency == snapshot.Base || snapshot.Base == "" {
			one := 1.0
			row.Rate, row.TotalBase, row.FreeBase = &one, ledger.DecPtr(total), ledger.DecPtr(total)
		} else if base := snapshot.ToBase(currency, total); !snapshot.Rates[currency].IsZero() {
			row.Rate, row.TotalBase, row.FreeBase = ledger.DecPtr(snapshot.Rates[currency]), ledger.DecPtr(base), ledger.DecPtr(base)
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
		row := ledger.PositionView{Instrument: inst.ID, Currency: inst.SettlementCurrency}
		side := &row.Long
		if lot.SignedSteps < 0 {
			side = &row.Short
		}
		steps := lot.SignedSteps
		if steps < 0 {
			steps = -steps
		}
		sp := ledger.SidePosition{Today: steps, Cost: lot.CostBasis}
		*side = ledger.BuildSideView(inst, &sp)
		side.Sellable, side.Today, side.Yesterday, side.Frozen, side.Locked = 0, 0, 0, 0, 0
		if marks != nil {
			if mark, ok := marks.Mark(inst.ID); ok && inst.ValidMark(mark) {
				row.Mark = ledger.DecPtr(mark)
				notional := inst.Notional(lot.SignedSteps, mark)
				pnl := inst.Pnl(lot.SignedSteps > 0, lot.CostBasis, inst.Notional(steps, mark))
				row.Value, row.Unrealized = ledger.DecPtr(notional), ledger.DecPtr(pnl)
				if valued, err := snapshot.Valued(inst); err == nil {
					row.ValueBase = ledger.DecPtr(valued.BaseNotional(lot.SignedSteps, mark))
					row.UnrealizedBase = ledger.DecPtr(valued.InBase(pnl))
				}
			}
		}
		view.Positions = append(view.Positions, row)
	}
	sort.Slice(view.Positions, func(i, j int) bool { return view.Positions[i].Instrument < view.Positions[j].Instrument })
	cashUnrealized(&view)
	return view
}

// cashUnrealized sums the open profit of the positions settling in each cash currency, as the Book's account view
// does: nil when a position of that currency has no mark.
func cashUnrealized(view *ledger.AccountView) {
	for i := range view.Cash {
		sum, known := 0.0, true
		for _, pos := range view.Positions {
			if pos.Currency != view.Cash[i].Currency {
				continue
			}
			if pos.Unrealized == nil {
				known = false
				break
			}
			sum += *pos.Unrealized
		}
		if known {
			view.Cash[i].Unrealized = &sum
		}
	}
}
