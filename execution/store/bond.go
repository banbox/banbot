package store

import (
	"errors"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// fillAccrued is the accrued interest of a bond fill and the clean notional the Book books it with. The venue's
// own figure (FillReport.Accrued, incremental reports) wins over the model. A venue that quotes dirty prices
// (BondTerms.QuoteMode) has the interest inside its price: the clean cost is the reported cost less it.
func (s *Store) fillAccrued(inst ledger.Instrument, report ledger.FillReport, steps int64, cost dnum.Dec) (accrued, clean dnum.Dec, err error) {
	clean = cost
	if inst.Bond == nil || !inst.Settlement().Accrued {
		return dnum.Zero, clean, nil
	}
	accrued = report.Accrued
	if !report.Cumulative && accrued.IsPositive() {
		accrued = accrued.Round(inst.MoneyScale)
	} else if accrued, err = ledger.BondTradeAccrued(inst, s.Env().Calendars(), steps, report.AtMS); err != nil {
		return dnum.Zero, cost, err
	}
	if inst.Bond.QuoteMode == ledger.BondQuoteDirty {
		clean = cost.Sub(accrued)
		if !clean.IsPositive() {
			return dnum.Zero, cost, errors.New("execution: dirty bond fill is smaller than its accrued interest")
		}
	}
	return accrued, clean, nil
}
