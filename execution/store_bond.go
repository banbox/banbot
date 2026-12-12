package execution

import (
	"errors"
	"fmt"
	"sync"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/execution/dnum"
)

// ErrCalendarUnknown marks a bond trade whose settlement date cannot be computed: the instrument settles on
// T+N and the account has no trading calendar for it. The accrued interest of the trade would be a guess, so
// the fill is not booked (it is retried once the calendar is wired).
var ErrCalendarUnknown = errors.New("execution: the trading calendar of a bond settling on T+N is unknown")

// CalendarSource resolves a trading calendar by the instrument's calendar id (false = unknown id).
type CalendarSource func(id string) (*calendar.Calendar, bool)

// calendars is the calendar lookup of the LedgerEnv (and the paper venue), set by the host.
type calendars struct {
	mu  sync.RWMutex
	src CalendarSource
}

func (c *calendars) set(src CalendarSource) {
	c.mu.Lock()
	c.src = src
	c.mu.Unlock()
}

func (c *calendars) get(id string) (*calendar.Calendar, bool) {
	c.mu.RLock()
	src := c.src
	c.mu.RUnlock()
	if src == nil || id == "" || id == calendar.FullDayID {
		return nil, false
	}
	return src(id)
}

// SettleTimeMS is the settlement time of a trade made at atMS on cal: N trading days later, else atMS.
// ok is false when N > 0 and the calendar cannot say.
func SettleTimeMS(cal *calendar.Calendar, cashDays int, atMS int64) (int64, bool) {
	if cashDays <= 0 {
		return atMS, true
	}
	if cal == nil {
		return atMS, false
	}
	date, ok := cal.TradingDay(atMS)
	if !ok {
		return atMS, false
	}
	at := atMS
	for i := 0; i < cashDays; i++ {
		next, ok := cal.NextOpen(at + 1)
		for ok {
			d, dok := cal.TradingDay(next)
			if dok && d != date {
				date, at = d, next
				break
			}
			next, ok = cal.NextOpen(next + 1)
		}
		if !ok {
			return atMS, false
		}
	}
	return at, true
}

// bondTradeAccrued is the interest a trade of steps at atMS pays (buy) or receives (sell), counted to the
// settlement date, rounded to the money scale: the Book's Trade.Accrued. It is zero for an instrument without
// bond terms or whose rules do not quote clean prices (settlement.accrued).
func bondTradeAccrued(inst Instrument, cals *calendars, steps, atMS int64) (dnum.Dec, error) {
	if inst.Bond == nil || atMS <= 0 || !inst.settlement().Accrued {
		return dnum.Zero, nil
	}
	cal, _ := cals.get(inst.Calendar)
	at, ok := SettleTimeMS(cal, inst.settlement().CashDays, atMS)
	if !ok {
		return dnum.Zero, fmt.Errorf("%w: %s", ErrCalendarUnknown, inst.ID)
	}
	per, err := inst.Bond.AccruedPerUnit(at)
	if err != nil {
		return dnum.Zero, err
	}
	if !(per > 0) {
		return dnum.Zero, nil
	}
	return dnum.NewFromFloat(per).Mul(dnum.NewFromInt(steps)).Mul(inst.QuantityStep).Round(inst.MoneyScale), nil
}

// fillAccrued is the accrued interest of a bond fill and the clean notional the Book books it with. The venue's
// own figure (FillReport.Accrued, incremental reports) wins over the model. A venue that quotes dirty prices
// (BondTerms.QuoteMode) has the interest inside its price: the clean cost is the reported cost less it.
func (s *Store) fillAccrued(inst Instrument, report FillReport, steps int64, cost dnum.Dec) (accrued, clean dnum.Dec, err error) {
	clean = cost
	if inst.Bond == nil || !inst.settlement().Accrued {
		return dnum.Zero, clean, nil
	}
	accrued = report.Accrued
	if !report.Cumulative && accrued.IsPositive() {
		accrued = accrued.Round(inst.MoneyScale)
	} else if accrued, err = bondTradeAccrued(inst, s.Env().Calendars(), steps, report.AtMS); err != nil {
		return dnum.Zero, cost, err
	}
	if inst.Bond.QuoteMode == BondQuoteDirty {
		clean = cost.Sub(accrued)
		if !clean.IsPositive() {
			return dnum.Zero, cost, errors.New("execution: dirty bond fill is smaller than its accrued interest")
		}
	}
	return accrued, clean, nil
}
