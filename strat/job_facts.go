package strat

import (
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
)

// Rules is the read-only essentials of the rule set of the job's instrument (job.Rules()). It is what a strategy
// may adapt to; sizing, rounding and admission are done by the framework.
type Rules struct {
	// Known is false when the instrument has no rule set (a literal instrument outside a catalog): the other
	// fields then carry neutral values (Multiplier 1, ShortAllowed from the instrument kind).
	Known        bool
	ShortAllowed bool // an order may open a short position (otherwise OpenOrder rejects with no_short)
	SellLockDays int  // N of T+N: a quantity bought is sellable N trading days later, 0 = same day
	Lot          float64
	QtyStep      float64
	MinQty       float64
	MinNotional  float64
	Tick         float64
	Multiplier   float64 // value of one quantity unit per unit of price
	Inverse      bool    // settled in the base currency
	Fractional   bool    // quantities below one lot may be traded in QtyStep increments
	// AdjustableLeverage tells that the leverage of an order is the caller's choice (EnterReq.Leverage, account
	// leverage). Elsewhere (fully paid instruments, fixed margin rates) leverage is ignored.
	AdjustableLeverage bool
	// Margined tells that positions are margined (contracts); false for fully paid instruments, which ignore margin_mode.
	Margined     bool
	MaxLeverage  float64 // 0 = unknown
	PriceLimit   bool    // the exchange locks the price at daily limits
	LimitUpPct   float64 // regular daily band as a fraction of the reference price, 0 = unknown
	LimitDownPct float64
}

// jobFacts caches the Rules view for the rule set it was built from.
type jobFacts struct {
	rs    *rule.RuleSet
	rules Rules
}

func rulesOf(rs *rule.RuleSet) Rules {
	size, trade, margin := rs.Sizing(), rs.Tradability(), rs.Margin()
	out := Rules{Known: true, ShortAllowed: rs.ShortAllowed(), SellLockDays: rs.SellLockDays(),
		Lot: size.Lot, QtyStep: size.QtyStep, MinQty: size.MinQty, MinNotional: size.MinNotional, Tick: size.Tick,
		Multiplier: rs.Multiplier(), Inverse: rs.Inverse(), Fractional: size.Fractional,
		AdjustableLeverage: margin.Mode == "leverage", Margined: margin.Mode != "cash", PriceLimit: trade.PriceLimit == "lock",
		LimitUpPct: trade.LimitUpPct, LimitDownPct: trade.LimitDownPct}
	if out.AdjustableLeverage {
		out.MaxLeverage = margin.MaxLeverage
		for _, tier := range margin.Tiers {
			if tier.MaxLeverage > out.MaxLeverage {
				out.MaxLeverage = tier.MaxLeverage
			}
		}
	}
	return out
}

// Rules returns the rule facts of the job's instrument. The result is a copy: changing it changes nothing. In a
// backtest with dated rule versions they are the facts in force at the current bar's time (the end of the bar: the
// time the strategy decides), so the strategy sizes with the lot, minimum and tick of its own time.
func (v JobFacts) Rules() Rules {
	s := v.j
	if s == nil || s.Ins == nil {
		return Rules{Multiplier: 1, ShortAllowed: true}
	}
	if s.Ins.ID > 0 {
		if symbols := s.effectiveSymbols(); symbols != nil {
			var atMS int64
			if s.Env != nil {
				atMS = s.Env.TimeStop
			}
			if rs, err := symbols.RuleSetAt(s.Ins.ID, atMS); err == nil && rs != nil {
				if s.facts.rs != rs {
					s.facts = jobFacts{rs: rs, rules: rulesOf(rs)}
				}
				return s.facts.rules
			}
		}
	}
	mult := s.Ins.Multiplier
	if !(mult > 0) {
		mult = 1
	}
	return Rules{Multiplier: mult, Inverse: s.Ins.Inverse, Lot: s.Ins.Lot, MinQty: s.Ins.MinQty, Tick: s.Ins.Tick,
		Fractional: s.Ins.Fractional, ShortAllowed: s.Ins.Kind != orm.KindSpot,
		AdjustableLeverage: s.Ins.Kind != orm.KindSpot && s.Ins.Kind != "", Margined: s.Ins.Kind != orm.KindSpot && s.Ins.Kind != "", MaxLeverage: s.Ins.MaxLeverage}
}

// ---- calendar and session helpers ----

// Cal returns the trading calendar of the job's instrument; calendar.FullDay for a market that trades around
// the clock. All its methods are safe on the result.
func (v JobFacts) Cal() *calendar.Calendar {
	s := v.j
	if s == nil || s.Ins == nil {
		return calendar.FullDay
	}
	return s.Ins.Calendar()
}

// TradingDay returns the trading day (YYYYMMDD in the calendar's zone) the current bar belongs to; ok is false
// between trading days.
func (v JobFacts) TradingDay() (int32, bool) {
	s := v.j
	if s == nil || s.Env == nil {
		return 0, false
	}
	return s.Facts().Cal().TradingDay(s.Env.TimeStop - 1)
}

// IsOpen reports whether the instrument's market is open (bar-forming session) at the end of the current bar's
// last tick; always true around the clock.
func (v JobFacts) IsOpen() bool {
	s := v.j
	if s == nil || s.Env == nil {
		return false
	}
	return s.Facts().Cal().IsOpen(s.Env.TimeStop - 1)
}

// ---- positions ----

// PositionSide is one side of the account's position in the job's instrument. Quantities are in the
// instrument's quantity unit (shares, coins, contracts).
type PositionSide struct {
	Qty       float64 // total held
	Sellable  float64 // may be closed now: excludes T+N locked quantity and quantity reserved by working orders
	Today     float64 // opened since the last trading-day roll
	Yesterday float64 // carried over a roll
	// AvgCost is the average entry price in raw (unadjusted) price units, 0 when flat or unknown.
	AvgCost float64
	// Unrealized is the open profit at Mark in the instrument's settlement currency; UnrealizedBase is the same
	// in the account base currency (0 when BaseKnown is false).
	Unrealized     float64
	UnrealizedBase float64
}

// Exposure is the account's position in the job's instrument, read from the account ledger (the position
// truth), not from the strategy's own order list.
type Exposure struct {
	Long, Short PositionSide
	Currency    string  // settlement currency of the instrument
	Base        string  // account base currency
	Mark        float64 // raw last price used to value the position, 0 when unknown
	BaseKnown   bool    // a conversion rate to the base currency is known
}

// Net is Long.Qty - Short.Qty.
func (e Exposure) Net() float64 { return e.Long.Qty - e.Short.Qty }

// Exposure returns the position of the job's account in the job's instrument. ok is false when the runtime
// has no account ledger for it (real accounts: use job.Position and the order list).
func (v JobFacts) Exposure() (Exposure, bool) {
	s := v.j
	if s == nil || s.Ins == nil || s.host() == nil {
		return Exposure{}, false
	}
	b := s.host().AccountBridge()
	if b == nil {
		return Exposure{}, false
	}
	return b.Exposure(s.effectiveAccountKey(), s.Ins.ID)
}
