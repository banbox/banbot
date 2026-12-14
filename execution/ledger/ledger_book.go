package ledger

import (
	"errors"
	"math"
	"strconv"

	"github.com/banbox/banbot/pkg/stats"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/market/rule"
)

// BookLedger is the dnum Ledger: the sleeve runs on an in-memory Book (decimal cash, integer steps, journaled
// fills, events). It follows the same rules as Sleeve (ledger_rules.go, the net funding accrual) and differs in
// the arithmetic: quantities are whole steps of BookLedgerStep, amounts are rounded to MoneyScale decimals.
// Use it where exact decimal bookkeeping matters more than speed; factor replay uses Sleeve.
type BookLedger struct {
	book       *Book
	currency   string
	spots      map[int32]bool
	ids        map[int32]string
	marks      map[int32]Quote
	fundingIDs map[string]bool
	fund       fundingAccrual
	fees       dnum.Dec
	slippage   dnum.Dec
	funding    dnum.Dec
	turnover   dnum.Dec
	seq        uint64
	liquidated bool
}

const (
	// BookLedgerCurrency is the settlement and base currency of a BookLedger.
	BookLedgerCurrency = "USDT"
	// BookLedgerScale is the number of decimals of its amounts and the exponent of its quantity step.
	BookLedgerScale = 8
)

var bookLedgerStep = dnum.New(1, -BookLedgerScale)

// NewBookLedger creates a BookLedger holding nav in cash.
func NewBookLedger(nav float64) (*BookLedger, error) {
	if nav <= 0 || !stats.IsFinite(nav) {
		return nil, errors.New("execution: invalid initial strategy NAV")
	}
	book, err := NewBook(BookOptions{Base: BookLedgerCurrency, NoDedup: true})
	if err != nil {
		return nil, err
	}
	l := &BookLedger{book: book, currency: BookLedgerCurrency, spots: map[int32]bool{}, ids: map[int32]string{}, marks: map[int32]Quote{}, fundingIDs: map[string]bool{}, fund: newFundingAccrual()}
	if _, err := book.Apply(BookEvent{ID: "init", Kind: EventDeposit, Currency: l.currency, Amount: dnum.NewFromFloat(nav).Round(BookLedgerScale)}); err != nil {
		return nil, err
	}
	return l, nil
}

var _ Ledger = (*BookLedger)(nil)

// SetSpotSIDs marks SIDs whose valuation contract is unleveraged spot (call before the first trade).
func (l *BookLedger) SetSpotSIDs(sids ...int32) {
	for _, sid := range sids {
		if sid > 0 {
			l.spots[sid] = true
		}
	}
}

// SetFundingApr enables the net-long funding approximation (same rule as Sleeve.SetFundingApr).
func (l *BookLedger) SetFundingApr(apr float64) { l.fund.SetApr(apr) }

// Book is the underlying ledger.
func (l *BookLedger) Book() *Book { return l.book }

func (l *BookLedger) isSpot(sid int32) bool { return l.spots[sid] }

func (l *BookLedger) instrument(sid int32) (string, error) {
	if id, ok := l.ids[sid]; ok {
		return id, nil
	}
	id := "s" + strconv.Itoa(int(sid))
	val := ValuationLinearPerpetual
	if l.spots[sid] {
		val = ValuationSpot
	}
	inst := Instrument{ID: id, Version: "v1", Valuation: val, SettlementCurrency: l.currency, QuantityStep: bookLedgerStep,
		ContractSize: dnum.NewFromInt(1), PriceTick: bookLedgerStep, MoneyScale: BookLedgerScale, MinSteps: 1}
	if err := l.book.Register(inst); err != nil {
		return "", err
	}
	l.ids[sid] = id
	return id, nil
}

func (l *BookLedger) event(kind string) string {
	l.seq++
	return kind + strconv.FormatUint(l.seq, 10)
}

func (l *BookLedger) steps(id string) int64 { return l.book.Position(id).Net() }

func stepsToQty(steps int64) float64 { return float64(steps) / math.Pow10(BookLedgerScale) }

// Mark records a quote and accrues the funding approximation.
func (l *BookLedger) Mark(sid int32, q Quote, now int64) error {
	if sid <= 0 || q.Price <= 0 || !stats.IsFinite(q.Price) || q.AtMS > now || q.AvailableAt > now || q.AtMS < 0 || q.AvailableAt < q.AtMS {
		return errors.New("execution: invalid/unavailable quote")
	}
	if old, ok := l.marks[sid]; ok && q.AtMS < old.AtMS {
		return errors.New("execution: mark moved backwards")
	}
	if l.fund.apr > 0 {
		if now != l.fund.step {
			if err := l.settleFunding(); err != nil {
				return err
			}
			l.fund.NextStep(now)
		}
		if old, ok := l.marks[sid]; ok {
			l.fund.pending = true
			qty := 0.0
			if id, ok := l.ids[sid]; ok {
				qty = stepsToQty(l.steps(id))
			}
			if err := l.bookFunding(sid, l.fund.Accrue(FundingExempt(l.isSpot(sid)), sid, qty, old, q.AtMS, now)); err != nil {
				return err
			}
		}
	}
	l.marks[sid] = q
	return nil
}

func (l *BookLedger) quantities() map[int32]float64 {
	out := make(map[int32]float64, len(l.ids))
	for sid, id := range l.ids {
		if n := l.steps(id); n != 0 {
			out[sid] = stepsToQty(n)
		}
	}
	return out
}

// bookFunding posts a funding charge (positive = paid) as an explicit funding amount of instrument sid.
func (l *BookLedger) bookFunding(sid int32, delta float64) error {
	if delta == 0 {
		return nil
	}
	id, err := l.instrument(sid)
	if err != nil {
		return err
	}
	amount := dnum.NewFromFloat(-delta).Round(BookLedgerScale)
	if amount.IsZero() {
		return nil
	}
	if _, err := l.book.Apply(BookEvent{ID: l.event("fa"), Kind: EventFunding, Instrument: id, Amount: amount}); err != nil {
		return err
	}
	l.funding = l.funding.Add(amount.Neg())
	return nil
}

func (l *BookLedger) settleFunding() error {
	if !l.fund.pending {
		return nil
	}
	quantities := l.quantities()
	// the settle deltas are account-level; they are posted on the lowest held perpetual
	deltas := l.fund.Settle(quantities, l.isSpot, func(sid int32) (Quote, bool) { q, ok := l.marks[sid]; return q, ok })
	for _, d := range deltas {
		var sid int32
		for s := range quantities {
			if !l.isSpot(s) && (sid == 0 || s < sid) {
				sid = s
			}
		}
		if err := l.bookFunding(sid, d); err != nil {
			return err
		}
	}
	return nil
}

// Trade moves sid to quantity qty (rounded to whole steps) at quote q.
func (l *BookLedger) Trade(sid int32, qty float64, q Quote, fee, slip float64) error {
	if err := l.settleFunding(); err != nil {
		return err
	}
	if !ValidCosts(fee, slip) || !stats.IsFinite(qty) {
		return errors.New("execution: invalid target/costs")
	}
	id, err := l.instrument(sid)
	if err != nil {
		return err
	}
	target := int64(math.Round(qty * math.Pow10(BookLedgerScale)))
	delta := target - l.steps(id)
	l.marks[sid] = q
	if delta == 0 {
		return nil
	}
	px := dnum.NewFromFloat(q.Price)
	fill := px
	side := Buy
	switch SlipDirection(float64(delta)) {
	case 1:
		fill = px.Mul(dnum.NewFromInt(1).Add(dnum.NewFromFloat(slip)))
	case -1:
		fill = px.Mul(dnum.NewFromInt(1).Sub(dnum.NewFromFloat(slip)))
		side = Sell
	}
	n := delta
	if n < 0 {
		n = -n
	}
	units := dnum.NewFromInt(n).Mul(bookLedgerStep)
	cost := units.Mul(fill).Mul(dnum.NewFromFloat(fee)).Round(BookLedgerScale)
	res, err := l.book.ApplyTrade(Trade{ID: l.event("t"), Instrument: id, Side: side, Offset: rule.OffsetNone, Steps: n, Price: fill, AtMS: q.AtMS,
		Fee: &FeeBreakdown{Currency: l.currency, Total: cost, Commission: cost}})
	if err != nil {
		return err
	}
	_ = res
	l.fees = l.fees.Add(cost)
	l.slippage = l.slippage.Add(units.Mul(fill.Sub(px).Abs()))
	l.turnover = l.turnover.Add(units.Mul(px))
	return nil
}

// Funding books one realized funding settlement.
func (l *BookLedger) Funding(f FundingObservation, now int64) error {
	if err := l.settleFunding(); err != nil {
		return err
	}
	if f.ID == "" || f.SID <= 0 || f.AtMS != now || f.AvailableAt > now || f.AvailableAt < 0 || !stats.IsFinite(f.Rate) {
		return errors.New("execution: funding settlement unavailable or delivered late")
	}
	if l.fundingIDs[f.ID] {
		return errors.New("execution: duplicate funding settlement")
	}
	if FundingExempt(l.isSpot(f.SID)) {
		l.fundingIDs[f.ID] = true
		return nil
	}
	q, ok := l.marks[f.SID]
	if !ok {
		return errors.New("execution: funding requires valuation mark")
	}
	id, err := l.instrument(f.SID)
	if err != nil {
		return err
	}
	cost := dnum.NewFromFloat(stepsToQty(l.steps(id)) * q.Price * f.Rate).Round(BookLedgerScale)
	if !cost.IsZero() {
		if _, err := l.book.Apply(BookEvent{ID: l.event("f"), Kind: EventFunding, Instrument: id, Amount: cost.Neg()}); err != nil {
			return err
		}
		l.funding = l.funding.Add(cost)
	}
	l.fundingIDs[f.ID] = true
	return nil
}

// EndChunk drops the funding deduplication IDs.
func (l *BookLedger) EndChunk() { clear(l.fundingIDs) }

func (l *BookLedger) marksTable() MarkTable {
	t := make(MarkTable, len(l.ids))
	for sid, id := range l.ids {
		if q, ok := l.marks[sid]; ok {
			t[id] = dnum.NewFromFloat(q.Price)
		}
	}
	return t
}

// State is the snapshot in float64 (the interface is float64 for both implementations).
func (l *BookLedger) State() LedgerState {
	_ = l.settleFunding()
	if l.liquidated {
		return LedgerState{Fees: l.fees.InexactFloat64(), Slippage: l.slippage.InexactFloat64(), Funding: l.funding.InexactFloat64(), Turnover: l.turnover.InexactFloat64(), Quantities: map[int32]float64{}}
	}
	st := LedgerState{Fees: l.fees.InexactFloat64(), Slippage: l.slippage.InexactFloat64(), Funding: l.funding.InexactFloat64(), Turnover: l.turnover.InexactFloat64(), Quantities: l.quantities()}
	st.Cash = l.book.Cash(l.currency).Available.InexactFloat64()
	if v, err := l.book.Value(l.marksTable(), nil); err == nil {
		st.NAV = v.Equity.InexactFloat64()
	}
	return st
}

// Liquidate closes every position at its last mark without costs and writes the account off.
func (l *BookLedger) Liquidate() float64 {
	before := l.State().NAV
	for sid, id := range l.ids {
		n := l.steps(id)
		if n == 0 {
			continue
		}
		side, abs := Sell, n
		if n < 0 {
			side, abs = Buy, -n
		}
		px := dnum.NewFromFloat(l.marks[sid].Price)
		_, _ = l.book.ApplyTrade(Trade{ID: l.event("l"), Instrument: id, Side: side, Offset: rule.OffsetNone, Steps: abs, Price: px, AtMS: l.marks[sid].AtMS,
			Fee: &FeeBreakdown{Currency: l.currency}})
	}
	l.liquidated = true
	return before
}
