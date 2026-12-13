package execution

import (
	"errors"
	"maps"
	"math"
	"slices"
)

// Ledger is the quantity-based accounting of one strategy sleeve: cash, signed quantities per instrument,
// marks, fees, slippage, funding and turnover. Marks drift between decisions; only Trade changes quantities.
// Sleeve (float64, the fast path of factor replay) and BookLedger (dnum, backed by Book) implement it with the
// rules of ledger_rules.go.
type Ledger interface {
	// Mark records the latest observable quote of sid. now is the engine billing step.
	Mark(sid int32, q Quote, now int64) error
	// Trade moves sid to the target signed quantity at quote q, paying fee (rate on traded notional) and
	// slip (fraction against the trade direction).
	Trade(sid int32, qty float64, q Quote, fee, slip float64) error
	// Funding books one realized funding settlement (a duplicate ID is an error).
	Funding(f FundingObservation, now int64) error
	// Liquidate closes every position at its last mark and writes the account off. It returns the NAV before.
	Liquidate() float64
	// State is the current cash, NAV, cumulative costs and quantities.
	State() LedgerState
}

// LedgerState is a Ledger snapshot.
type LedgerState struct {
	Cash, NAV, Fees, Slippage, Funding, Turnover float64
	Quantities                                   map[int32]float64
}

// SleeveObserver sees every price-change point of a Sleeve. It must not read or change the ledger.
type SleeveObserver interface {
	// Move: held qty of sid moved from -> to.
	Move(sid int32, qty, from, to float64)
	// Trade: quantity old -> next at the unslipped price, with the fee and slippage of the trade.
	Trade(sid int32, old, next, price, cost, slip float64)
	// PIT books an exit cost (negative: refund) of sid.
	PIT(sid int32, cost float64)
}

type sleevePITExit struct {
	qty, price, penalty float64
	atMS                int64
}

// Sleeve is the float64 Ledger: cash, quantities and costs in plain float64, funding with the net-long APR
// approximation and PIT exits. It is the unit factor replay runs on.
type Sleeve struct {
	spots                                   map[int32]bool
	cash, fees, slippage, funding, turnover float64
	quantities                              map[int32]float64
	marks                                   map[int32]Quote
	fundingIDs                              map[string]bool
	obs                                     SleeveObserver

	fundingApr     float64         // percent per year charged on the net long notional
	fundingStep    int64           // billing step (Mark `now`) of fundingNet
	fundingNet     float64         // signed funding terms of the step so far (floored at 0 when booked)
	fundingPending bool            // the step has terms / marks not settled yet
	fundingMarked  map[int32]int64 // instrument -> last billing step it was marked in
	fundingBilled  map[int32]int64 // instrument -> time its funding is already billed up to
	pitExits       map[int32]sleevePITExit
	pitPenaltyBps  float64
	gapLoss        float64
	delistLoss     float64
	liquidated     bool
}

// NewSleeve creates a sleeve holding nav in cash.
func NewSleeve(nav float64) (*Sleeve, error) {
	if nav <= 0 || !isFinite(nav) {
		return nil, errors.New("execution: invalid initial strategy NAV")
	}
	return &Sleeve{cash: nav, spots: map[int32]bool{}, quantities: map[int32]float64{}, marks: map[int32]Quote{}, fundingMarked: map[int32]int64{}, fundingBilled: map[int32]int64{}, fundingIDs: map[string]bool{}}, nil
}

var _ Ledger = (*Sleeve)(nil)

// SetObserver installs (or, with nil, removes) the observer.
func (s *Sleeve) SetObserver(o SleeveObserver) { s.obs = o }

// SetSpotSIDs marks SIDs whose valuation contract is unleveraged spot.
func (s *Sleeve) SetSpotSIDs(sids ...int32) {
	for _, sid := range sids {
		if sid > 0 {
			s.spots[sid] = true
		}
	}
}

// IsSpot reports whether sid is registered as unleveraged spot.
func (s *Sleeve) IsSpot(sid int32) bool { return s != nil && s.spots[sid] }

// Quantity is the held signed quantity of sid.
func (s *Sleeve) Quantity(sid int32) float64 { return s.quantities[sid] }

// Positions is the live quantity table (read only; zero-quantity entries may exist).
func (s *Sleeve) Positions() map[int32]float64 { return s.quantities }

// MarkOf returns the latest mark of sid.
func (s *Sleeve) MarkOf(sid int32) (Quote, bool) { q, ok := s.marks[sid]; return q, ok }

// Marks is the live mark table (read only).
func (s *Sleeve) Marks() map[int32]Quote { return s.marks }

// HasMark reports whether a valuation quote has been recorded for sid.
func (s *Sleeve) HasMark(sid int32) bool {
	if s == nil {
		return false
	}
	_, ok := s.marks[sid]
	return ok
}

// Cash is the settled cash.
func (s *Sleeve) Cash() float64 { return s.cash }

// Liquidated reports whether Liquidate was called.
func (s *Sleeve) Liquidated() bool { return s.liquidated }

// PITExitLosses returns the cumulative adverse cost booked by PIT exits: gap = hindsight-avoiding adjustment of
// recovered gaps, delist = penalty of exits whose data never resumed (so far).
func (s *Sleeve) PITExitLosses() (gap, delist float64) { return s.gapLoss, s.delistLoss }

// NeverSeen reports whether sid was never marked, held or PIT-exited.
func (s *Sleeve) NeverSeen(sid int32) bool {
	if _, ok := s.marks[sid]; ok {
		return false
	}
	if s.quantities[sid] != 0 {
		return false
	}
	_, ok := s.pitExits[sid]
	return !ok
}

// SetPITDelistPenaltyBps sets the extra adverse penalty (bp of notional) charged when a position is closed
// because its instrument dropped out of the PIT universe.
func (s *Sleeve) SetPITDelistPenaltyBps(bps float64) {
	if bps > 0 && isFinite(bps) {
		s.pitPenaltyBps = bps
	}
}

// SetFundingApr enables the funding approximation: percent per year charged on the NET LONG notional of the
// whole sleeve, max(0, long notional - short notional), for the time between marks.
func (s *Sleeve) SetFundingApr(apr float64) {
	if apr > 0 && isFinite(apr) {
		s.fundingApr = apr
	}
}

// Valuation is the NAV with quotes overriding the marks; fallback is returned when any held instrument has no
// valid price or the NAV is not positive.
func (s *Sleeve) Valuation(quotes map[int32]Quote, fallback float64) float64 {
	nav := s.cash
	for sid, qty := range s.quantities {
		if qty == 0 {
			continue
		}
		price := s.marks[sid].Price
		if q, ok := quotes[sid]; ok && q.Price > 0 && isFinite(q.Price) {
			price = q.Price
		}
		if price <= 0 || !isFinite(price) {
			return fallback
		}
		nav += qty * price
	}
	if nav <= 0 || !isFinite(nav) {
		return fallback
	}
	return nav
}

func (s *Sleeve) revalue(sid int32, to float64) {
	if s.obs == nil {
		return
	}
	if old, ok := s.marks[sid]; ok {
		s.obs.Move(sid, s.quantities[sid], old.Price, to)
	}
}

// Revalue books the move of the held quantity of sid from its previous mark to price with the observer.
func (s *Sleeve) Revalue(sid int32, price float64) { s.revalue(sid, price) }

// Mark records a quote. The funding of the interval since the previous mark is accrued first.
func (s *Sleeve) Mark(sid int32, q Quote, now int64) error {
	if sid <= 0 || q.Price <= 0 || !isFinite(q.Price) || q.AtMS > now || q.AvailableAt > now || q.AtMS < 0 || q.AvailableAt < q.AtMS {
		return errors.New("execution: invalid/unavailable quote")
	}
	if old, ok := s.marks[sid]; ok && q.AtMS < old.AtMS {
		return errors.New("execution: mark moved backwards")
	}
	if s.fundingApr > 0 {
		if now != s.fundingStep {
			s.SettleFunding()
			s.fundingStep, s.fundingNet = now, 0
		}
		if old, ok := s.marks[sid]; ok {
			s.fundingPending = true
			s.accrueFunding(sid, old, q.AtMS, now)
		}
	}
	if ex, ok := s.pitExits[sid]; ok && q.AtMS > ex.atMS {
		s.resolveRecovered(sid, ex, q.Price)
	}
	s.revalue(sid, q.Price)
	s.marks[sid] = q
	return nil
}

// State settles pending funding and returns the snapshot. Quantities is a copy.
func (s *Sleeve) State() LedgerState {
	s.SettleFunding()
	nav := s.cash
	for _, sid := range sortedSIDs(s.quantities) {
		nav += s.quantities[sid] * s.marks[sid].Price
	}
	return LedgerState{s.cash, nav, s.fees, s.slippage, s.funding, s.turnover, maps.Clone(s.quantities)}
}

func sortedSIDs(values map[int32]float64) []int32 {
	keys := make([]int32, 0, len(values))
	for sid := range values {
		keys = append(keys, sid)
	}
	slices.Sort(keys)
	return keys
}

// Trade moves sid to quantity qty at quote q. The caller validated qty and q.
func (s *Sleeve) Trade(sid int32, qty float64, q Quote, fee, slip float64) error {
	s.revalue(sid, q.Price)
	old := s.quantities[sid]
	delta := qty - old
	price := q.Price
	switch SlipDirection(delta) {
	case 1:
		price *= 1 + slip
	case -1:
		price *= 1 - slip
	}
	cost := math.Abs(delta*price) * fee
	slipCost := math.Abs(delta * (price - q.Price))
	s.cash -= delta*price + cost
	s.fees += cost
	s.slippage += slipCost
	s.turnover += math.Abs(delta * q.Price)
	if s.obs != nil {
		s.obs.Trade(sid, old, qty, q.Price, cost, slipCost)
	}
	s.quantities[sid] = qty
	s.marks[sid] = q
	return nil
}

// Funding is an explicit realized settlement, never an inferred venue schedule. It reports whether cash moved
// (spot settlements are recorded for deduplication only).
func (s *Sleeve) Funding(f FundingObservation, now int64) error {
	_, err := s.ApplyFunding(f, now)
	return err
}

// ApplyFunding is Funding that also reports whether cash moved.
func (s *Sleeve) ApplyFunding(f FundingObservation, now int64) (bool, error) {
	s.SettleFunding()
	if f.ID == "" || f.SID <= 0 || f.AtMS != now || f.AvailableAt > now || f.AvailableAt < 0 || !isFinite(f.Rate) {
		return false, errors.New("execution: funding settlement unavailable or delivered late")
	}
	if s.fundingIDs[f.ID] {
		return false, errors.New("execution: duplicate funding settlement")
	}
	if FundingExempt(s.IsSpot(f.SID)) {
		s.fundingIDs[f.ID] = true
		return false, nil
	}
	q, ok := s.marks[f.SID]
	if !ok {
		return false, errors.New("execution: funding requires valuation mark")
	}
	cost := s.quantities[f.SID] * q.Price * f.Rate
	s.cash -= cost
	s.funding += cost
	s.fundingIDs[f.ID] = true
	return true, nil
}

// EndChunk drops deduplication IDs only after the caller advances past all settlements in an immutable,
// non-overlapping chunk.
func (s *Sleeve) EndChunk() { clear(s.fundingIDs) }

// Liquidate closes every position at its last mark and writes the account off: NAV is 0 from here on. It
// returns the NAV before the write-off. Fees and slippage of the forced close are not charged.
func (s *Sleeve) Liquidate() float64 {
	before := s.State().NAV
	for _, sid := range sortedSIDs(s.quantities) {
		s.revalue(sid, s.marks[sid].Price)
	}
	s.quantities = map[int32]float64{}
	s.cash = WriteOffNAV
	s.liquidated = true
	return before
}

// CloseTerminal cashes the held quantity of sid at the per-unit settlement value and forgets the instrument's
// quantity and mark.
func (s *Sleeve) CloseTerminal(sid int32, value float64) error {
	amount := s.quantities[sid] * value
	if !isFinite(value) || !isFinite(amount) || !isFinite(s.cash+amount) {
		return errors.New("execution: unrepresentable terminal cash")
	}
	if m, ok := s.marks[sid]; ok && s.obs != nil {
		s.obs.Move(sid, s.quantities[sid], m.Price, value)
	}
	s.cash += amount
	delete(s.quantities, sid)
	delete(s.marks, sid)
	return nil
}

// ExitAtLastMark force-closes the positions of instruments that dropped out of the point-in-time universe: each
// is sold (long) or bought back (short) at its last valid mark with the usual slippage and fee. Returns the SIDs
// actually closed (sorted). NAV is continuous (qty x last mark -> cash minus costs).
func (s *Sleeve) ExitAtLastMark(sorted []int32, fee, slip float64) []int32 {
	s.SettleFunding()
	var closed []int32
	for _, sid := range sorted {
		qty := s.quantities[sid]
		if qty == 0 {
			continue
		}
		mark, ok := s.marks[sid]
		if !ok || mark.Price <= 0 || !isFinite(mark.Price) {
			continue
		}
		price := mark.Price
		if s.pitExits == nil {
			s.pitExits = map[int32]sleevePITExit{}
		}
		pen := math.Abs(qty) * mark.Price * s.pitPenaltyBps / 10000
		s.pitExits[sid] = sleevePITExit{qty: qty, price: mark.Price, atMS: mark.AtMS, penalty: pen}
		s.cash -= pen
		s.delistLoss += pen
		if s.obs != nil {
			s.obs.PIT(sid, pen)
		}
		if qty > 0 {
			price *= 1 - slip
		} else {
			price *= 1 + slip
		}
		cost := math.Abs(qty*price) * fee
		s.cash += qty*price - cost
		s.fees += cost
		s.slippage += math.Abs(qty * (price - mark.Price))
		s.turnover += math.Abs(qty * mark.Price)
		if s.obs != nil {
			s.obs.Trade(sid, qty, 0, mark.Price, cost, math.Abs(qty*(price-mark.Price)))
		}
		delete(s.quantities, sid)
		closed = append(closed, sid)
	}
	return closed
}

// resolveRecovered handles an instrument whose data resumes after a PIT exit (data_gap): the delist penalty is
// refunded, and the position is charged the adverse move across the hole as if it had been closed at the worse
// of the last mark before and the first mark after it.
func (s *Sleeve) resolveRecovered(sid int32, ex sleevePITExit, next float64) {
	delete(s.pitExits, sid)
	s.cash += ex.penalty
	s.delistLoss -= ex.penalty
	if s.obs != nil {
		s.obs.PIT(sid, -ex.penalty)
	}
	var loss float64
	if ex.qty > 0 && next < ex.price {
		loss = ex.qty * (ex.price - next)
	} else if ex.qty < 0 && next > ex.price {
		loss = -ex.qty * (next - ex.price)
	}
	if loss > 0 {
		s.cash -= loss
		s.gapLoss += loss
		if s.obs != nil {
			s.obs.PIT(sid, loss)
		}
	}
}

// accrueFunding is the signed funding term of one marked instrument: qty x previous mark price x apr x its own
// interval (capped; negative for a short). See addFundingTerm for how the terms of one billing step combine.
func (s *Sleeve) accrueFunding(sid int32, old Quote, atMS, now int64) {
	if FundingExempt(s.IsSpot(sid)) {
		return
	}
	qty := s.quantities[sid]
	if qty == 0 {
		return
	}
	s.fundingMarked[sid] = now
	t, billed := s.fundingBilled[sid]
	if billed {
		delete(s.fundingBilled, sid)
	}
	dt, ok := FundingAccrualMS(old.AtMS, atMS, t, billed)
	if !ok || old.Price <= 0 {
		return
	}
	s.addFundingTerm(qty * old.Price * s.fundingApr / 100 * float64(dt) / FundingYearMS)
}

// addFundingTerm adds one signed term to the step's sum and books the change of max(0, sum): the sum is exactly
// the step's net charge once the step is complete, and the order the instruments are marked in does not change it.
func (s *Sleeve) addFundingTerm(c float64) {
	if c == 0 {
		return
	}
	prev := s.fundingNet
	s.fundingNet += c
	var delta float64
	if FundingNetUnfloored(prev >= 0, s.fundingNet >= 0) {
		delta = c // exactly the term (bitwise the per-leg charge of a long-only book)
	} else {
		delta = math.Max(s.fundingNet, 0) - math.Max(prev, 0)
	}
	if delta != 0 {
		s.cash -= delta
		s.funding += delta
	}
}

// SettleFunding completes the pending billing step: held instruments without a mark in the step take part in
// the net with their last valid price when the sleeve holds a short. Called before anything reads or changes the
// cash or the quantities, and when the next step starts.
func (s *Sleeve) SettleFunding() {
	if !s.fundingPending {
		return
	}
	s.fundingPending = false
	var missing []int32
	short := false
	for sid, qty := range s.quantities {
		if FundingExempt(s.IsSpot(sid)) {
			continue
		}
		if qty < 0 {
			short = true
		}
		if qty != 0 {
			if t, ok := s.fundingMarked[sid]; !ok || t != s.fundingStep {
				missing = append(missing, sid)
			}
		}
	}
	if !short || len(missing) == 0 {
		return
	}
	slices.Sort(missing)
	for _, sid := range missing {
		m, ok := s.marks[sid]
		if !ok || m.Price <= 0 {
			continue
		}
		t, billed := s.fundingBilled[sid]
		dt, due := FundingAccrualMS(m.AtMS, s.fundingStep, t, billed)
		if !due {
			continue
		}
		s.fundingBilled[sid] = s.fundingStep
		s.addFundingTerm(s.quantities[sid] * m.Price * s.fundingApr / 100 * float64(dt) / FundingYearMS)
	}
}

// AdjustCash changes the settled cash by delta without any cost or trace: a seam for restoring a sleeve and for
// test fixtures that seed positions directly through Positions and Marks.
func (s *Sleeve) AdjustCash(delta float64) { s.cash += delta }
