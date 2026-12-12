// Package backtest provides a quantity-based strategy book. Marks drift between
// decisions; only explicit target execution changes quantities.
package backtest

import (
	"encoding/json"
	"errors"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/factor"
	"github.com/banbox/banbot/utils"
	"maps"
	"math"
	"sort"
)

type Quote = execution.Quote
type Funding = execution.FundingObservation
type State struct {
	Cash, NAV, Fees, Slippage, Funding, Turnover float64
	Quantities                                   map[int32]float64
}
type Book struct {
	terminals                               map[int32]TerminalSettlement
	spots                                   map[int32]bool
	cash, fees, slippage, funding, turnover float64
	quantities                              map[int32]float64
	marks                                   map[int32]Quote
	previous                                *factor.TargetPortfolio
	fundingIDs                              map[string]bool
	previousAllocation                      *factor.PortfolioTarget
	firstFill                               map[int32]int64
	entryPrices                             map[int32]float64
	driftThreshold                          float64
	policyState                             json.RawMessage
	stateVersion, ledgerCursor              uint64
	policySequence                          uint64
	policyLedgerCursor                      uint64
	fillFacts                               []bookFillFact
	acceptedProposals                       map[string]bookAcceptance
	// 071 PIT exits: positions closed because the instrument dropped out; resolved at recovery / end of run
	fundingApr          float64         // 081: percent per year charged on the net long notional, see SetFundingApr
	fundingStep         int64           // billing step (Mark `now`) of fundingNet
	fundingNet          float64         // signed funding terms of the step so far (floored at 0 when booked)
	fundingPending      bool            // the step has terms / marks not settled yet, see settleFunding
	fundingMarked       map[int32]int64 // instrument -> last billing step it was marked in
	fundingBilled       map[int32]int64 // instrument -> time its funding is already billed up to (no mark of its own)
	pitExits            map[int32]pitExit
	pitPenaltyBps       float64
	gapLoss, delistLoss float64
	// attribution observer (nil unless EnableAttribution); never read by the ledger itself
	attr    *attribution
	initNAV float64
	// liquidated: the book was written off (Liquidate)
	liquidated bool
}

func NewBook(nav float64) (*Book, error) {
	if nav <= 0 || !utils.IsFinite(nav) {
		return nil, errors.New("backtest: invalid initial strategy NAV")
	}
	return &Book{initNAV: nav, cash: nav, spots: map[int32]bool{}, quantities: map[int32]float64{}, marks: map[int32]Quote{}, fundingMarked: map[int32]int64{}, fundingBilled: map[int32]int64{}, fundingIDs: map[string]bool{}, firstFill: map[int32]int64{}, entryPrices: map[int32]float64{}, acceptedProposals: map[string]bookAcceptance{}}, nil
}

// SetSpotSIDs marks SIDs whose valuation contract is unleveraged spot: short
// target weights/quantities are rejected and perpetual funding never accrues.
func (b *Book) SetSpotSIDs(sids ...int32) {
	if b == nil || len(sids) == 0 {
		return
	}
	if b.spots == nil {
		b.spots = make(map[int32]bool, len(sids))
	}
	for _, sid := range sids {
		if sid > 0 {
			b.spots[sid] = true
		}
	}
}

// IsSpot reports whether sid is registered as an unleveraged spot instrument.
func (b *Book) IsSpot(sid int32) bool {
	return b != nil && b.spots[sid]
}

// SetDriftThreshold configures the no-trade mark-to-market weight buffer [0, 1).
// When both current weight w_cur and target weight w_target are non-zero with the
// same sign and |w_target - w_cur| < d, held units are preserved without trading.
// Zero (default) disables buffering.
func (b *Book) SetDriftThreshold(d float64) {
	if d > 0 && d < 1 && utils.IsFinite(d) {
		b.driftThreshold = d
	} else {
		b.driftThreshold = 0
	}
}

func (b *Book) DriftThreshold() float64 { return b.driftThreshold }

func (b *Book) executionValuationNAV(quotes map[int32]Quote, fallback float64) float64 {
	nav := b.cash
	for sid, qty := range b.quantities {
		if qty == 0 {
			continue
		}
		price := b.marks[sid].Price
		if q, ok := quotes[sid]; ok && q.Price > 0 && utils.IsFinite(q.Price) {
			price = q.Price
		}
		if price <= 0 || !utils.IsFinite(price) {
			return fallback
		}
		nav += qty * price
	}
	if nav <= 0 || !utils.IsFinite(nav) {
		return fallback
	}
	return nav
}

func (b *Book) withinDriftBand(sid int32, targetWeight, price, nav float64) bool {
	if b.driftThreshold <= 0 || targetWeight == 0 || price <= 0 || nav <= 0 {
		return false
	}
	curQty := b.quantities[sid]
	if curQty == 0 || curQty*targetWeight <= 0 {
		return false
	}
	wCur := curQty * price / nav
	return wCur*targetWeight > 0 && math.Abs(targetWeight-wCur) < b.driftThreshold
}
func (b *Book) Mark(sid int32, q Quote, now int64) error {
	if _, ok := b.terminals[sid]; ok {
		return errors.New("backtest: quote after committed terminal settlement")
	}
	if sid <= 0 || q.Price <= 0 || !utils.IsFinite(q.Price) || q.AtMS > now || q.AvailableAt > now || q.AtMS < 0 || q.AvailableAt < q.AtMS {
		return errors.New("backtest: invalid/unavailable quote")
	}
	if old, ok := b.marks[sid]; ok && q.AtMS < old.AtMS {
		return errors.New("backtest: mark moved backwards")
	}
	if b.fundingApr > 0 {
		if now != b.fundingStep {
			b.settleFunding()
			b.fundingStep, b.fundingNet = now, 0
		}
		if old, ok := b.marks[sid]; ok {
			b.fundingPending = true
			b.accrueFunding(sid, old, q.AtMS, now)
		}
	}
	if ex, ok := b.pitExits[sid]; ok && q.AtMS > ex.atMS {
		b.resolveRecovered(sid, ex, q.Price)
	}
	b.attrRevalue(sid, q.Price)
	b.marks[sid] = q
	b.ledgerCursor++
	return nil
}
func (b *Book) State() State {
	b.settleFunding()
	nav := b.cash
	for _, sid := range sortedKeys(b.quantities) {
		qty := b.quantities[sid]
		nav += qty * b.marks[sid].Price
	}
	return State{b.cash, nav, b.fees, b.slippage, b.funding, b.turnover, maps.Clone(b.quantities)}
}
func (b *Book) Execute(p *factor.TargetPortfolio, quotes map[int32]Quote, now int64, fee, slip float64) error {
	b.settleFunding()
	if p == nil || fee < 0 || slip < 0 || slip >= 1 || !utils.IsFinite(fee) || !utils.IsFinite(slip) {
		return errors.New("backtest: invalid target/costs")
	}
	spec := p.Spec()
	if now < spec.ExecutableAt || now >= spec.ExpireAt {
		return errors.New("backtest: target outside execution window")
	}
	effective, err := p.EffectiveTargets(b.previous)
	if err != nil {
		return err
	}
	targets := effective
	if spec.Mode == factor.Patch {
		// Patch leaves omitted quantities unchanged despite price or NAV drift.
		targets = p.Targets()
	}
	// Build the next previous-portfolio first so a failure leaves no partial state.
	next, err := factor.NewTargetPortfolio(spec, effective)
	if err != nil {
		return err
	}
	// Validate the whole portfolio before changing any cash or quantities.
	for sid := range targets {
		if b.IsSpot(sid) && targets[sid] < 0 {
			return errors.New("backtest: shorting is not allowed on spot instrument")
		}
		if done, err := b.TerminalQuoteExempt(sid, targets[sid] == 0); err != nil {
			return err
		} else if done {
			continue
		}
		q, ok := quotes[sid]
		if !ok || q.AtMS <= spec.DecisionTime || q.AtMS < spec.ExecutableAt || q.AtMS > now || q.AvailableAt > now || q.AvailableAt < q.AtMS || q.Price <= 0 || !utils.IsFinite(q.Price) {
			return errors.New("backtest: target requires a strictly later observable price")
		}
		if !utils.IsFinite(targets[sid] * spec.Budget.NAV / q.Price) {
			return errors.New("backtest: unrepresentable executable quantity")
		}
	}
	valNAV := b.executionValuationNAV(quotes, spec.Budget.NAV)
	for _, sid := range sortedKeys(targets) {
		w := targets[sid]
		if done, err := b.TerminalQuoteExempt(sid, w == 0); err != nil {
			return err
		} else if done {
			continue
		}
		q := quotes[sid]
		b.attrRevalue(sid, q.Price)
		qty := w * spec.Budget.NAV / q.Price
		if b.withinDriftBand(sid, w, q.Price, valNAV) {
			qty = b.quantities[sid]
		}
		delta := qty - b.quantities[sid]
		price := q.Price
		if delta > 0 {
			price *= 1 + slip
		} else if delta < 0 {
			price *= 1 - slip
		}
		notional := math.Abs(delta * q.Price)
		cost := math.Abs(delta*price) * fee
		b.cash -= delta*price + cost
		b.fees += cost
		b.slippage += math.Abs(delta * (price - q.Price))
		b.turnover += notional
		b.attr.trade(sid, b.quantities[sid], qty, q.Price, cost, math.Abs(delta*(price-q.Price)))
		b.recordFirstFill(sid, qty, q.AtMS, q.Price)
		b.quantities[sid] = qty
		b.marks[sid] = q
	}
	b.previous = next
	b.ledgerCursor++
	return nil
}

// Funding is an explicit realized settlement, never an inferred venue schedule.
// Entries must be delivered at their settlement event with prior availability.
func (b *Book) ApplyFunding(f Funding, now int64) error {
	b.settleFunding()
	if f.ID == "" || f.SID <= 0 || f.AtMS != now || f.AvailableAt > now || f.AvailableAt < 0 || !utils.IsFinite(f.Rate) {
		return errors.New("backtest: funding settlement unavailable or delivered late")
	}
	if b.fundingIDs[f.ID] {
		return errors.New("backtest: duplicate funding settlement")
	}
	if b.IsSpot(f.SID) {
		b.fundingIDs[f.ID] = true
		return nil
	}
	q, ok := b.marks[f.SID]
	if !ok {
		return errors.New("backtest: funding requires valuation mark")
	}
	cost := b.quantities[f.SID] * q.Price * f.Rate
	b.cash -= cost
	b.funding += cost
	b.fundingIDs[f.ID] = true
	b.ledgerCursor++
	return nil
}

// EndChunk drops deduplication IDs only after the caller advances past all
// settlements in an immutable, non-overlapping chunk.
func (b *Book) EndChunk() { clear(b.fundingIDs) }

// HasMark reports whether a valuation quote has been recorded for sid.
func (b *Book) HasMark(sid int32) bool {
	if b == nil {
		return false
	}
	_, ok := b.marks[sid]
	return ok
}

// Liquidate closes every position at its last mark and writes the account off: NAV is 0 from here on (the part of a
// negative NAV below zero is not carried: limited liability, same as the single-account liquidation). It returns the
// NAV before the write-off. Nothing is traded afterwards; the runner stops deciding. Fees and slippage of the forced
// close are not charged (the NAV is already <= 0).
func (b *Book) Liquidate() float64 {
	before := b.State().NAV
	for _, sid := range sortedKeys(b.quantities) {
		b.attrRevalue(sid, b.marks[sid].Price)
	}
	b.quantities = map[int32]float64{}
	b.entryPrices = map[int32]float64{}
	b.cash = 0
	b.liquidated = true
	return before
}

// Liquidated reports whether Liquidate was called.
func (b *Book) Liquidated() bool { return b.liquidated }
func sortedKeys(values map[int32]float64) []int32 {
	keys := make([]int32, 0, len(values))
	for sid := range values {
		keys = append(keys, sid)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	return keys
}
