// Package backtest provides a quantity-based strategy book. Marks drift between
// decisions; only explicit target execution changes quantities.
package backtest

import (
	"encoding/json"
	"errors"
	"math"
	"sort"

	"github.com/banbox/banbot/execution/ledger"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/pkg/stats"
)

type Quote = ledger.Quote
type Funding = ledger.FundingObservation

// State is the ledger snapshot of a Book.
type State = ledger.LedgerState

// Book is the factor replay account: a quantity-based strategy sleeve (ledger.Sleeve, float64) plus the
// portfolio, policy and attribution state of the replay. Marks drift between decisions; only explicit target
// execution changes quantities.
type Book struct {
	led                        *ledger.Sleeve
	terminals                  map[int32]TerminalSettlement
	previous                   *fportfolio.TargetPortfolio
	previousAllocation         *fportfolio.PortfolioTarget
	firstFill                  map[int32]int64
	entryPrices                map[int32]float64
	driftThreshold             float64
	policyState                json.RawMessage
	stateVersion, ledgerCursor uint64
	policySequence             uint64
	policyLedgerCursor         uint64
	fillFacts                  []bookFillFact
	acceptedProposals          map[string]bookAcceptance
	// attribution observer (nil unless EnableAttribution); never read by the ledger itself
	attr    *attribution
	initNAV float64
}

func NewBook(nav float64) (*Book, error) {
	led, err := ledger.NewSleeve(nav)
	if err != nil {
		return nil, errors.New("backtest: invalid initial strategy NAV")
	}
	return &Book{led: led, initNAV: nav, firstFill: map[int32]int64{}, entryPrices: map[int32]float64{}, acceptedProposals: map[string]bookAcceptance{}}, nil
}

// Ledger is the underlying sleeve ledger.
func (b *Book) Ledger() ledger.Ledger { return b.led }

// SetSpotSIDs marks SIDs whose valuation contract is unleveraged spot: short
// target weights/quantities are rejected and perpetual funding never accrues.
func (b *Book) SetSpotSIDs(sids ...int32) {
	if b == nil || len(sids) == 0 {
		return
	}
	b.led.SetSpotSIDs(sids...)
}

// IsSpot reports whether sid is registered as an unleveraged spot instrument.
func (b *Book) IsSpot(sid int32) bool {
	return b != nil && b.led.IsSpot(sid)
}

// SetDriftThreshold configures the no-trade mark-to-market weight buffer [0, 1).
// When both current weight w_cur and target weight w_target are non-zero with the
// same sign and |w_target - w_cur| < d, held units are preserved without trading.
// Zero (default) disables buffering.
func (b *Book) SetDriftThreshold(d float64) {
	if d > 0 && d < 1 && stats.IsFinite(d) {
		b.driftThreshold = d
	} else {
		b.driftThreshold = 0
	}
}

func (b *Book) DriftThreshold() float64 { return b.driftThreshold }

func (b *Book) withinDriftBand(sid int32, targetWeight, price, nav float64) bool {
	if b.driftThreshold <= 0 || targetWeight == 0 || price <= 0 || nav <= 0 {
		return false
	}
	curQty := b.led.Quantity(sid)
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
	if err := b.led.Mark(sid, q, now); err != nil {
		return err
	}
	b.ledgerCursor++
	return nil
}
func (b *Book) State() State { return b.led.State() }
func (b *Book) Execute(p *fportfolio.TargetPortfolio, quotes map[int32]Quote, now int64, fee, slip float64) error {
	b.led.SettleFunding()
	if p == nil || !ledger.ValidCosts(fee, slip) {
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
	if spec.Mode == fportfolio.Patch {
		// Patch leaves omitted quantities unchanged despite price or NAV drift.
		targets = p.Targets()
	}
	// Build the next previous-portfolio first so a failure leaves no partial state.
	next, err := fportfolio.NewTargetPortfolio(spec, effective)
	if err != nil {
		return err
	}
	// Validate the whole portfolio before changing any cash or quantities.
	for sid := range targets {
		if ledger.ShortForbidden(b.IsSpot(sid), targets[sid]) {
			return errors.New("backtest: shorting is not allowed on spot instrument")
		}
		if done, err := b.TerminalQuoteExempt(sid, targets[sid] == 0); err != nil {
			return err
		} else if done {
			continue
		}
		q, ok := quotes[sid]
		if !ok || q.AtMS <= spec.DecisionTime || q.AtMS < spec.ExecutableAt || q.AtMS > now || q.AvailableAt > now || q.AvailableAt < q.AtMS || q.Price <= 0 || !stats.IsFinite(q.Price) {
			return errors.New("backtest: target requires a strictly later observable price")
		}
		if !stats.IsFinite(targets[sid] * spec.Budget.NAV / q.Price) {
			return errors.New("backtest: unrepresentable executable quantity")
		}
	}
	valNAV := b.led.Valuation(quotes, spec.Budget.NAV)
	for _, sid := range sortedKeys(targets) {
		w := targets[sid]
		if done, err := b.TerminalQuoteExempt(sid, w == 0); err != nil {
			return err
		} else if done {
			continue
		}
		q := quotes[sid]
		qty := w * spec.Budget.NAV / q.Price
		if b.withinDriftBand(sid, w, q.Price, valNAV) {
			qty = b.led.Quantity(sid)
		}
		b.recordFirstFill(sid, b.led.Quantity(sid), qty, q.AtMS, q.Price)
		if err := b.led.Trade(sid, qty, q, fee, slip); err != nil {
			return err
		}
	}
	b.previous = next
	b.ledgerCursor++
	return nil
}

// Funding is an explicit realized settlement, never an inferred venue schedule.
// Entries must be delivered at their settlement event with prior availability.
func (b *Book) ApplyFunding(f Funding, now int64) error {
	moved, err := b.led.ApplyFunding(f, now)
	if moved {
		b.ledgerCursor++
	}
	return err
}

// EndChunk drops deduplication IDs only after the caller advances past all
// settlements in an immutable, non-overlapping chunk.
func (b *Book) EndChunk() { b.led.EndChunk() }

// HasMark reports whether a valuation quote has been recorded for sid.
func (b *Book) HasMark(sid int32) bool {
	if b == nil {
		return false
	}
	return b.led.HasMark(sid)
}

// Liquidate closes every position at its last mark and writes the account off: NAV is 0 from here on (the part of a
// negative NAV below zero is not carried: limited liability, same as the single-account liquidation). It returns the
// NAV before the write-off. Nothing is traded afterwards; the runner stops deciding. Fees and slippage of the forced
// close are not charged (the NAV is already <= 0).
func (b *Book) Liquidate() float64 {
	before := b.led.Liquidate()
	b.entryPrices = map[int32]float64{}
	return before
}

// Liquidated reports whether Liquidate was called.
func (b *Book) Liquidated() bool { return b.led.Liquidated() }
func sortedKeys(values map[int32]float64) []int32 {
	keys := make([]int32, 0, len(values))
	for sid := range values {
		keys = append(keys, sid)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	return keys
}
