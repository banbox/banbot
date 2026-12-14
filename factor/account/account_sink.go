package faccount

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/factor/backtest"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/pkg/stats"
)

// Spec is the part of a run's configuration an account sink needs: execution units and limits, identities, the
// strategy and account capital, costs and the quote validity window.
type Spec struct {
	Execution                       ExecutionConfig
	AccountID, StrategyID, Currency string
	InitialNAV, AccountInitialNAV   float64
	Costs                           research.CostSpec
	DecisionInterval, ExpiryMS      int64
	SIDMap                          map[int32]string
}

type ExecutionConfig struct {
	OrderMode                                                         ledger.OrderMode
	ProtectionMode                                                    ledger.ProtectionMode
	NearLimitBPS                                                      dnum.Dec
	PaperFillModel                                                    account.PaperFillModel
	StorePath, SenderLeaseDir, HistoryPath                            string
	Instruments                                                       map[int32]ledger.Instrument
	MarginRate, MaxAccountMargin, MaxVirtualGross, StrategyGrossLimit dnum.Dec
}

// AccountSink routes through the same process-owned ledger/coordinator as P4.
// It retains every other strategy's absolute positions, including zero targets
// needed to close this strategy's prior Full scope.
type AccountSink struct {
	// Account is used only by in-process paper/lifecycle integration. Strategy
	// queries and commands use Application when executing through the hub.
	Account                         *account.SharedAccountBorrow
	Application                     AccountApplication
	AccountID, StrategyID, Currency string
	Instruments                     map[int32]ledger.Instrument
	FundingInstruments              map[int32]ledger.Instrument
	PolicySIDMap                    map[int32]string
	Risk                            ledger.PortfolioRisk
	Paper                           *PaperAdapter
	VisibleQuote                    func(context.Context, string, int64) (ledger.VisibleQuote, error)
	Clock                           func() int64
	AuthoritativeFunding            bool
	QuoteTTLMS                      int64
	DriftThreshold                  float64
	Observed                        map[string]ledger.VisibleQuote
	Marks                           map[string]dnum.Dec
	Previous                        *fportfolio.TargetPortfolio
	PreviousAllocation              *fportfolio.PortfolioTarget
	AcceptedPolicy                  map[string]accountAcceptedProposal
	AcceptedPolicyOrder             []string
	paperMarket                     *paperMarket
}

func (s *AccountSink) RegisterExecution(ctx context.Context) error {
	if err := s.validateApplication(ctx); err != nil {
		return err
	}
	if s.Application != nil {
		return nil // Account policies and public/private streams belong to the hub.
	}
	cap, ok := s.Risk.StrategyGrossLimits[ledger.StrategyID(s.StrategyID)]
	if !ok || !cap.IsPositive() {
		return errors.New("runner: explicit factor strategy policy required")
	}
	risk := s.Risk
	risk.StrategyGrossLimits = map[ledger.StrategyID]dnum.Dec{ledger.StrategyID(s.StrategyID): cap}
	if err := s.Account.RegisterRiskPolicy("shared-risk-v1", risk); err != nil {
		return err
	}
	instruments := make([]ledger.Instrument, 0, len(s.Instruments))
	for _, i := range s.Instruments {
		instruments = append(instruments, i)
	}
	return s.Account.RegisterAccountQuotes(instruments, func(ctx context.Context, id string, now int64) (ledger.VisibleQuote, error) {
		if s.paperMarket != nil {
			return s.paperMarket.quote(ctx, id, now)
		}
		if s.VisibleQuote != nil {
			return s.VisibleQuote(ctx, id, now)
		}
		q, ok := s.Observed[id]
		if !ok {
			return q, errors.New("runner: account observed quote missing")
		}
		return q, nil
	}, s.Clock)
}

func (s *AccountSink) ObserveQuote(ctx context.Context, sid int32, q backtest.Quote, now int64) error {
	if q.Price <= 0 || !stats.IsFinite(q.Price) {
		return errors.New("runner: invalid account valuation price")
	}
	i, ok := s.Instruments[sid]
	if !ok {
		return fmt.Errorf("runner: missing instrument SID %d", sid)
	}
	spreadValid := q.Bid > 0 && q.Ask >= q.Bid && stats.IsFinite(q.Bid) && stats.IsFinite(q.Ask)
	if s.Paper != nil && (s.Paper.FillModel() == account.PaperBidAsk || s.Paper.FillModel() == account.PaperMidEntryMarketExit) && !spreadValid {
		return errors.New("runner: chosen paper fill model requires an explicitly observed finite bid/ask")
	}
	if s.Marks == nil {
		s.Marks = map[string]dnum.Dec{}
	}
	s.Marks[i.ID] = dnum.NewFromFloat(q.Price)
	if s.Observed == nil {
		s.Observed = map[string]ledger.VisibleQuote{}
	}
	bid, ask := q.Price, q.Price
	if spreadValid {
		bid, ask = q.Bid, q.Ask
	}
	s.Observed[i.ID] = ledger.VisibleQuote{Bid: dnum.NewFromFloat(bid), Ask: dnum.NewFromFloat(ask), AtMS: q.AtMS, ReceivedMS: q.AvailableAt, ValidUntilMS: q.AtMS + s.QuoteTTLMS, Bar: q.AtMS}
	if s.paperMarket != nil {
		s.paperMarket.observe(i.ID, s.Observed[i.ID])
	}
	if s.Application != nil {
		return nil // Robot observations never drive the hub's execution clock.
	}
	return s.Account.AdvancePaperQuote(ctx, i.ID, s.Observed[i.ID], now)
}
func (s *AccountSink) StrategyNAV(ctx context.Context, now int64) (float64, error) {
	state, err := s.StrategyState(ctx, now)
	return state.NAV, err
}
func (s *AccountSink) StrategyState(ctx context.Context, now int64) (backtest.State, error) {
	snap, err := s.application().Snapshot(ctx)
	if err != nil {
		return backtest.State{}, err
	}
	risk, err := s.application().AccountRisk(ctx, now)
	if err != nil {
		return backtest.State{}, err
	}
	id := ledger.StrategyID(s.StrategyID)
	cash := snap.SyntheticStrategyCash[id]
	nav := cash
	state := backtest.State{Cash: cash.InexactFloat64(), Quantities: map[int32]float64{}}
	byID := map[string]int32{}
	for sid, i := range s.Instruments {
		byID[i.ID] = sid
	}
	for _, lot := range snap.Lots {
		if lot.Strategy != id {
			continue
		}
		sid, known := byID[lot.Instrument.ID]
		if !known {
			return state, errors.New("runner: strategy lot instrument has no declared SID")
		}
		mark, ok := risk.Marks[lot.Instrument.ID]
		if !ok {
			return state, errors.New("runner: strategy NAV mark unavailable")
		}
		nav = nav.Add(lot.EquityValue(mark))
		state.Quantities[sid] += dnum.NewFromInt(lot.SignedSteps).Mul(lot.Instrument.QuantityStep).Mul(lot.Instrument.ContractSize).InexactFloat64()
	}
	state.NAV = nav.InexactFloat64()
	totals, err := s.application().StrategyTotals(ctx, id)
	if err != nil {
		return state, err
	}
	state.Fees = totals.Fees.InexactFloat64()
	state.Funding = totals.Funding.Neg().InexactFloat64()
	if s.Paper != nil {
		state.Slippage, state.Turnover = s.Paper.StrategyCosts(id)
	}
	return state, nil
}
func (s *AccountSink) ProcessSnapshot(ctx context.Context, p *fportfolio.TargetPortfolio, quotes map[int32]backtest.Quote, now int64) error {
	if p == nil {
		return errors.New("runner: nil target portfolio")
	}
	sp := p.Spec()
	if sp.AccountID != s.AccountID || sp.StrategyID != s.StrategyID || sp.Budget.Currency != s.Currency {
		return errors.New("runner: portfolio/account budget identity mismatch")
	}
	if recovered, err := s.resumeSnapshotTarget(ctx, p); err != nil || recovered {
		return err
	}
	if now < sp.ExecutableAt || now >= sp.ExpireAt {
		return errors.New("runner: portfolio/account budget identity or execution window mismatch")
	}
	effective, err := p.EffectiveTargets(s.Previous)
	if err != nil {
		return err
	}
	targetsToExecute := effective
	if sp.Mode == fportfolio.Patch {
		// Carry omitted absolute targets below; never resize them using this budget.
		targetsToExecute = p.Targets()
	}
	request := account.StrategyRebalance{Strategy: ledger.StrategyID(s.StrategyID), PlanID: p.ID(), DecisionMS: now, ExpiresMS: sp.ExpireAt, Mode: account.StrategyTargetsFull}
	if sp.Mode == fportfolio.Patch {
		request.Mode = account.StrategyTargetsPatch
	}
	sids := make([]int32, 0, len(targetsToExecute))
	for sid := range targetsToExecute {
		sids = append(sids, sid)
	}
	sort.Slice(sids, func(i, j int) bool { return sids[i] < sids[j] })
	var heldSteps map[int32]int64
	var driftValNAV float64
	if s.DriftThreshold > 0 && sp.Budget.NAV > 0 {
		driftValNAV = sp.Budget.NAV
		heldSteps = s.heldStepsBySID(ctx)
	}
	for _, sid := range sids {
		if now, err = s.snapshotRequest(ctx, sid, targetsToExecute[sid], sp, quotes, now, heldSteps, driftValNAV, &request); err != nil {
			return err
		}
	}
	next, err := fportfolio.NewTargetPortfolio(sp, effective)
	if err != nil {
		return err
	}
	if _, ok := s.application().(TargetRecoveryApplication); ok {
		request.ProposalHash = p.ID()
		request.ProposalState, err = json.Marshal(accountTargetCheckpoint{Version: 1, Spec: sp, Targets: effective})
		if err != nil {
			return err
		}
	}
	if err = s.application().RebalanceStrategyContext(ctx, request, now); err != nil {
		return err
	}
	s.Previous = next
	return nil
}

// resumeSnapshotTarget restores target state from an application that supports recovery and reports
// whether the target was already applied.
func (s *AccountSink) resumeSnapshotTarget(ctx context.Context, p *fportfolio.TargetPortfolio) (bool, error) {
	recovery, ok := s.application().(TargetRecoveryApplication)
	if !ok {
		return false, nil
	}
	recovered, err := recovery.ResumeStrategyTargetContext(ctx, ledger.StrategyID(s.StrategyID), p.ID(), p.ID())
	if err != nil {
		return false, err
	}
	if err := s.restoreTargetState(recovered.State); err != nil {
		return false, err
	}
	return recovered.Found, nil
}

// heldStepsBySID sums this strategy's lot steps per SID; nil when the snapshot is unavailable.
func (s *AccountSink) heldStepsBySID(ctx context.Context) map[int32]int64 {
	snap, snapErr := s.application().Snapshot(ctx)
	if snapErr != nil {
		return nil
	}
	heldSteps := map[int32]int64{}
	byID := map[string]int32{}
	for sid, inst := range s.Instruments {
		byID[inst.ID] = sid
	}
	for _, lot := range snap.Lots {
		if lot.Strategy == ledger.StrategyID(s.StrategyID) {
			if sid, ok := byID[lot.Instrument.ID]; ok {
				heldSteps[sid] += lot.SignedSteps
			}
		}
	}
	return heldSteps
}

// snapshotRequest appends the executable target of one SID to request (settled options at zero are
// skipped) and returns the possibly advanced clock.
func (s *AccountSink) snapshotRequest(ctx context.Context, sid int32, wTarget float64, sp fportfolio.PortfolioSpec, quotes map[int32]backtest.Quote, now int64, heldSteps map[int32]int64, driftValNAV float64, request *account.StrategyRebalance) (int64, error) {
	i, ok := s.Instruments[sid]
	if !ok || i.SettlementCurrency != s.Currency {
		return now, errors.New("runner: instrument/budget settlement mismatch")
	}
	if done, err := s.settledOption(ctx, i, now); err != nil {
		return now, err
	} else if done {
		if wTarget != 0 {
			return now, errors.New("runner: target attempts to resurrect settled option")
		}
		return now, nil
	}
	q, ok := quotes[sid]
	visible, price, now, err := s.snapshotQuote(ctx, i, q, ok, sp, now, request)
	if err != nil {
		return now, err
	}
	qty := dnum.NewFromFloat(wTarget).Mul(dnum.NewFromFloat(sp.Budget.NAV)).Div(price).Div(i.ContractSize)
	steps, err := ledger.QuantitySteps(qty, i.QuantityStep)
	if err != nil {
		return now, err
	}
	if heldSteps != nil && wTarget != 0 {
		if curSteps := heldSteps[sid]; curSteps != 0 {
			curQty := dnum.NewFromInt(curSteps).Mul(i.QuantityStep).Mul(i.ContractSize).InexactFloat64()
			wCur := curQty * price.InexactFloat64() / driftValNAV
			if wCur*wTarget > 0 && math.Abs(wTarget-wCur) < s.DriftThreshold {
				steps = curSteps
			}
		}
	}
	request.Requests = append(request.Requests, ledger.InstrumentRebalance{Instrument: i, Targets: []ledger.ExecutableTarget{{Strategy: ledger.StrategyID(s.StrategyID), Lot: ledger.VirtualLotID(fmt.Sprintf("factor:%d", sid)), SignedSteps: steps}}, Quote: visible})
	return now, nil
}

// snapshotQuote validates the executable quote of a target and, when a live VisibleQuote source is
// configured, replaces it with the fetched bid/ask (advancing now and request.DecisionMS). price is the
// sizing price.
func (s *AccountSink) snapshotQuote(ctx context.Context, i ledger.Instrument, q backtest.Quote, ok bool, sp fportfolio.PortfolioSpec, now int64, request *account.StrategyRebalance) (ledger.VisibleQuote, dnum.Dec, int64, error) {
	if !ok || q.AtMS < sp.ExecutableAt || q.AtMS <= sp.DecisionTime || q.AvailableAt > now || q.AvailableAt < q.AtMS || q.AtMS > now || q.Price <= 0 || !stats.IsFinite(q.Price) {
		return ledger.VisibleQuote{}, dnum.Dec{}, now, errors.New("runner: unavailable executable quote")
	}
	price := dnum.NewFromFloat(q.Price)
	bid, ask := price, price
	if q.Bid > 0 && q.Ask >= q.Bid && !math.IsInf(q.Bid, 0) && !math.IsInf(q.Ask, 0) {
		bid, ask = dnum.NewFromFloat(q.Bid), dnum.NewFromFloat(q.Ask)
	} else if s.Paper == nil && s.VisibleQuote == nil {
		return ledger.VisibleQuote{}, dnum.Dec{}, now, errors.New("runner: live execution requires a visible bid/ask spread")
	}
	visible := ledger.VisibleQuote{Bid: bid, Ask: ask, AtMS: q.AtMS, ReceivedMS: q.AvailableAt, ValidUntilMS: sp.ExpireAt, Bar: q.AtMS}
	if s.VisibleQuote == nil {
		return visible, price, now, nil
	}
	if s.Clock == nil {
		return visible, price, now, errors.New("runner: live quote fetch requires a real completion clock")
	}
	// A reused account quote is refetched unless observed at or after
	// the target's executable time (account.ReuseRecentQuotes).
	visible, err := s.VisibleQuote(account.WithQuoteNotBefore(ctx, sp.ExecutableAt), i.ID, now)
	if err != nil {
		return visible, price, now, err
	}
	now = max(now, s.Clock())
	visible.ValidUntilMS = min(visible.ValidUntilMS, sp.ExpireAt)
	if !visible.Bid.IsPositive() || visible.Ask.LessThan(visible.Bid) || visible.AtMS < sp.ExecutableAt || visible.AtMS > visible.ReceivedMS || visible.ReceivedMS > now || visible.ValidUntilMS <= now || now >= sp.ExpireAt {
		return visible, price, now, errors.New("runner: fetched bid/ask is stale, unavailable or outside target window")
	}
	ticks := visible.Bid.Add(visible.Ask).Mul(dnum.RequireFromString("0.5")).Div(i.PriceTick).Floor()
	price = ticks.Mul(i.PriceTick)
	if price.LessThan(visible.Bid) || price.GreaterThan(visible.Ask) {
		return visible, price, now, errors.New("runner: bid/ask has no compatible execution tick")
	}
	request.DecisionMS = now
	return visible, price, now, nil
}

// HasMarkOrActiveExposure reports whether sid already has an observed valuation
// mark or any non-zero account/lot/external position, allowing historical
// storage replays to skip zero-exposure chunk-boundary funding settlements that
// precede the first price bar in the chunk.
func (s *AccountSink) HasMarkOrActiveExposure(ctx context.Context, sid int32) (bool, error) {
	if s == nil {
		return false, nil
	}
	i, ok := s.Instruments[sid]
	if !ok {
		return true, nil
	}
	if _, hasMark := s.Marks[i.ID]; hasMark {
		return true, nil
	}
	snap, err := s.application().Snapshot(ctx)
	if err != nil {
		return true, err
	}
	for _, p := range snap.ActualPositions {
		if p.Instrument.ID == i.ID && p.SignedSteps != 0 {
			return true, nil
		}
	}
	for _, l := range snap.Lots {
		if l.Instrument.ID == i.ID && l.SignedSteps != 0 {
			return true, nil
		}
	}
	for _, ex := range snap.ExternalPositions {
		if ex.Instrument.ID == i.ID && ex.SignedSteps != 0 {
			return true, nil
		}
	}
	return false, nil
}

func (s *AccountSink) ObserveFunding(ctx context.Context, f backtest.Funding, now int64) error {
	if s.Application != nil {
		return errors.New("runner: funding observations are owned by the execution hub")
	}
	if s.AuthoritativeFunding {
		return errors.New("runner: live funding requires authoritative cash metadata")
	}
	if f.AtMS != now || f.AvailableAt > now {
		return errors.New("runner: late/unavailable funding needs explicit historical reconciliation")
	}
	i, ok := s.Instruments[f.SID]
	if !ok {
		return errors.New("runner: funding instrument absent")
	}
	if i.IsOption() {
		return errors.New("runner: cash-settled options do not accrue perpetual funding")
	}
	if !i.HasPerpetualFunding() {
		return errors.New("runner: spot instruments do not accrue perpetual funding")
	}
	mark, ok := s.Marks[i.ID]
	if !ok {
		return errors.New("runner: funding mark unavailable")
	}
	quote, visible := s.Observed[i.ID]
	if !visible || quote.AtMS < 0 || quote.AtMS > f.AtMS || quote.ReceivedMS < quote.AtMS || quote.ReceivedMS > now || f.AvailableAt < f.AtMS || !stats.IsFinite(f.Rate) {
		return errors.New("runner: invalid funding chronology or rate")
	}
	_, err := s.Account.ApplyPaperFunding(ctx, account.PaperFundingObservation{ID: f.ID, Instrument: i, Mark: mark, Rate: dnum.NewFromFloat(f.Rate), AtMS: f.AtMS, AvailableAt: f.AvailableAt}, now)
	return err
}

// ObserveFundingRecord retains the venue's actual cash delta and settlement
// identity. Decimal strings cross the source boundary without float rounding.
func (s *AccountSink) ObserveFundingRecord(ctx context.Context, r fstore.VersionRecord, now int64) error {
	if s.Application != nil {
		return errors.New("runner: authoritative funding is owned by the execution hub")
	}
	if !s.AuthoritativeFunding {
		return errors.New("runner: authoritative funding is not enabled")
	}
	i, ok := s.Instruments[r.Series.Sid]
	if funding, found := s.FundingInstruments[r.Series.Sid]; found {
		i, ok = funding, true
	}
	if !ok {
		return errors.New("runner: funding instrument absent")
	}
	if i.IsOption() {
		return errors.New("runner: cash-settled options do not accrue perpetual funding")
	}
	if !i.HasPerpetualFunding() {
		return errors.New("runner: spot instruments do not accrue perpetual funding")
	}
	id, ok := r.Series.Values["settlement_id"].(string)
	if !ok || id == "" || r.EventTime < 0 || r.EventTime > now || r.AvailableAt > now || r.IngestedAt > now {
		return errors.New("runner: incomplete/unavailable authoritative funding settlement")
	}
	parse := func(key string) (dnum.Dec, error) {
		raw, ok := r.Series.Values[key].(string)
		if !ok {
			return dnum.Zero, fmt.Errorf("runner: funding %s requires an exact decimal string", key)
		}
		return dnum.NewFromString(raw)
	}
	mark, err := parse("mark")
	if err != nil {
		return err
	}
	rate, err := parse("rate")
	if err != nil {
		return err
	}
	amount, err := parse("account_amount")
	if err != nil {
		return err
	}
	_, err = s.Account.ApplyFunding(account.FundingSettlement{ID: id, Instrument: i, Mark: mark, Rate: rate, AccountAmount: amount, AtMS: r.EventTime})
	return err
}
