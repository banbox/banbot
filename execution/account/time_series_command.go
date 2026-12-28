package account

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg/utils"
)

func TimeSeriesMetadataName(lot ledger.VirtualLotID) string {
	hash := sha256.Sum256([]byte(lot))
	return "time-series/lot:" + hex.EncodeToString(hash[:])
}

func TimeSeriesMetadataCheckpoint(strategy ledger.StrategyID, lot ledger.VirtualLotID, m store.TimeSeriesMetadata) (store.StrategyCheckpoint, error) {
	if err := m.Validate(); err != nil {
		return store.StrategyCheckpoint{}, err
	}
	body, err := json.Marshal(m)
	return store.StrategyCheckpoint{Strategy: strategy, Name: TimeSeriesMetadataName(lot), Payload: body}, err
}

// TimeSeriesExitCommand selects lots inside the account owner. Amount is in
// instrument quantity units (not steps) and is consumed once across all lots.
// Rate takes precedence over Amount when strictly between zero and one.
type TimeSeriesExitCommand struct {
	ID               string
	Strategy         ledger.StrategyID
	StrategyEpoch    uint64 `json:",omitempty"`
	StrategySequence uint64 `json:",omitempty"`
	Symbols          []string
	TimeFrame        string
	OrderID          int64
	EnterTag         string
	Side             ledger.OrderSide // empty selects both entry directions
	FilledOnly       bool
	UnFillOnly       bool
	Force            bool
	Amount           dnum.Dec
	Rate             dnum.Dec
	Conditions       ledger.IntentConditions
	ExitTag          string
	// SignalSID restricts the exit to the lots a continuous instrument's job opened (0 = any): two jobs on the
	// same contract never close each other's lots.
	SignalSID int32 `json:",omitempty"`
}

// timeSeriesSignalSID is the continuous instrument whose signal opened a lot (the "SignalSid" key of the entry's
// source info), 0 when the lot was opened by a job of its own contract.
func timeSeriesSignalSID(m store.TimeSeriesMetadata) int32 {
	var payload struct{ SourceInfo map[string]any }
	if len(m.Payload) == 0 || json.Unmarshal(m.Payload, &payload) != nil {
		return 0
	}
	if v, ok := payload.SourceInfo["SignalSid"].(float64); ok {
		return int32(v)
	}
	return 0
}

type TimeSeriesExitResult struct {
	Strategy           ledger.StrategyID
	Lot                ledger.VirtualLotID
	OrderID            int64
	Revision           int64
	ReducedSteps       int64
	CanceledEntrySteps int64
}

type timeSeriesExitReceipt struct {
	Hash    [32]byte
	PlanID  string
	Results []TimeSeriesExitResult
}

func (b *SharedAccountBorrow) ApplyTimeSeriesExit(caller context.Context, command TimeSeriesExitCommand, now int64) ([]TimeSeriesExitResult, error) {
	body, err := json.Marshal(command)
	if err != nil {
		return nil, err
	}
	var owned TimeSeriesExitCommand
	if err = json.Unmarshal(body, &owned); err != nil {
		return nil, err
	}
	var results []TimeSeriesExitResult
	if err = b.service.awaitReconcileCycle(b.Ctx, caller); err != nil {
		return nil, err
	}
	err = b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, caller)
		defer done()
		var err error
		results, err = s.applyTimeSeriesExit(ctx, owned, sha256.Sum256(body), now)
		return err
	})
	b.service.NotifyCommitted()
	return results, err
}

func (c TimeSeriesExitCommand) Validate() error {
	if !ledger.CanonicalID(c.ID) || len(c.ID) > 512 || !ledger.CanonicalID(string(c.Strategy)) || c.OrderID < 0 || c.FilledOnly && c.UnFillOnly || c.Side != "" && c.Side != ledger.Buy && c.Side != ledger.Sell || c.Amount.IsNegative() || c.Rate.IsNegative() || c.Rate.GreaterThan(dnum.NewFromInt(1)) || c.Conditions.StopBars != 0 {
		return errors.New("execution: invalid time-series exit command")
	}
	if c.TimeFrame != "" && c.TimeFrame != "ws" {
		if seconds, err := utils.TFToSecSafe(c.TimeFrame); err != nil || seconds <= 0 {
			return errors.New("execution: invalid time-series exit timeframe")
		}
	}
	for _, symbol := range c.Symbols {
		if !ledger.CanonicalID(symbol) {
			return errors.New("execution: invalid time-series exit symbol")
		}
	}
	return (&ledger.EligibleIntent{ID: "validate-ts-exit", Account: ledger.AccountKey{VenueSessionIdentity: "validate", Account: "validate", SettlementDomain: "validate"}, Strategy: c.Strategy, Lot: "validate", Instrument: "validate", Kind: ledger.ExitIntent, Side: ledger.Sell, QuantitySteps: 1, Conditions: c.Conditions}).Validate()
}

type TimeSeriesExitLot struct {
	Index    int                      `json:"-"`
	Metadata store.TimeSeriesMetadata `json:"-"`
	Filled   int64                    `json:"-"`
	Pending  int64                    `json:"-"`
	EntryAt  int64                    `json:"-"`
}

// applyTimeSeriesExit is validate -> select -> plan -> commit. Selection reads the book and the stored
// metadata and picks the lots a command addresses (matchTimeSeriesExit, pure); the pure functions of this file
// order the lots (sortTimeSeriesExitLots), size each (splitTimeSeriesExit) and revise it (reviseTimeSeriesExit);
// the commit is the one advancePendingDefinitions transaction (or a bare receipt for an empty book). The exchange
// cancellations of a lot are effects that must precede its sizing, so they sit between the pure steps.
func (s *SharedAccount) applyTimeSeriesExit(ctx context.Context, c TimeSeriesExitCommand, hash [32]byte, now int64) ([]TimeSeriesExitResult, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if err := s.RequireSending(true); err != nil {
		return nil, err
	}
	receiptName := "time-series/exit:" + c.ID
	if results, replayed, err := s.replayTimeSeriesExit(ctx, c, receiptName, hash, now); replayed || err != nil {
		return results, err
	}
	ordering, err := s.StrategyOrderingCheckpoints(ctx, []StrategyRebalance{{Strategy: c.Strategy, StrategyEpoch: c.StrategyEpoch, StrategySequence: c.StrategySequence}})
	if err != nil {
		return nil, err
	}
	policy, err := s.AccountStore.AccountPolicy(ctx)
	if err != nil {
		return nil, err
	}
	if !s.Ready || !policy.StrategyGrossLimits[c.Strategy].IsPositive() {
		return nil, errors.New("execution: time-series exit requires a reconciled declared strategy")
	}
	definitions, err := s.AccountStore.LoadPendingBook(ctx)
	if err != nil {
		return nil, err
	}
	now = s.SendTime(now)
	matches, remaining, err := s.selectTimeSeriesExitLots(ctx, c, definitions)
	if err != nil {
		return nil, err
	}
	// Reject unrepresentable budgets and off-tick limits before any exchange cancellation.
	if err := checkTimeSeriesExitBudget(c, definitions, matches, remaining); err != nil {
		return nil, err
	}
	preferFilled := c.FilledOnly
	if c.Conditions.Limit.IsPositive() && len(matches) > 0 {
		first := definitions[matches[0].Index]
		for _, m := range matches[1:] {
			if definitions[m.Index].Instrument.ID != first.Instrument.ID {
				return nil, errors.New("execution: time-series limit exit spans instruments")
			}
		}
		q, err := s.ReadQuote(ctx, first.Instrument.ID, now)
		if err != nil {
			return nil, err
		}
		preferFilled = preferFilled || limitCrossesQuote(c, q)
	}
	SortTimeSeriesExitLots(matches, definitions, preferFilled)
	results, checkpoints, err := s.reviseTimeSeriesExitLots(ctx, c, hash, now, definitions, matches, remaining, ordering)
	if err != nil {
		return nil, err
	}
	planID := fmt.Sprintf("time-series-exit-%x", hash)
	if len(definitions) == 0 {
		body, err := json.Marshal(timeSeriesExitReceipt{Hash: hash, Results: results})
		if err != nil {
			return nil, err
		}
		return results, s.AccountStore.Atomically(ctx, func(ctx context.Context) error {
			for _, checkpoint := range append(checkpoints, store.StrategyCheckpoint{Strategy: c.Strategy, Name: receiptName, Payload: body}) {
				if err := s.AccountStore.SaveProjectionMetadata(ctx, checkpoint); err != nil {
					return err
				}
			}
			return nil
		})
	}
	body, err := json.Marshal(timeSeriesExitReceipt{hash, planID, results})
	if err != nil {
		return nil, err
	}
	checkpoints = append(checkpoints, store.StrategyCheckpoint{Strategy: c.Strategy, Name: receiptName, Payload: body})
	if len(results) == 0 {
		// Nothing was revised (a strategy exiting on every bar with nothing to close): the records are written
		// as they are and a plan is stored only if this tick decides something new.
		for i := range checkpoints {
			checkpoints[i].Standalone = true
		}
	}
	if err = s.advancePendingDefinitions(ctx, definitions, now, checkpoints, planID); err != nil {
		return nil, err
	}
	return results, nil
}

// replayTimeSeriesExit answers a retry of an accepted exit; only the latest plan resumes its sends.
func (s *SharedAccount) replayTimeSeriesExit(ctx context.Context, c TimeSeriesExitCommand, receiptName string, hash [32]byte, now int64) ([]TimeSeriesExitResult, bool, error) {
	body, err := s.AccountStore.StrategyCheckpoint(ctx, c.Strategy, receiptName)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, err
	}
	var receipt timeSeriesExitReceipt
	if err = json.Unmarshal(body, &receipt); err != nil {
		return nil, true, err
	}
	if receipt.Hash != hash {
		return nil, true, errors.New("execution: time-series exit identity reused")
	}
	if receipt.PlanID == "" {
		return receipt.Results, true, nil
	}
	latest, err := s.AccountStore.LatestPlan(ctx)
	if err != nil {
		return nil, true, err
	}
	if latest.ID != receipt.PlanID {
		return receipt.Results, true, nil
	}
	if !s.Ready {
		return nil, true, errors.New("execution: time-series replay requires reconciliation")
	}
	prepared, err := s.restorePreparedRebalance(ctx, receipt.PlanID)
	if err != nil {
		return nil, true, err
	}
	return receipt.Results, true, s.SendPrepared(prepared, s.SendTime(now), ctx)
}

// selectTimeSeriesExitLots reads the stored metadata and entry time of the strategy's lots and returns those the
// command addresses, with the command's initial budget in quantity units.
func (s *SharedAccount) selectTimeSeriesExitLots(ctx context.Context, c TimeSeriesExitCommand, definitions []ledger.PendingDefinition) ([]TimeSeriesExitLot, dnum.Dec, error) {
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return nil, dnum.Zero, err
	}
	symbols := map[string]bool{}
	for _, symbol := range c.Symbols {
		symbols[symbol] = true
	}
	matches := []TimeSeriesExitLot{}
	remaining := dnum.Zero
	for i, d := range definitions {
		if d.Order.Strategy != c.Strategy {
			continue
		}
		body, err := s.AccountStore.StrategyCheckpoint(ctx, c.Strategy, TimeSeriesMetadataName(d.Order.Lot))
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, dnum.Zero, err
		}
		var m store.TimeSeriesMetadata
		if err = json.Unmarshal(body, &m); err != nil {
			return nil, dnum.Zero, err
		}
		if err = m.Validate(); err != nil {
			return nil, dnum.Zero, err
		}
		held := pendingLot(snapshot, &d.Order, d.Instrument.ID).SignedSteps
		match, ok := MatchTimeSeriesExit(c, symbols, d, m, held)
		if !ok {
			continue
		}
		entryAt, err := s.AccountStore.LotEntryTime(ctx, c.Strategy, d.Order.Lot, d.Order.Entry.Side)
		if err != nil {
			return nil, dnum.Zero, err
		}
		if entryAt == 0 {
			entryAt = m.CreatedMS
		}
		match.Index, match.EntryAt = i, entryAt
		matches = append(matches, match)
		remaining = remaining.Add(dnum.NewFromInt(match.Filled).Add(dnum.NewFromInt(match.Pending)).Mul(d.Instrument.QuantityStep))
	}
	if c.Rate.IsPositive() && c.Rate.LessThan(dnum.NewFromInt(1)) {
		remaining = remaining.Mul(c.Rate)
	} else if c.Amount.IsPositive() {
		remaining = c.Amount
	}
	return matches, remaining, nil
}

// matchTimeSeriesExit decides whether a command addresses a lot (its stored metadata m and holding held) and
// splits the lot into filled and pending steps.
func MatchTimeSeriesExit(c TimeSeriesExitCommand, symbols map[string]bool, d ledger.PendingDefinition, m store.TimeSeriesMetadata, held int64) (TimeSeriesExitLot, bool) {
	if len(symbols) > 0 && !symbols[m.Symbol] || c.TimeFrame != "" && c.TimeFrame != m.TimeFrame || c.OrderID != 0 && c.OrderID != m.OrderID || c.EnterTag != "" && c.EnterTag != m.EnterTag || c.Side != "" && c.Side != d.Order.Entry.Side || c.SignalSID != 0 && c.SignalSID != timeSeriesSignalSID(m) {
		return TimeSeriesExitLot{}, false
	}
	filled := ledger.AbsSteps(held)
	pending := max(int64(0), d.Order.Entry.QuantitySteps-filled)
	if d.Order.Canceled {
		pending = 0
	}
	if filled == 0 && pending == 0 || c.FilledOnly && filled == 0 || c.UnFillOnly && pending == 0 || d.Order.Exit != nil && held != d.Order.Desired {
		return TimeSeriesExitLot{}, false
	}
	return TimeSeriesExitLot{Metadata: m, Filled: filled, Pending: pending}, true
}

// checkTimeSeriesExitBudget refuses a budget that is not a whole number of steps of a matched lot and a limit
// off the tick of a matched instrument.
func checkTimeSeriesExitBudget(c TimeSeriesExitCommand, definitions []ledger.PendingDefinition, matches []TimeSeriesExitLot, remaining dnum.Dec) error {
	for _, match := range matches {
		if _, err := ledger.QuantitySteps(remaining, definitions[match.Index].Instrument.QuantityStep); err != nil {
			return err
		}
	}
	for _, match := range matches {
		if err := checkOrderPriceTick(definitions[match.Index].Instrument, c.Conditions.Limit); err != nil {
			return err
		}
	}
	return nil
}

// limitCrossesQuote reports whether the command's limit already crosses the visible quote, so the exit would
// execute immediately and prefers the filled lots.
func limitCrossesQuote(c TimeSeriesExitCommand, q ledger.VisibleQuote) bool {
	return c.Side == ledger.Buy && c.Conditions.Limit.GreaterThan(q.Bid) || c.Side == ledger.Sell && c.Conditions.Limit.LessThan(q.Ask)
}

// sortTimeSeriesExitLots orders the matched lots by the cost the exit frees first: filled cost first when
// preferFilled, then pending cost, then the older lots.
func SortTimeSeriesExitLots(matches []TimeSeriesExitLot, definitions []ledger.PendingDefinition, preferFilled bool) {
	cost := func(m TimeSeriesExitLot, steps int64) float64 {
		return math.Round(dnum.NewFromInt(steps).Mul(definitions[m.Index].Instrument.QuantityStep).Mul(m.Metadata.InitPrice).Mul(dnum.NewFromInt(100)).InexactFloat64())
	}
	sort.Slice(matches, func(i, j int) bool {
		a, b := matches[i], matches[j]
		af, bf := cost(a, a.Filled), cost(b, b.Filled)
		if preferFilled && af != bf {
			return af > bf
		}
		ap, bp := cost(a, a.Pending), cost(b, b.Pending)
		if ap != bp {
			return ap > bp
		}
		if af != bf {
			return af < bf
		}
		// Legacy pre-projection views use CreatedMS as their real entry time.
		if a.Metadata.CreatedMS != b.Metadata.CreatedMS {
			return a.Metadata.CreatedMS < b.Metadata.CreatedMS
		}
		if a.Metadata.OrderID != b.Metadata.OrderID {
			return a.Metadata.OrderID < b.Metadata.OrderID
		}
		return definitions[a.Index].Order.Lot < definitions[b.Index].Order.Lot
	})
}

// recentlyEntered reports a filled lot younger than 0.9 timeframe (the entry bar has not closed): an exit without Force or an order ID leaves it.
func RecentlyEntered(c TimeSeriesExitCommand, match TimeSeriesExitLot, now int64) bool {
	return !c.Force && c.OrderID == 0 && match.Filled > 0 && match.Metadata.TimeFrame != "ws" && float64(now-match.EntryAt) <= float64(utils.TFToSecs(match.Metadata.TimeFrame))*900
}

// splitTimeSeriesExit sizes a lot's share of the budget: reduce steps are sold from the holding, cancel steps
// are removed from the pending entry; filled / pending are the lot's state after the cancellations.
func SplitTimeSeriesExit(c TimeSeriesExitCommand, o *ledger.PendingOrder, held, units int64) (reduce, cancel, filled, pending int64) {
	filled = ledger.AbsSteps(held)
	pending = max(int64(0), o.Entry.QuantitySteps-filled)
	if o.Canceled {
		pending = 0
	}
	reduce, cancel = filled, pending
	if c.FilledOnly {
		cancel = 0
	}
	if c.UnFillOnly {
		reduce = 0
	}
	reduce = min(reduce, units)
	cancel = min(cancel, units-reduce)
	return reduce, cancel, filled, pending
}

// shrinkTimeSeriesEntry removes cancel steps from a lot's pending entry without reducing the holding.
func ShrinkTimeSeriesEntry(o *ledger.PendingOrder, held, filled, cancel int64) {
	remainingSteps := o.Entry.QuantitySteps - cancel
	if remainingSteps > 0 {
		o.Entry.QuantitySteps = remainingSteps
	}
	o.Desired = held
	o.Entry.ReservedSteps = 0
	o.Entry.VenueLimit = nil
	o.Entry.FilledSteps = max(o.Entry.FilledSteps, filled)
	if remainingSteps <= filled {
		o.Canceled = true
		o.Entry.State = ledger.Canceled
	} else {
		o.Entry.State = ledger.PendingCondition
	}
}

// timeSeriesExitMetadata is the lot's metadata after the exit: a reduction records its tag, size and conditions.
func timeSeriesExitMetadata(c TimeSeriesExitCommand, m store.TimeSeriesMetadata, reduce int64) store.TimeSeriesMetadata {
	if reduce > 0 {
		m.ExitTag = c.ExitTag
		m.ExitQuantitySteps = reduce
		conditions := c.Conditions
		m.ExitConditions = &conditions
	}
	return m
}

// reviseTimeSeriesExitLots walks the sorted lots while budget remains: cancels the lot's venue orders (effects),
// sizes it, revises its definition and collects the checkpoints and results.
func (s *SharedAccount) reviseTimeSeriesExitLots(ctx context.Context, c TimeSeriesExitCommand, hash [32]byte, now int64, definitions []ledger.PendingDefinition, matches []TimeSeriesExitLot, remaining dnum.Dec, ordering []store.StrategyCheckpoint) ([]TimeSeriesExitResult, []store.StrategyCheckpoint, error) {
	var results []TimeSeriesExitResult
	checkpoints := append([]store.StrategyCheckpoint(nil), ordering...)
	for _, match := range matches {
		if !remaining.IsPositive() {
			break
		}
		d := &definitions[match.Index]
		o := &d.Order
		units, err := ledger.QuantitySteps(remaining, d.Instrument.QuantityStep)
		if err != nil {
			return nil, nil, err
		}
		if units == 0 || RecentlyEntered(c, match, now) {
			continue
		}
		if d.CommandRevision == math.MaxInt64 {
			return nil, nil, errors.New("execution: time-series revision overflow")
		}
		// Cancellation is authoritative before sizing; a final entry fill changes
		// the filled/pending split but never increases the command's global budget.
		if err = s.cancelNativeForLot(ctx, o, now); err != nil {
			return nil, nil, err
		}
		held, err := s.cancelForEntry(ctx, d, now)
		if err != nil {
			return nil, nil, err
		}
		reduce, cancel, filled, pending := SplitTimeSeriesExit(c, o, held, units)
		if reduce == 0 && cancel == 0 {
			continue
		}
		if reduce > 0 {
			perLot := PendingCommand{Strategy: c.Strategy, Lot: o.Lot, Action: PendingSetExit, Exit: &PendingExitSpec{QuantitySteps: reduce, Conditions: c.Conditions}}
			lotHash := sha256.Sum256([]byte(fmt.Sprintf("%x/%s", hash, o.Lot)))
			if err = s.applyPendingExit(ctx, d, perLot, lotHash, now); err != nil {
				return nil, nil, err
			}
			o.ResumeEntrySteps = pending - cancel
		} else {
			ShrinkTimeSeriesEntry(o, held, filled, cancel)
		}
		d.CommandRevision++
		revision, _ := json.Marshal(d.CommandRevision)
		checkpoints = append(checkpoints, store.StrategyCheckpoint{Strategy: c.Strategy, Name: "pending-revision:" + string(o.Lot), Payload: revision})
		m := timeSeriesExitMetadata(c, match.Metadata, reduce)
		metadata, err := TimeSeriesMetadataCheckpoint(c.Strategy, o.Lot, m)
		if err != nil {
			return nil, nil, err
		}
		metadata.Events = []store.StrategyAcceptedEvent{{Strategy: c.Strategy, Lot: o.Lot, Kind: ledger.ExitIntent, CommandID: c.ID, AtMS: now, Metadata: &m}}
		checkpoints = append(checkpoints, metadata)
		results = append(results, TimeSeriesExitResult{c.Strategy, o.Lot, m.OrderID, d.CommandRevision, reduce, cancel})
		remaining = remaining.Sub(dnum.NewFromInt(reduce + cancel).Mul(d.Instrument.QuantityStep))
	}
	return results, checkpoints, nil
}
