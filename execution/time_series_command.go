package execution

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
	"github.com/banbox/banexg/utils"
)

// TimeSeriesMetadata is presentation and selection state, committed with the
// account plan. Payload is opaque to execution; it cannot change lot ownership.
type TimeSeriesMetadata struct {
	OrderID           int64
	StrategyName      string
	Symbol            string
	TimeFrame         string
	EnterTag          string
	Short             bool
	CreatedMS         int64
	InitPrice         dnum.Dec
	ExitTag           string
	ExitQuantitySteps int64             `json:",omitempty"`
	ExitConditions    *IntentConditions `json:",omitempty"`
	Payload           json.RawMessage
	// RoundMS is the label of the bar of TimeFrame the request was created in on
	// the instrument's session calendar: the admission round (max_simul_open).
	// Zero around the clock, where the owner derives it from CreatedMS.
	RoundMS int64 `json:",omitempty"`
}

func (m TimeSeriesMetadata) sameIdentity(other TimeSeriesMetadata) bool {
	return m.OrderID == other.OrderID && m.StrategyName == other.StrategyName && m.Symbol == other.Symbol && m.TimeFrame == other.TimeFrame && m.EnterTag == other.EnterTag && m.Short == other.Short && m.CreatedMS == other.CreatedMS && m.InitPrice.Equal(other.InitPrice)
}

func TimeSeriesMetadataName(lot VirtualLotID) string {
	hash := sha256.Sum256([]byte(lot))
	return "time-series/lot:" + hex.EncodeToString(hash[:])
}

func (m TimeSeriesMetadata) validate() error {
	if m.OrderID <= 0 || !canonicalID(m.StrategyName) || !canonicalID(m.Symbol) || !canonicalID(m.TimeFrame) || m.CreatedMS < 0 || m.InitPrice.IsNegative() || len(m.Payload) > 1<<20 || len(m.Payload) > 0 && !json.Valid(m.Payload) {
		return errors.New("execution: invalid time-series metadata")
	}
	if m.TimeFrame != "ws" {
		if seconds, err := utils.TFToSecSafe(m.TimeFrame); err != nil || seconds <= 0 {
			return errors.New("execution: invalid time-series timeframe")
		}
	}
	return nil
}

func timeSeriesMetadataCheckpoint(strategy StrategyID, lot VirtualLotID, m TimeSeriesMetadata) (StrategyCheckpoint, error) {
	if err := m.validate(); err != nil {
		return StrategyCheckpoint{}, err
	}
	body, err := json.Marshal(m)
	return StrategyCheckpoint{Strategy: strategy, Name: TimeSeriesMetadataName(lot), Payload: body}, err
}

// TimeSeriesExitCommand selects lots inside the account owner. Amount is in
// instrument quantity units (not steps) and is consumed once across all lots.
// Rate takes precedence over Amount when strictly between zero and one.
type TimeSeriesExitCommand struct {
	ID               string
	Strategy         StrategyID
	StrategyEpoch    uint64 `json:",omitempty"`
	StrategySequence uint64 `json:",omitempty"`
	Symbols          []string
	TimeFrame        string
	OrderID          int64
	EnterTag         string
	Side             OrderSide // empty selects both entry directions
	FilledOnly       bool
	UnFillOnly       bool
	Force            bool
	Amount           dnum.Dec
	Rate             dnum.Dec
	Conditions       IntentConditions
	ExitTag          string
	// SignalSID restricts the exit to the lots a continuous instrument's job opened (0 = any): two jobs on the
	// same contract never close each other's lots.
	SignalSID int32 `json:",omitempty"`
}

// timeSeriesSignalSID is the continuous instrument whose signal opened a lot (the "SignalSid" key of the entry's
// source info), 0 when the lot was opened by a job of its own contract.
func timeSeriesSignalSID(m TimeSeriesMetadata) int32 {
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
	Strategy           StrategyID
	Lot                VirtualLotID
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
	err = b.use(func(s *SharedAccount) error {
		ctx, done := joinedOperationContext(b.ctx, caller)
		defer done()
		var err error
		results, err = s.applyTimeSeriesExit(ctx, owned, sha256.Sum256(body), now)
		return err
	})
	b.service.notifyCommitted()
	return results, err
}

func (c TimeSeriesExitCommand) validate() error {
	if !canonicalID(c.ID) || len(c.ID) > 512 || !canonicalID(string(c.Strategy)) || c.OrderID < 0 || c.FilledOnly && c.UnFillOnly || c.Side != "" && c.Side != Buy && c.Side != Sell || c.Amount.IsNegative() || c.Rate.IsNegative() || c.Rate.GreaterThan(dnum.NewFromInt(1)) || c.Conditions.StopBars != 0 {
		return errors.New("execution: invalid time-series exit command")
	}
	if c.TimeFrame != "" && c.TimeFrame != "ws" {
		if seconds, err := utils.TFToSecSafe(c.TimeFrame); err != nil || seconds <= 0 {
			return errors.New("execution: invalid time-series exit timeframe")
		}
	}
	for _, symbol := range c.Symbols {
		if !canonicalID(symbol) {
			return errors.New("execution: invalid time-series exit symbol")
		}
	}
	return (&EligibleIntent{ID: "validate-ts-exit", Account: AccountKey{VenueSessionIdentity: "validate", Account: "validate", SettlementDomain: "validate"}, Strategy: c.Strategy, Lot: "validate", Instrument: "validate", Kind: ExitIntent, Side: Sell, QuantitySteps: 1, Conditions: c.Conditions}).Validate()
}

type timeSeriesExitLot struct {
	index    int
	metadata TimeSeriesMetadata
	filled   int64
	pending  int64
	entryAt  int64
}

// applyTimeSeriesExit is validate -> select -> plan -> commit. Selection reads the book and the stored
// metadata and picks the lots a command addresses (matchTimeSeriesExit, pure); the pure functions of this file
// order the lots (sortTimeSeriesExitLots), size each (splitTimeSeriesExit) and revise it (reviseTimeSeriesExit);
// the commit is the one advancePendingDefinitions transaction (or a bare receipt for an empty book). The exchange
// cancellations of a lot are effects that must precede its sizing, so they sit between the pure steps.
func (s *SharedAccount) applyTimeSeriesExit(ctx context.Context, c TimeSeriesExitCommand, hash [32]byte, now int64) ([]TimeSeriesExitResult, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	if err := s.requireSending(true); err != nil {
		return nil, err
	}
	receiptName := "time-series/exit:" + c.ID
	if results, replayed, err := s.replayTimeSeriesExit(ctx, c, receiptName, hash, now); replayed || err != nil {
		return results, err
	}
	ordering, err := s.strategyOrderingCheckpoints(ctx, []StrategyRebalance{{Strategy: c.Strategy, StrategyEpoch: c.StrategyEpoch, StrategySequence: c.StrategySequence}})
	if err != nil {
		return nil, err
	}
	policy, err := s.store.AccountPolicy(ctx)
	if err != nil {
		return nil, err
	}
	if !s.ready || !policy.StrategyGrossLimits[c.Strategy].IsPositive() {
		return nil, errors.New("execution: time-series exit requires a reconciled declared strategy")
	}
	definitions, err := s.store.LoadPendingBook(ctx)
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
		first := definitions[matches[0].index]
		for _, m := range matches[1:] {
			if definitions[m.index].Instrument.ID != first.Instrument.ID {
				return nil, errors.New("execution: time-series limit exit spans instruments")
			}
		}
		q, err := s.ReadQuote(ctx, first.Instrument.ID, now)
		if err != nil {
			return nil, err
		}
		preferFilled = preferFilled || limitCrossesQuote(c, q)
	}
	sortTimeSeriesExitLots(matches, definitions, preferFilled)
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
		return results, s.store.atomically(ctx, func(ctx context.Context) error {
			for _, checkpoint := range append(checkpoints, StrategyCheckpoint{Strategy: c.Strategy, Name: receiptName, Payload: body}) {
				if err := s.store.SaveProjectionMetadata(ctx, checkpoint); err != nil {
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
	checkpoints = append(checkpoints, StrategyCheckpoint{Strategy: c.Strategy, Name: receiptName, Payload: body})
	if err = s.advancePendingDefinitions(ctx, definitions, now, checkpoints, planID); err != nil {
		return nil, err
	}
	return results, nil
}

// replayTimeSeriesExit answers a retry of an accepted exit; only the latest plan resumes its sends.
func (s *SharedAccount) replayTimeSeriesExit(ctx context.Context, c TimeSeriesExitCommand, receiptName string, hash [32]byte, now int64) ([]TimeSeriesExitResult, bool, error) {
	body, err := s.store.StrategyCheckpoint(ctx, c.Strategy, receiptName)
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
	latest, err := s.store.LatestPlan(ctx)
	if err != nil {
		return nil, true, err
	}
	if latest.ID != receipt.PlanID {
		return receipt.Results, true, nil
	}
	if !s.ready {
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
func (s *SharedAccount) selectTimeSeriesExitLots(ctx context.Context, c TimeSeriesExitCommand, definitions []PendingDefinition) ([]timeSeriesExitLot, dnum.Dec, error) {
	snapshot, err := s.store.Snapshot(ctx)
	if err != nil {
		return nil, dnum.Zero, err
	}
	symbols := map[string]bool{}
	for _, symbol := range c.Symbols {
		symbols[symbol] = true
	}
	matches := []timeSeriesExitLot{}
	remaining := dnum.Zero
	for i, d := range definitions {
		if d.Order.Strategy != c.Strategy {
			continue
		}
		body, err := s.store.StrategyCheckpoint(ctx, c.Strategy, TimeSeriesMetadataName(d.Order.Lot))
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, dnum.Zero, err
		}
		var m TimeSeriesMetadata
		if err = json.Unmarshal(body, &m); err != nil {
			return nil, dnum.Zero, err
		}
		if err = m.validate(); err != nil {
			return nil, dnum.Zero, err
		}
		held := pendingLot(snapshot, &d.Order, d.Instrument.ID).SignedSteps
		match, ok := matchTimeSeriesExit(c, symbols, d, m, held)
		if !ok {
			continue
		}
		entryAt, err := s.store.LotEntryTime(ctx, c.Strategy, d.Order.Lot, d.Order.Entry.Side)
		if err != nil {
			return nil, dnum.Zero, err
		}
		if entryAt == 0 {
			entryAt = m.CreatedMS
		}
		match.index, match.entryAt = i, entryAt
		matches = append(matches, match)
		remaining = remaining.Add(dnum.NewFromInt(match.filled).Add(dnum.NewFromInt(match.pending)).Mul(d.Instrument.QuantityStep))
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
func matchTimeSeriesExit(c TimeSeriesExitCommand, symbols map[string]bool, d PendingDefinition, m TimeSeriesMetadata, held int64) (timeSeriesExitLot, bool) {
	if len(symbols) > 0 && !symbols[m.Symbol] || c.TimeFrame != "" && c.TimeFrame != m.TimeFrame || c.OrderID != 0 && c.OrderID != m.OrderID || c.EnterTag != "" && c.EnterTag != m.EnterTag || c.Side != "" && c.Side != d.Order.Entry.Side || c.SignalSID != 0 && c.SignalSID != timeSeriesSignalSID(m) {
		return timeSeriesExitLot{}, false
	}
	filled := absSteps(held)
	pending := max(int64(0), d.Order.Entry.QuantitySteps-filled)
	if d.Order.Canceled {
		pending = 0
	}
	if filled == 0 && pending == 0 || c.FilledOnly && filled == 0 || c.UnFillOnly && pending == 0 || d.Order.Exit != nil && held != d.Order.Desired {
		return timeSeriesExitLot{}, false
	}
	return timeSeriesExitLot{metadata: m, filled: filled, pending: pending}, true
}

// checkTimeSeriesExitBudget refuses a budget that is not a whole number of steps of a matched lot and a limit
// off the tick of a matched instrument.
func checkTimeSeriesExitBudget(c TimeSeriesExitCommand, definitions []PendingDefinition, matches []timeSeriesExitLot, remaining dnum.Dec) error {
	for _, match := range matches {
		if _, err := QuantitySteps(remaining, definitions[match.index].Instrument.QuantityStep); err != nil {
			return err
		}
	}
	for _, match := range matches {
		if err := checkOrderPriceTick(definitions[match.index].Instrument, c.Conditions.Limit); err != nil {
			return err
		}
	}
	return nil
}

// limitCrossesQuote reports whether the command's limit already crosses the visible quote, so the exit would
// execute immediately and prefers the filled lots.
func limitCrossesQuote(c TimeSeriesExitCommand, q VisibleQuote) bool {
	return c.Side == Buy && c.Conditions.Limit.GreaterThan(q.Bid) || c.Side == Sell && c.Conditions.Limit.LessThan(q.Ask)
}

// sortTimeSeriesExitLots orders the matched lots by the cost the exit frees first: filled cost first when
// preferFilled, then pending cost, then the older lots.
func sortTimeSeriesExitLots(matches []timeSeriesExitLot, definitions []PendingDefinition, preferFilled bool) {
	cost := func(m timeSeriesExitLot, steps int64) float64 {
		return math.Round(dnum.NewFromInt(steps).Mul(definitions[m.index].Instrument.QuantityStep).Mul(m.metadata.InitPrice).Mul(dnum.NewFromInt(100)).InexactFloat64())
	}
	sort.Slice(matches, func(i, j int) bool {
		a, b := matches[i], matches[j]
		af, bf := cost(a, a.filled), cost(b, b.filled)
		if preferFilled && af != bf {
			return af > bf
		}
		ap, bp := cost(a, a.pending), cost(b, b.pending)
		if ap != bp {
			return ap > bp
		}
		if af != bf {
			return af < bf
		}
		// Legacy pre-projection views use CreatedMS as their real entry time.
		if a.metadata.CreatedMS != b.metadata.CreatedMS {
			return a.metadata.CreatedMS < b.metadata.CreatedMS
		}
		if a.metadata.OrderID != b.metadata.OrderID {
			return a.metadata.OrderID < b.metadata.OrderID
		}
		return definitions[a.index].Order.Lot < definitions[b.index].Order.Lot
	})
}

// recentlyEntered reports a filled lot younger than 0.9 timeframe (the entry bar has not closed): an exit without Force or an order ID leaves it.
func recentlyEntered(c TimeSeriesExitCommand, match timeSeriesExitLot, now int64) bool {
	return !c.Force && c.OrderID == 0 && match.filled > 0 && match.metadata.TimeFrame != "ws" && float64(now-match.entryAt) <= float64(utils.TFToSecs(match.metadata.TimeFrame))*900
}

// splitTimeSeriesExit sizes a lot's share of the budget: reduce steps are sold from the holding, cancel steps
// are removed from the pending entry; filled / pending are the lot's state after the cancellations.
func splitTimeSeriesExit(c TimeSeriesExitCommand, o *PendingOrder, held, units int64) (reduce, cancel, filled, pending int64) {
	filled = absSteps(held)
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
func shrinkTimeSeriesEntry(o *PendingOrder, held, filled, cancel int64) {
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
		o.Entry.State = Canceled
	} else {
		o.Entry.State = PendingCondition
	}
}

// timeSeriesExitMetadata is the lot's metadata after the exit: a reduction records its tag, size and conditions.
func timeSeriesExitMetadata(c TimeSeriesExitCommand, m TimeSeriesMetadata, reduce int64) TimeSeriesMetadata {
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
func (s *SharedAccount) reviseTimeSeriesExitLots(ctx context.Context, c TimeSeriesExitCommand, hash [32]byte, now int64, definitions []PendingDefinition, matches []timeSeriesExitLot, remaining dnum.Dec, ordering []StrategyCheckpoint) ([]TimeSeriesExitResult, []StrategyCheckpoint, error) {
	var results []TimeSeriesExitResult
	checkpoints := append([]StrategyCheckpoint(nil), ordering...)
	for _, match := range matches {
		if !remaining.IsPositive() {
			break
		}
		d := &definitions[match.index]
		o := &d.Order
		units, err := QuantitySteps(remaining, d.Instrument.QuantityStep)
		if err != nil {
			return nil, nil, err
		}
		if units == 0 || recentlyEntered(c, match, now) {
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
		reduce, cancel, filled, pending := splitTimeSeriesExit(c, o, held, units)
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
			shrinkTimeSeriesEntry(o, held, filled, cancel)
		}
		d.CommandRevision++
		revision, _ := json.Marshal(d.CommandRevision)
		checkpoints = append(checkpoints, StrategyCheckpoint{Strategy: c.Strategy, Name: "pending-revision:" + string(o.Lot), Payload: revision})
		m := timeSeriesExitMetadata(c, match.metadata, reduce)
		metadata, err := timeSeriesMetadataCheckpoint(c.Strategy, o.Lot, m)
		if err != nil {
			return nil, nil, err
		}
		metadata.Events = []StrategyAcceptedEvent{{Strategy: c.Strategy, Lot: o.Lot, Kind: ExitIntent, CommandID: c.ID, AtMS: now, Metadata: &m}}
		checkpoints = append(checkpoints, metadata)
		results = append(results, TimeSeriesExitResult{c.Strategy, o.Lot, m.OrderID, d.CommandRevision, reduce, cancel})
		remaining = remaining.Sub(dnum.NewFromInt(reduce + cancel).Mul(d.Instrument.QuantityStep))
	}
	return results, checkpoints, nil
}
