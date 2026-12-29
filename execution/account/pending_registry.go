package account

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// AdvancePendingExecution is an account-owned tick. Quotes, risk admission,
// trigger checkpoints, and sends remain available after facade borrowers leave.
func (b *SharedAccountBorrow) AdvancePendingExecution(callerCtx context.Context, now int64) error {
	err := b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, callerCtx)
		defer done()
		return s.AdvancePendingExecution(ctx, now)
	})
	if err == nil {
		b.service.NotifyCommitted()
	}
	return err
}

// AdvancePendingExecution runs inside WithState; it must not reenter a borrow.
func (s *SharedAccount) AdvancePendingExecution(ctx context.Context, now int64) error {
	// A frozen account plans nothing. That is not a failure of the tick: a freeze another goroutine raised, or
	// one a reconciliation keeps, must not end the report worker.
	if !s.Ready {
		if frozen, err := s.AccountStore.RiskFrozen(ctx); err != nil || frozen {
			return err
		}
	}
	definitions, err := s.AccountStore.LoadPendingBook(ctx)
	if err != nil || len(definitions) == 0 {
		if err == nil {
			s.reportHeldExits(nil, nil, nil)
		}
		return err
	}
	return s.advancePendingDefinitions(ctx, definitions, now, nil, "")
}

// Command admission and autonomous ticks share the same account-owned planner.
// Extra checkpoints commit command identity/revision with the book and targets.
//
// A tick is gather -> plan -> commit: gatherTickQuotes reads and validates the quotes (effects), the tick's
// pure steps live in pending_tick_plan.go (active subset, reduction holds, plan identity, per-strategy
// updates), and commitTick prepares the combined plan in one transaction and sends it, retrying the typed
// refusals it can resolve (self-cross sequencing, isolating an excludable entry).
func (s *SharedAccount) advancePendingDefinitions(ctx context.Context, definitions []ledger.PendingDefinition, now int64, checkpoints []store.StrategyCheckpoint, commandPlanID string) error {
	if !s.Ready {
		return errors.New("execution: shared account is not reconciled")
	}
	if err := s.RequireSending(commandPlanID != ""); err != nil {
		if commandPlanID == "" {
			return nil // a halted account plans nothing (the guard already said so, loudly)
		}
		return err
	}
	if s.replayPending && commandPlanID == "" { // autonomous ticks only: a command persists its own revised book
		var err error
		if definitions, err = s.withoutFinishedPending(ctx, definitions); err != nil {
			return err
		}
		if len(definitions) == 0 {
			return nil
		}
		if err = s.expireDueEntries(ctx, definitions, now); err != nil {
			return err
		}
	}
	t := &pendingTick{s: s, ctx: ctx, all: definitions, now: now, commandPlanID: commandPlanID, expires: math.MaxInt64}
	// a command whose records all stand alone decided nothing itself: like an idle tick, it stores no plan that
	// would only restate the latest one
	t.quiet = len(checkpoints) > 0 && !slices.ContainsFunc(checkpoints, func(c store.StrategyCheckpoint) bool { return !c.Standalone })
	quoteFailures, notVisible, err := t.gatherQuotes()
	if err != nil {
		return err
	}
	// Autonomous ticks advance only instruments with a current quote. Keep the
	// full persisted book, and let account risk still fence any unvalued carried
	// exposure; unavailable market data is not ledger uncertainty.
	t.active, t.defs = ActivePendingDefinitions(t.all, t.quotes)
	if len(t.defs) == 0 {
		return errors.Join(quoteFailures...)
	}
	// Account risk values every instrument with carried exposure, including the
	// skipped ones. A skipped instrument whose depth is merely not visible keeps
	// its last valid mark for this tick (see holdStaleMarks), so the healthy
	// instruments' protections are not stalled by it.
	defer s.holdStaleMarks(notVisible, s.PendingQuoteState(), t.now)()
	requests, err := t.coordinate()
	if err != nil {
		return err
	}
	if err := t.freezeBook(checkpoints); err != nil {
		return err
	}
	err = t.Commit(requests)
	if err == nil {
		s.reportHeldExits(t.defs, t.held, t.frozen)
	}
	return err
}

// pendingTick is the state of one advancePendingDefinitions call.
type pendingTick struct {
	s             *SharedAccount
	ctx           context.Context
	now           int64
	expires       int64
	commandPlanID string
	quiet         bool                       // a command that revised nothing
	all           []ledger.PendingDefinition // the full persisted book
	active        []int                      // indices into all of the instruments with a current quote
	defs          []ledger.PendingDefinition // all[active]; revised in place and written back by refreshBook
	quotes        map[string]ledger.VisibleQuote
	ids           []string
	holds         map[LotRef]int
	snapshot      ledger.AccountSnapshot
	book          store.StrategyCheckpoint   // the pending book checkpoint, last of checkpoints
	checkpoints   []store.StrategyCheckpoint // command checkpoints, then the book
	identity      []store.StrategyCheckpoint // command checkpoints plus OCO records: part of an autonomous plan's identity
	held          map[LotRef]heldQty         // exit quantities the placement lease holds back (lease_hold.go)
	frozen        map[LotRef]bool            // held protections the price has left: nothing of them is sent
}

// gatherQuotes reads the quote of every instrument of the book. A command (and a cancelled context) fails on the
// first unreadable quote; an autonomous tick skips it. It then validates the quotes at the send time, records the
// marks and advances the paper venue.
func (t *pendingTick) gatherQuotes() (failures []error, notVisible []string, err error) {
	s := t.s
	cache := s.PendingQuoteState()
	t.quotes = make(map[string]ledger.VisibleQuote)
	t.ids = PendingQuoteIDs(t.all)
	for _, id := range t.ids {
		t.quotes[id] = ledger.VisibleQuote{}
	}
	// Quote validity fences preparation/send, not the lifetime of an accepted
	// resting order. Source intent expiry and feed progress cancel it separately.
	for _, id := range t.ids {
		quote, err := s.ReadQuote(t.ctx, id, t.now)
		if err != nil {
			if t.commandPlanID != "" || t.ctx.Err() != nil {
				return nil, nil, err
			}
			failures = append(failures, err)
			if errors.Is(err, ErrAccountQuoteNotVisible) {
				notVisible = append(notVisible, id)
			}
			delete(t.quotes, id)
			continue
		}
		t.quotes[id] = quote
		t.now = max(t.now, quote.ReceivedMS)
	}
	t.now = s.SendTime(t.now)
	for _, id := range t.ids {
		quote := t.quotes[id]
		if _, _, err := PendingQuote(t.quotes, id, t.now); err != nil {
			if t.commandPlanID != "" {
				return nil, nil, err
			}
			failures = append(failures, err)
			delete(t.quotes, id)
			continue
		}
		cache.RecordMark(id, quote, t.now)
		if err := s.AdvancePaperQuote(t.ctx, id, quote, t.now); err != nil {
			return nil, nil, err
		}
	}
	cache.noteSkipped(t.ids, t.quotes, notVisible)
	return failures, notVisible, nil
}

// coordinate validates the carried marks, advances protections and OCO groups and coordinates the targets.
func (t *pendingTick) coordinate() ([]ledger.InstrumentRebalance, error) {
	s := t.s
	// Validate carried account marks before protection preflight can cancel a
	// native reservation. A missing mark must not remove a venue protection
	// only to discover later that its replacement cannot pass risk admission.
	valuation := ValuationRequest(t.defs, t.quotes, t.now, t.expires)
	if _, _, err := s.accountRisk(t.ctx, &valuation); err != nil {
		return nil, err
	}
	protections := make([]PendingProtectionRequest, 0, len(t.defs))
	for n := range t.defs {
		definition := &t.defs[n]
		protections = append(protections, PendingProtectionRequest{Order: &definition.Order, Instrument: definition.Instrument, Specs: definition.Specs, Policy: definition.Policy})
	}
	if err := t.reviewHeldExits(); err != nil {
		return nil, err
	}
	if _, err := s.AdvancePendingProtections(t.ctx, protections, t.quotes, t.now); err != nil {
		return nil, err
	}
	// OCO siblings executable in the same tick are cancelled before coordination,
	// so they never become targets (no self-cross, no risk refusal). The audit
	// records commit with the plan.
	ocoRecords, err := s.ResolvePendingOCO(t.ctx, t.defs, t.quotes, t.now)
	if err != nil {
		return nil, err
	}
	requests, err := s.CoordinatePending(t.ctx, t.defs, t.quotes, t.now)
	if err != nil {
		return nil, err
	}
	t.identity = ocoRecords
	return requests, nil
}

// freezeBook records the reduction holds, derives the pending-book checkpoint and reads the snapshot the plan
// identity and the retries use.
func (t *pendingTick) freezeBook(commandCheckpoints []store.StrategyCheckpoint) error {
	t.holds = ReductionHolds(t.defs, t.commandPlanID == "")
	WriteBackActive(t.all, t.active, t.defs)
	book, err := store.PendingBookCheckpoint(t.all)
	if err != nil {
		return err
	}
	if t.snapshot, err = t.s.AccountStore.Snapshot(t.ctx); err != nil {
		return err
	}
	t.identity = append(append([]store.StrategyCheckpoint(nil), commandCheckpoints...), t.identity...)
	t.book = book
	t.checkpoints = append(append([]store.StrategyCheckpoint(nil), t.identity...), book)
	return nil
}

// refreshBook re-derives the pending-book checkpoint after a retry changed a definition (a reduction hold mark
// or an excluded entry).
func (t *pendingTick) refreshBook() error {
	WriteBackActive(t.all, t.active, t.defs)
	updated, err := store.PendingBookCheckpoint(t.all)
	if err != nil {
		return err
	}
	t.book = updated
	t.checkpoints[len(t.checkpoints)-1] = updated
	return nil
}

// prepare commits the combined plan of the requests (with extra records of a retry) in one transaction. Exits the
// placement lease holds are planned as unchanged positions; their definitions stay pending.
func (t *pendingTick) prepare(requests []ledger.InstrumentRebalance, records []store.StrategyCheckpoint) (PreparedRebalance, error) {
	t.held = nil
	hold := context.WithValue(t.ctx, holdExitsKey{}, true)
	for {
		applied := requests
		if len(t.held) > 0 || len(t.frozen) > 0 {
			applied = holdRequests(t.snapshot, requests, t.held, t.frozen)
		}
		prepared, err := t.prepareOnce(hold, applied, records)
		var held *heldExitsError
		var small *ledger.VenueMinimumError
		if errors.As(err, &small) {
			if lots := t.belowMinimum(applied, small); len(lots) > 0 && t.hold(lots) {
				t.markHeld()
				if err := t.refreshBook(); err != nil {
					return PreparedRebalance{}, err
				}
				continue
			}
		}
		if !errors.As(err, &held) {
			return prepared, err
		}
		if !t.hold(held.lots) {
			// an exit this tick has no definition for (a carried target): prepare it, the send refuses it
			return t.prepareOnce(t.ctx, applied, records)
		}
		t.markHeld()
		if err := t.refreshBook(); err != nil {
			return PreparedRebalance{}, err
		}
	}
}

func (t *pendingTick) prepareOnce(ctx context.Context, requests []ledger.InstrumentRebalance, records []store.StrategyCheckpoint) (PreparedRebalance, error) {
	if len(records) > 0 {
		if err := t.refreshBook(); err != nil {
			return PreparedRebalance{}, err
		}
	}
	planID, err := PendingTickPlanID(t.commandPlanID, t.now, t.snapshot.Checkpoint, t.book.Payload, requests, t.identity)
	if err != nil {
		return PreparedRebalance{}, err
	}
	updates := StrategyUpdates(t.defs, requests, planID, t.now, t.expires)
	checkpoints := append(append([]store.StrategyCheckpoint(nil), t.checkpoints...), records...)
	if t.commandPlanID == "" || t.quiet {
		return t.s.PrepareTickStrategies(updates, ctx, checkpoints)
	}
	return t.s.PrepareStrategiesWithCheckpoints(updates, ctx, checkpoints)
}

// commit prepares and sends the plan. A self-cross refusal rolled preparation back atomically; the opposite
// deltas of one strategy are sequenced across ticks instead of failing every retry (see sequenceOpposite).
// Only the autonomous tick may also delay one of two opposite reductions: at admission the caller gets the
// rejection. Any other refusal an autonomous tick can attribute to an excludable entry isolates it (see
// isolateRejections); the rest stay errors (fail -> freeze).
func (t *pendingTick) Commit(requests []ledger.InstrumentRebalance) error {
	autonomous := t.commandPlanID == ""
	var prepared PreparedRebalance
	var err error
	if open, ok := t.s.Executor.EntriesOpen(t.now); autonomous && ok && !open {
		// the entry gate is closed: entries still waiting to be sent end with the typed rejection
		prepared, err = IsolateEntries(t.snapshot, t.defs, requests, t.now, RejectEntriesClosed, t.prepare)
	} else {
		prepared, err = t.prepare(requests, nil)
	}
	if code, ok := RejectionCode(err); ok && code == ledger.RejectSelfCross {
		held, outcome := SequenceOpposite(t.snapshot, requests, autonomous, func(ref LotRef) int { return t.holds[ref] })
		if len(outcome.Held) > 0 {
			marked := MarkHeldReductions(t.defs, t.holds, outcome)
			requests = held
			if marked {
				if err := t.refreshBook(); err != nil {
					return err
				}
			}
			prepared, err = t.prepare(requests, nil)
		}
	}
	if err != nil && autonomous {
		prepared, err = IsolateRejections(t.snapshot, t.defs, requests, t.now, err, t.prepare)
	}
	if err != nil {
		return err
	}
	if prepared.Unchanged {
		return nil // nothing was decided: no plan, no order
	}
	return t.s.SendPrepared(prepared, t.now, t.ctx)
}

// maxStaleMarkAgeMS bounds how old the last valid mark of an instrument with
// no visible depth may be when account risk values its carried exposure. Beyond
// it (or with no mark yet, e.g. right after a restart) the valuation fails with
// the instrument's own not-visible error and the tick is refused as before.
const MaxStaleMarkAgeMS = 5 * 60 * 1000

type pendingMark struct {
	price dnum.Dec
	atMS  int64
}

// pendingQuoteState is the in-process, non-durable quote bookkeeping of one
// account's pending execution: last valid marks and the instruments skipped on
// the last tick. Losing it only makes the next tick refuse more, never less.
type pendingQuoteState struct {
	mu      sync.Mutex
	marks   map[string]pendingMark
	skipped []string
}

func (s *SharedAccount) PendingQuoteState() *pendingQuoteState { return &s.quotes }

func (c *pendingQuoteState) RecordMark(id string, quote ledger.VisibleQuote, now int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.marks == nil {
		c.marks = map[string]pendingMark{}
	}
	c.marks[id] = pendingMark{price: quote.Bid.Add(quote.Ask).Div(dnum.NewFromInt(2)), atMS: min(now, quote.ReceivedMS)}
}

func (c *pendingQuoteState) LastMark(id string, now int64) (pendingMark, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	mark, ok := c.marks[id]
	return mark, ok && mark.atMS > 0 && now-mark.atMS <= MaxStaleMarkAgeMS
}

// noteSkipped records which instruments had no usable quote this tick and logs
// only when that set changes, so a long outage is not logged per tick.
func (c *pendingQuoteState) noteSkipped(ids []string, quotes map[string]ledger.VisibleQuote, notVisible []string) {
	var skipped []string
	for _, id := range ids {
		if _, ok := quotes[id]; !ok {
			skipped = append(skipped, id)
		}
	}
	c.mu.Lock()
	changed := strings.Join(skipped, ",") != strings.Join(c.skipped, ",")
	c.skipped = skipped
	c.mu.Unlock()
	if !changed {
		return
	}
	if len(skipped) == 0 {
		log.Info("pending execution: every instrument has a visible quote again")
		return
	}
	log.Warn("pending execution: instruments without a usable quote are skipped; their definitions stay pending",
		zap.Strings("skipped", skipped), zap.Strings("depthNotVisible", notVisible))
}

// PendingQuoteSkipped lists the instruments the last autonomous pending tick
// skipped for lack of a usable quote (transient: they proceed once it returns).
// The tick itself succeeds for the rest, so callers need not treat it as a
// failure; it is advisory.
func (s *SharedAccount) PendingQuoteSkipped() []string {
	c := s.PendingQuoteState()
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.skipped...)
}

// holdStaleMarks lets account risk value instruments whose depth is not
// visible at their last valid mark for the duration of one tick and returns the
// restore function. The substitute feeds margin/gross valuation only: skipped
// instruments carry no targets, so nothing is ever priced or sent from it.
func (s *SharedAccount) holdStaleMarks(ids []string, cache *pendingQuoteState, now int64) func() {
	original := make(map[string]AccountMarket)
	for _, id := range ids {
		market, ok := s.Markets[id]
		mark, fresh := cache.LastMark(id, now)
		if !ok || !fresh {
			continue
		}
		original[id] = market
		market.Quote = func(_ context.Context, _ string, at int64) (ledger.VisibleQuote, error) {
			received := min(mark.atMS, at)
			return ledger.VisibleQuote{Bid: mark.price, Ask: mark.price, AtMS: received, ReceivedMS: received, ValidUntilMS: math.MaxInt64, Bar: received}, nil
		}
		s.Markets[id] = market
	}
	return func() {
		for id, market := range original {
			s.Markets[id] = market
		}
	}
}

// SetReplay marks the account as driven by a simulated clock (a backtest replay). A pending tick then
//
//   - drops the definitions of finished lots (flat, no desired size, no entry that can still fill, no live order)
//     from the persisted book: the live owner keeps them as its recovery record, a replay never recovers and would
//     re-read an ever-growing book on every bar;
//   - expires an entry whose bar deadline has passed, and cancels its venue order, before the tick's quotes advance
//     the simulated venue: a replayed quote stands for the close of the bar that completed the deadline, so a
//     resting order must not fill at it.
func (s *SharedAccount) SetReplay(on bool) { s.replayPending = on }

// expireDueEntries expires the entries whose feed deadline has passed and cancels their venue orders (replay).
func (s *SharedAccount) expireDueEntries(ctx context.Context, definitions []ledger.PendingDefinition, now int64) error {
	due := false
	for n := range definitions {
		if definitions[n].Order.EntryFeedExpiry != nil {
			due = true
			break
		}
	}
	if !due {
		return nil
	}
	if err := s.ExpirePendingFeeds(ctx, definitions); err != nil {
		return err
	}
	var snapshot ledger.AccountSnapshot
	loaded := false
	for n := range definitions {
		definition := &definitions[n]
		od := &definition.Order
		if od.Entry.State != ledger.Expired || od.Canceled {
			continue
		}
		if !loaded {
			var err error
			if snapshot, err = s.AccountStore.Snapshot(ctx); err != nil {
				return err
			}
			loaded = true
		}
		if err := s.cancelPendingEntries(ctx, snapshot, od, definition.Instrument.ID, now, false); err != nil {
			return err
		}
		var err error
		if snapshot, err = s.AccountStore.Snapshot(ctx); err != nil {
			return err
		}
		var filled int64
		for _, lot := range snapshot.Lots {
			if lot.Strategy == od.Strategy && lot.ID == od.Lot {
				filled = lot.SignedSteps
			}
		}
		od.Entry.FilledSteps = filled
		if filled < 0 {
			od.Entry.FilledSteps = -filled
		}
		od.Canceled, od.Desired = true, filled
	}
	return nil
}

// withoutFinishedPending is the book without the definitions of finished lots.
func (s *SharedAccount) withoutFinishedPending(ctx context.Context, definitions []ledger.PendingDefinition) ([]ledger.PendingDefinition, error) {
	finished := func(order *ledger.PendingOrder) bool {
		entryActive := !order.Canceled && order.Entry.State != ledger.Filled && order.Entry.State != ledger.Canceled && order.Entry.State != ledger.Expired
		return order.Desired == 0 && order.ResumeEntrySteps == 0 && !entryActive
	}
	candidate := false
	for n := range definitions {
		if finished(&definitions[n].Order) {
			candidate = true
			break
		}
	}
	if !candidate {
		return definitions, nil // nothing can be finished: no ledger read
	}
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	type key struct {
		strategy ledger.StrategyID
		lot      ledger.VirtualLotID
	}
	live := make(map[key]bool)
	for _, lot := range snapshot.Lots {
		if lot.SignedSteps != 0 {
			live[key{lot.Strategy, lot.ID}] = true
		}
	}
	for _, order := range snapshot.Orders {
		if store.TerminalOrder(string(order.State)) {
			continue
		}
		for _, allocation := range order.Intent.Allocations {
			live[key{allocation.Strategy, allocation.Lot}] = true
		}
	}
	kept := definitions[:0:0]
	for _, definition := range definitions {
		order := definition.Order
		if !finished(&order) || live[key{order.Strategy, order.Lot}] {
			kept = append(kept, definition)
		}
	}
	return kept, nil
}
