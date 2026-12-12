package execution

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

const (
	PendingBookStrategy StrategyID = "execution-pending"
	PendingBookName                = "book-v1"
)

// PendingDefinition contains everything the account needs to advance a lot
// without a strategy facade or its presentation metadata.
type PendingDefinition struct {
	Order           PendingOrder
	Instrument      Instrument
	Specs           []PositionProtection
	Policy          OrderPolicy
	CommandRevision int64 `json:",omitempty"`
}

// LoadPendingBook reads the authoritative execution state, not facade metadata.
// An absent checkpoint is an empty book, including on accounts predating it.
func (s *Store) LoadPendingBook(ctx context.Context) ([]PendingDefinition, error) {
	body, err := s.StrategyCheckpoint(ctx, PendingBookStrategy, PendingBookName)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var definitions []PendingDefinition
	if err := json.Unmarshal(body, &definitions); err != nil {
		return nil, fmt.Errorf("execution: decode pending book: %w", err)
	}
	if err := validatePendingBook(definitions); err != nil {
		return nil, err
	}
	for _, definition := range definitions {
		if definition.Order.Entry.Account != s.Account() {
			return nil, errors.New("execution: pending book belongs to another account")
		}
	}
	return definitions, nil
}

// PendingBookCheckpoint is committed with the plan that advanced its state.
func PendingBookCheckpoint(definitions []PendingDefinition) (StrategyCheckpoint, error) {
	if err := validatePendingBook(definitions); err != nil {
		return StrategyCheckpoint{}, err
	}
	ordered := append([]PendingDefinition{}, definitions...)
	sort.SliceStable(ordered, func(i, j int) bool { return pendingLess(&ordered[i].Order, &ordered[j].Order) })
	body, err := json.Marshal(ordered)
	if err != nil {
		return StrategyCheckpoint{}, err
	}
	return StrategyCheckpoint{Strategy: PendingBookStrategy, Name: PendingBookName, Payload: body}, nil
}

// SeedPendingBook upgrades an attributed facade checkpoint exactly once. It
// neither replaces a newer execution book nor prepares/sends exchange orders.
func (s *SharedAccount) SeedPendingBook(ctx context.Context, definitions []PendingDefinition) error {
	return s.SeedPendingBookWithFeeds(ctx, definitions, nil, nil)
}

func validatePendingBook(definitions []PendingDefinition) error {
	type lotKey struct {
		strategy StrategyID
		lot      VirtualLotID
	}
	lots := make(map[lotKey]bool)
	intents := make(map[VirtualIntentID]bool)
	for _, definition := range definitions {
		order := definition.Order
		if err := definition.Instrument.Validate(); err != nil {
			return err
		}
		if err := definition.Policy.Validate(); err != nil {
			return err
		}
		if order.EntryFeedExpiry != nil {
			if err := order.EntryFeedExpiry.validate(); err != nil {
				return err
			}
			if order.Entry.Conditions.StopBars != 0 {
				return errors.New("execution: pending entry cannot use two bar clocks")
			}
		}
		if order.OCOGroup != "" && !validOCOGroup(order.OCOGroup) || order.OCOSeq < 0 || order.OCOGroup == "" && order.OCOSeq != 0 {
			return errors.New("execution: invalid pending OCO group")
		}
		key := lotKey{order.Strategy, order.Lot}
		if lots[key] {
			return errors.New("execution: duplicate pending lot")
		}
		lots[key] = true
		sources := []*EligibleIntent{&order.Entry}
		if order.Exit != nil {
			sources = append(sources, order.Exit)
		}
		for _, source := range sources {
			if err := source.Validate(); err != nil {
				return err
			}
			if source.Strategy != order.Strategy || source.Lot != order.Lot || source.Instrument != definition.Instrument.ID || source.Account != order.Entry.Account {
				return errors.New("execution: pending source identity mismatch")
			}
			if intents[source.ID] {
				return errors.New("execution: duplicate pending source intent")
			}
			intents[source.ID] = true
		}
		if order.Entry.Kind != EntryIntent || order.Exit != nil && order.Exit.Kind != ExitIntent {
			return errors.New("execution: pending source kind mismatch")
		}
	}
	return nil
}

// AdvancePendingExecution is an account-owned tick. Quotes, risk admission,
// trigger checkpoints, and sends remain available after facade borrowers leave.
func (b *SharedAccountBorrow) AdvancePendingExecution(callerCtx context.Context, now int64) error {
	err := b.use(func(s *SharedAccount) error {
		ctx, done := joinedOperationContext(b.ctx, callerCtx)
		defer done()
		return s.AdvancePendingExecution(ctx, now)
	})
	if err == nil {
		b.service.notifyCommitted()
	}
	return err
}

// AdvancePendingExecution runs inside WithState; it must not reenter a borrow.
func (s *SharedAccount) AdvancePendingExecution(ctx context.Context, now int64) error {
	definitions, err := s.store.LoadPendingBook(ctx)
	if err != nil || len(definitions) == 0 {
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
func (s *SharedAccount) advancePendingDefinitions(ctx context.Context, definitions []PendingDefinition, now int64, checkpoints []StrategyCheckpoint, commandPlanID string) error {
	if !s.ready {
		return errors.New("execution: shared account is not reconciled")
	}
	if err := s.requireSending(commandPlanID != ""); err != nil {
		if commandPlanID == "" {
			return nil // a halted account plans nothing (the guard already said so, loudly)
		}
		return err
	}
	t := &pendingTick{s: s, ctx: ctx, all: definitions, now: now, commandPlanID: commandPlanID, expires: math.MaxInt64}
	quoteFailures, notVisible, err := t.gatherQuotes()
	if err != nil {
		return err
	}
	// Autonomous ticks advance only instruments with a current quote. Keep the
	// full persisted book, and let account risk still fence any unvalued carried
	// exposure; unavailable market data is not ledger uncertainty.
	t.active, t.defs = activePendingDefinitions(t.all, t.quotes)
	if len(t.defs) == 0 {
		return errors.Join(quoteFailures...)
	}
	// Account risk values every instrument with carried exposure, including the
	// skipped ones. A skipped instrument whose depth is merely not visible keeps
	// its last valid mark for this tick (see holdStaleMarks), so the healthy
	// instruments' protections are not stalled by it.
	defer s.holdStaleMarks(notVisible, s.pendingQuoteState(), t.now)()
	requests, err := t.coordinate()
	if err != nil {
		return err
	}
	if err := t.freezeBook(checkpoints); err != nil {
		return err
	}
	return t.commit(requests)
}

// pendingTick is the state of one advancePendingDefinitions call.
type pendingTick struct {
	s             *SharedAccount
	ctx           context.Context
	now           int64
	expires       int64
	commandPlanID string
	all           []PendingDefinition // the full persisted book
	active        []int               // indices into all of the instruments with a current quote
	defs          []PendingDefinition // all[active]; revised in place and written back by refreshBook
	quotes        map[string]VisibleQuote
	ids           []string
	holds         map[lotRef]int
	snapshot      AccountSnapshot
	book          StrategyCheckpoint   // the pending book checkpoint, last of checkpoints
	checkpoints   []StrategyCheckpoint // command checkpoints, then the book
	identity      []StrategyCheckpoint // command checkpoints plus OCO records: part of an autonomous plan's identity
}

// gatherQuotes reads the quote of every instrument of the book. A command (and a cancelled context) fails on the
// first unreadable quote; an autonomous tick skips it. It then validates the quotes at the send time, records the
// marks and advances the paper venue.
func (t *pendingTick) gatherQuotes() (failures []error, notVisible []string, err error) {
	s := t.s
	cache := s.pendingQuoteState()
	t.quotes = make(map[string]VisibleQuote)
	t.ids = pendingQuoteIDs(t.all)
	for _, id := range t.ids {
		t.quotes[id] = VisibleQuote{}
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
		if _, _, err := pendingQuote(t.quotes, id, t.now); err != nil {
			if t.commandPlanID != "" {
				return nil, nil, err
			}
			failures = append(failures, err)
			delete(t.quotes, id)
			continue
		}
		cache.recordMark(id, quote, t.now)
		if err := s.AdvancePaperQuote(t.ctx, id, quote, t.now); err != nil {
			return nil, nil, err
		}
	}
	cache.noteSkipped(t.ids, t.quotes, notVisible)
	return failures, notVisible, nil
}

// coordinate validates the carried marks, advances protections and OCO groups and coordinates the targets.
func (t *pendingTick) coordinate() ([]InstrumentRebalance, error) {
	s := t.s
	// Validate carried account marks before protection preflight can cancel a
	// native reservation. A missing mark must not remove a venue protection
	// only to discover later that its replacement cannot pass risk admission.
	valuation := valuationRequest(t.defs, t.quotes, t.now, t.expires)
	if _, _, err := s.accountRisk(t.ctx, &valuation); err != nil {
		return nil, err
	}
	protections := make([]PendingProtectionRequest, 0, len(t.defs))
	for n := range t.defs {
		definition := &t.defs[n]
		protections = append(protections, PendingProtectionRequest{Order: &definition.Order, Instrument: definition.Instrument, Specs: definition.Specs, Policy: definition.Policy})
	}
	if _, err := s.AdvancePendingProtections(t.ctx, protections, t.quotes, t.now); err != nil {
		return nil, err
	}
	// OCO siblings executable in the same tick are cancelled before coordination,
	// so they never become targets (no self-cross, no risk refusal). The audit
	// records commit with the plan.
	ocoRecords, err := s.resolvePendingOCO(t.ctx, t.defs, t.quotes, t.now)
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
func (t *pendingTick) freezeBook(commandCheckpoints []StrategyCheckpoint) error {
	t.holds = reductionHolds(t.defs, t.commandPlanID == "")
	writeBackActive(t.all, t.active, t.defs)
	book, err := PendingBookCheckpoint(t.all)
	if err != nil {
		return err
	}
	if t.snapshot, err = t.s.store.Snapshot(t.ctx); err != nil {
		return err
	}
	t.identity = append(append([]StrategyCheckpoint(nil), commandCheckpoints...), t.identity...)
	t.book = book
	t.checkpoints = append(append([]StrategyCheckpoint(nil), t.identity...), book)
	return nil
}

// refreshBook re-derives the pending-book checkpoint after a retry changed a definition (a reduction hold mark
// or an excluded entry).
func (t *pendingTick) refreshBook() error {
	writeBackActive(t.all, t.active, t.defs)
	updated, err := PendingBookCheckpoint(t.all)
	if err != nil {
		return err
	}
	t.book = updated
	t.checkpoints[len(t.checkpoints)-1] = updated
	return nil
}

// prepare commits the combined plan of the requests (with extra records of a retry) in one transaction.
func (t *pendingTick) prepare(requests []InstrumentRebalance, records []StrategyCheckpoint) (PreparedRebalance, error) {
	if len(records) > 0 {
		if err := t.refreshBook(); err != nil {
			return PreparedRebalance{}, err
		}
	}
	planID, err := pendingTickPlanID(t.commandPlanID, t.now, t.snapshot.Checkpoint, t.book.Payload, requests, t.identity)
	if err != nil {
		return PreparedRebalance{}, err
	}
	updates := strategyUpdates(t.defs, requests, planID, t.now, t.expires)
	return t.s.PrepareStrategiesWithCheckpoints(updates, t.ctx, append(append([]StrategyCheckpoint(nil), t.checkpoints...), records...))
}

// commit prepares and sends the plan. A self-cross refusal rolled preparation back atomically; the opposite
// deltas of one strategy are sequenced across ticks instead of failing every retry (see sequenceOpposite).
// Only the autonomous tick may also delay one of two opposite reductions: at admission the caller gets the
// rejection. Any other refusal an autonomous tick can attribute to an excludable entry isolates it (see
// isolateRejections); the rest stay errors (fail -> freeze).
func (t *pendingTick) commit(requests []InstrumentRebalance) error {
	autonomous := t.commandPlanID == ""
	prepared, err := t.prepare(requests, nil)
	if code, ok := RejectionCode(err); ok && code == RejectSelfCross {
		held, outcome := sequenceOpposite(t.snapshot, requests, autonomous, func(ref lotRef) int { return t.holds[ref] })
		if len(outcome.Held) > 0 {
			marked := markHeldReductions(t.defs, t.holds, outcome)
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
		prepared, err = isolateRejections(t.snapshot, t.defs, requests, t.now, err, t.prepare)
	}
	if err != nil {
		return err
	}
	return t.s.SendPrepared(prepared, t.now, t.ctx)
}

// maxStaleMarkAgeMS bounds how old the last valid mark of an instrument with
// no visible depth may be when account risk values its carried exposure. Beyond
// it (or with no mark yet, e.g. right after a restart) the valuation fails with
// the instrument's own not-visible error and the tick is refused as before.
const maxStaleMarkAgeMS = 5 * 60 * 1000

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

func (s *SharedAccount) pendingQuoteState() *pendingQuoteState { return &s.quotes }

func (c *pendingQuoteState) recordMark(id string, quote VisibleQuote, now int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.marks == nil {
		c.marks = map[string]pendingMark{}
	}
	c.marks[id] = pendingMark{price: quote.Bid.Add(quote.Ask).Div(dnum.NewFromInt(2)), atMS: min(now, quote.ReceivedMS)}
}

func (c *pendingQuoteState) lastMark(id string, now int64) (pendingMark, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	mark, ok := c.marks[id]
	return mark, ok && mark.atMS > 0 && now-mark.atMS <= maxStaleMarkAgeMS
}

// noteSkipped records which instruments had no usable quote this tick and logs
// only when that set changes, so a long outage is not logged per tick.
func (c *pendingQuoteState) noteSkipped(ids []string, quotes map[string]VisibleQuote, notVisible []string) {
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
	c := s.pendingQuoteState()
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.skipped...)
}

// holdStaleMarks lets account risk value instruments whose depth is not
// visible at their last valid mark for the duration of one tick and returns the
// restore function. The substitute feeds margin/gross valuation only: skipped
// instruments carry no targets, so nothing is ever priced or sent from it.
func (s *SharedAccount) holdStaleMarks(ids []string, cache *pendingQuoteState, now int64) func() {
	original := make(map[string]accountMarket)
	for _, id := range ids {
		market, ok := s.markets[id]
		mark, fresh := cache.lastMark(id, now)
		if !ok || !fresh {
			continue
		}
		original[id] = market
		market.quote = func(_ context.Context, _ string, at int64) (VisibleQuote, error) {
			received := min(mark.atMS, at)
			return VisibleQuote{Bid: mark.price, Ask: mark.price, AtMS: received, ReceivedMS: received, ValidUntilMS: math.MaxInt64, Bar: received}, nil
		}
		s.markets[id] = market
	}
	return func() {
		for id, market := range original {
			s.markets[id] = market
		}
	}
}
