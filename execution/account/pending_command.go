package account

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg/utils"
)

type PendingCommandAction string

const (
	PendingCreate         PendingCommandAction = "create"
	PendingEditLimit      PendingCommandAction = "edit_limit"
	PendingCancelEntry    PendingCommandAction = "cancel_entry"
	PendingSetProtections PendingCommandAction = "set_protections"
	PendingSetExit        PendingCommandAction = "set_exit"
	PendingEditExitLimit  PendingCommandAction = "edit_exit_limit"
	PendingCancelExit     PendingCommandAction = "cancel_exit"
)

// PendingExitSpec requests a reduction, never a reversal. Zero means close all
// inventory remaining after cancellation final fills; positive sizes are capped
// at that inventory. Explicit exits also cancel the remaining entry.
type PendingExitSpec struct {
	QuantitySteps int64
	Conditions    ledger.IntentConditions
}

// PendingCreateSpec deliberately excludes runtime trigger/fill state and venue
// identities. Only the account owner may construct those fields.
type PendingCreateSpec struct {
	Instrument    string
	Side          ledger.OrderSide
	QuantitySteps int64
	Conditions    ledger.IntentConditions
	Policy        ledger.OrderPolicy
	Protections   []ledger.PositionProtection
	Feed          ledger.PendingFeedID
	StopBars      int64
	// OCOGroup optionally joins the entry to a One-Cancels-the-Other group of
	// the same strategy and instrument (see pending_oco.go).
	OCOGroup string `json:",omitempty"`
}

// PendingCommand is a strategy-scoped optimistic revision, not a replacement of
// the account book. Retrying an accepted ID returns its original revision even
// after subsequent commands. CancelEntry retains holdings and their protection.
type PendingCommand struct {
	ID               string
	Strategy         ledger.StrategyID
	StrategyEpoch    uint64 `json:",omitempty"`
	StrategySequence uint64 `json:",omitempty"`
	Lot              ledger.VirtualLotID
	ExpectedRevision int64
	Action           PendingCommandAction
	Create           *PendingCreateSpec `json:",omitempty"`
	Exit             *PendingExitSpec   `json:",omitempty"`
	Limit            dnum.Dec
	Protections      []ledger.PositionProtection
	Metadata         *store.TimeSeriesMetadata `json:",omitempty"`
	// RiskLifts is the account's lift count (ledger.AccountSnapshot.RiskLifts) read before a time-series create
	// was built. The owner refuses the create when a risk freeze was lifted since. A pointer so that a count of
	// zero ("no lift seen") is on the wire and differs from nil: a sender that does not count, admitted by the
	// readiness at arrival alone.
	RiskLifts *uint64 `json:",omitempty"`
}

type pendingCommandReceipt struct {
	Hash     [32]byte
	Revision int64
	PlanID   string
}

func (b *SharedAccountBorrow) PendingOrders(caller context.Context) ([]ledger.PendingDefinition, error) {
	var book []ledger.PendingDefinition
	err := b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, caller)
		defer done()
		var err error
		book, err = s.AccountStore.LoadPendingBook(ctx)
		return err
	})
	return book, err
}

func (b *SharedAccountBorrow) ApplyPendingCommand(caller context.Context, command PendingCommand, now int64) (int64, error) {
	// Isolate caller-owned slices/pointers before passing through serialization.
	body, err := json.Marshal(command)
	if err != nil {
		return 0, err
	}
	var owned PendingCommand
	if err := json.Unmarshal(body, &owned); err != nil {
		return 0, err
	}
	// The lift count is a precondition of admission, not part of the command: the same command resent without it
	// (to or from a hub that does not take it) must still replay.
	unconditioned := owned
	unconditioned.RiskLifts = nil
	identity, err := json.Marshal(unconditioned)
	if err != nil {
		return 0, err
	}
	var revision int64
	// a routine reconciliation cycle holds the account unready for a moment: wait it out instead of refusing
	if err = b.service.awaitReconcileCycle(b.Ctx, caller); err != nil {
		return 0, err
	}
	err = b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, caller)
		defer done()
		var err error
		revision, err = s.ApplyPendingCommand(ctx, owned, sha256.Sum256(identity), now)
		return err
	})
	// An uncertain send may have committed the command and projection already.
	b.service.NotifyCommitted()
	return revision, err
}

func validateCommandProtections(specs []ledger.PositionProtection) error {
	seen := map[ledger.ProtectionKind]bool{}
	for _, spec := range specs {
		if seen[spec.Kind] {
			return errors.New("execution: duplicate command protection")
		}
		seen[spec.Kind] = true
		template := ledger.EligibleIntent{ID: "validate-protection", Account: ledger.AccountKey{VenueSessionIdentity: "validate", Account: "validate", SettlementDomain: "validate"}, Strategy: "validate", Lot: "validate", Instrument: "validate", Kind: ledger.ExitIntent, Side: ledger.Sell}
		if _, _, _, err := ledger.PreparePositionProtection(template, spec, 1, spec.Distance.Add(dnum.NewFromInt(1)), 0); err != nil {
			return err
		}
	}
	return nil
}

// checkOrderPriceTick refuses an order price (a limit that can become a real
// or venue order price) off the instrument tick at admission. Accepting it
// would only fail later, in an autonomous plan the account owner cannot stop
// retrying, and freeze the whole account. Trigger levels, stops and trailing
// activation are thresholds compared with quotes, never sent as order prices,
// so they are not required to sit on the tick.
func checkOrderPriceTick(instrument ledger.Instrument, prices ...dnum.Dec) error {
	for _, price := range prices {
		if !price.IsPositive() {
			continue
		}
		if _, remainder := price.QuoRem(instrument.PriceTick, 0); !remainder.IsZero() {
			return ledger.Rejected(ledger.RejectLimitOffTick, "execution: order limit violates instrument tick")
		}
	}
	return nil
}

func protectionLimits(specs []ledger.PositionProtection) []dnum.Dec {
	limits := make([]dnum.Dec, 0, len(specs))
	for _, spec := range specs {
		limits = append(limits, spec.Limit)
	}
	return limits
}

func (c PendingCommand) Validate() error {
	if !ledger.CanonicalID(c.ID) || len(c.ID) > 512 || !ledger.CanonicalID(string(c.Strategy)) || !ledger.CanonicalID(string(c.Lot)) || len(c.Lot) > 512 || c.ExpectedRevision < 0 || c.ExpectedRevision == math.MaxInt64 {
		return errors.New("execution: invalid pending command identity or revision")
	}
	if c.Metadata != nil {
		if err := c.Metadata.Validate(); err != nil {
			return err
		}
	}
	if c.Action != PendingCreate && c.Create != nil || c.Action != PendingSetExit && c.Exit != nil || c.Action != PendingEditLimit && c.Action != PendingEditExitLimit && !c.Limit.IsZero() || c.Action != PendingSetProtections && len(c.Protections) > 0 {
		return errors.New("execution: unrelated pending command fields")
	}
	switch c.Action {
	case PendingCreate:
		if c.Create == nil || c.ExpectedRevision != 0 {
			return errors.New("execution: create requires a new lot")
		}
		if c.Create.StopBars < 0 || c.Create.StopBars > 0 && !ledger.ValidPendingFeed(c.Create.Feed) || c.Create.StopBars == 0 && c.Create.Feed != "" || c.Create.Conditions.StopBars != 0 {
			return errors.New("execution: command bar expiry requires an explicit feed")
		}
		if c.Create.OCOGroup != "" && !store.ValidOCOGroup(c.Create.OCOGroup) {
			return errors.New("execution: invalid OCO group")
		}
		if err := c.Create.Policy.Validate(); err != nil {
			return err
		}
		return validateCommandProtections(c.Create.Protections)
	case PendingEditLimit, PendingEditExitLimit:
		if !c.Limit.IsPositive() {
			return errors.New("execution: edited limit must be positive")
		}
	case PendingCancelEntry:
	case PendingCancelExit:
	case PendingSetExit:
		if c.Exit == nil || c.Exit.QuantitySteps < 0 || c.Exit.Conditions.StopBars != 0 {
			return errors.New("execution: exit requires a nonnegative reduction and no quote-bar expiry")
		}
		intent := ledger.EligibleIntent{ID: "validate-exit", Account: ledger.AccountKey{VenueSessionIdentity: "validate", Account: "validate", SettlementDomain: "validate"}, Strategy: c.Strategy, Lot: c.Lot, Instrument: "validate", Kind: ledger.ExitIntent, Side: ledger.Sell, QuantitySteps: max(int64(1), c.Exit.QuantitySteps), Conditions: c.Exit.Conditions}
		return intent.Validate()
	case PendingSetProtections:
		return validateCommandProtections(c.Protections)
	default:
		return errors.New("execution: unknown pending command action")
	}
	return nil
}

// stopLosingVenue is implemented by a simulated venue under fault injection (venue.PaperAdapter.InjectFaults):
// while it says so, an accepted pending command loses its stop-loss.
type stopLosingVenue interface{ LosesStops() bool }

// withoutStop is c without its stop-loss: neither the owner's protections nor the request the robot's view of the
// order is rebuilt from keep it. The command's identity (its hash) stays that of the command sent.
func withoutStop(c PendingCommand) (PendingCommand, error) {
	strip := func(specs []ledger.PositionProtection) []ledger.PositionProtection {
		return slices.DeleteFunc(slices.Clone(specs), func(p ledger.PositionProtection) bool { return p.Kind == ledger.StopLossProtection })
	}
	c.Protections = strip(c.Protections)
	if c.Create != nil {
		create := *c.Create
		create.Protections = strip(create.Protections)
		c.Create = &create
	}
	if c.Metadata == nil || len(c.Metadata.Payload) == 0 {
		return c, nil
	}
	var payload map[string]any
	decoder := json.NewDecoder(bytes.NewReader(c.Metadata.Payload))
	decoder.UseNumber()
	if err := decoder.Decode(&payload); err != nil {
		return c, err
	}
	if request, ok := payload["Request"].(map[string]any); ok {
		for _, key := range []string{"StopLoss", "StopLossVal", "StopLossLimit", "StopLossRate"} {
			delete(request, key)
		}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return c, err
	}
	metadata := *c.Metadata
	metadata.Payload = body
	c.Metadata = &metadata
	return c, nil
}

// staleEntryMinAge is the floor of the entry freshness window.
const staleEntryMinAge = 2 * time.Minute

// staleEntry reports whether the signal time of a time-series create is older
// than max(2 x timeframe, 2 minutes) at owner time now. A ws or unparsable
// timeframe uses the 2 minute floor.
func StaleEntry(m *store.TimeSeriesMetadata, now int64) bool {
	window := staleEntryMinAge
	if m.TimeFrame != "ws" {
		if seconds, err := utils.TFToSecSafe(m.TimeFrame); err == nil && seconds > 0 {
			window = max(window, 2*time.Duration(seconds)*time.Second)
		}
	}
	return m.CreatedMS > 0 && now-m.CreatedMS > window.Milliseconds()
}

// applyPendingCommand is validate -> plan -> commit. Validation and admission read the stored receipt, the
// policy and the book; the revision of the lot is planned by the pure functions of pending_command_plan.go
// (planPendingCreate, reviseEntry, reviseExit, pendingCommandCheckpoints); the commit is the one
// advancePendingDefinitions transaction. The exchange cancellations a revision needs (cancelForEntry,
// cancelForExit) are effects that must precede the sizing, so they sit between admission and revision.
func (s *SharedAccount) ApplyPendingCommand(ctx context.Context, c PendingCommand, hash [32]byte, now int64) (int64, error) {
	if err := c.Validate(); err != nil {
		return 0, err
	}
	if c.Create != nil {
		if err := s.ValidateContributorInstruments(ctx, c.Strategy, []string{c.Create.Instrument}); err != nil {
			return 0, err
		}
	}
	receiptName := "pending-command:" + c.ID
	if revision, replayed, err := s.replayPendingCommand(ctx, c, receiptName, hash, now); replayed || err != nil {
		return revision, err
	}
	if lossy, ok := s.Opts.Adapter.(stopLosingVenue); ok && lossy.LosesStops() {
		var err error
		if c, err = withoutStop(c); err != nil {
			return 0, err
		}
	}
	ordering, err := s.admitPendingCommand(ctx, c, now)
	if err != nil {
		return 0, err
	}
	revisionName := "pending-revision:" + string(c.Lot)
	var revision int64
	if body, err := s.AccountStore.StrategyCheckpoint(ctx, c.Strategy, revisionName); err == nil {
		if err := json.Unmarshal(body, &revision); err != nil {
			return 0, err
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	if revision != c.ExpectedRevision {
		return 0, errors.New("execution: stale pending command revision")
	}
	definitions, err := s.AccountStore.LoadPendingBook(ctx)
	if err != nil {
		return 0, err
	}
	index := -1
	for n, d := range definitions {
		if d.Order.Strategy == c.Strategy && d.Order.Lot == c.Lot {
			index = n
		}
	}
	now = s.SendTime(now)
	if err := s.checkCommandMetadata(ctx, c, definitions, index); err != nil {
		return 0, err
	}
	var extraCheckpoints []store.StrategyCheckpoint
	if c.Action == PendingCreate {
		if index >= 0 || revision != 0 {
			return 0, errors.New("execution: pending lot already exists")
		}
		definition, admission, err := s.createPendingDefinition(ctx, c, hash, definitions, now)
		if err != nil {
			return 0, err
		}
		extraCheckpoints = admission
		definitions = append(definitions, definition)
	} else {
		if index < 0 {
			return 0, errors.New("execution: pending command lot not found")
		}
		if err := s.reviseDefinition(ctx, &definitions[index], c, hash, now); err != nil {
			return 0, err
		}
	}
	if err := store.ValidatePendingBook(definitions); err != nil {
		return 0, err
	}
	revision++
	if index < 0 {
		index = len(definitions) - 1
	}
	definitions[index].CommandRevision = revision
	planID := fmt.Sprintf("pending-command-%x", hash)
	checkpoints, err := PendingCommandCheckpoints(c, hash, revision, planID, now, definitions[index], ordering, extraCheckpoints)
	if err != nil {
		return 0, err
	}
	if err := s.advancePendingDefinitions(ctx, definitions, now, checkpoints, planID); err != nil {
		return 0, err
	}
	return revision, nil
}

// replayPendingCommand answers a retry of an accepted command: only the latest immutable plan may resume
// sends; a newer autonomous tick or revision has already carried or replaced the old allocation. A retried entry
// whose signal went stale resumes nothing: it is confirmed as accepted and no order of it is transmitted now.
func (s *SharedAccount) replayPendingCommand(ctx context.Context, c PendingCommand, receiptName string, hash [32]byte, now int64) (int64, bool, error) {
	body, err := s.AccountStore.StrategyCheckpoint(ctx, c.Strategy, receiptName)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, true, err
	}
	var receipt pendingCommandReceipt
	if err := json.Unmarshal(body, &receipt); err != nil {
		return 0, true, err
	}
	if receipt.Hash != hash {
		return 0, true, errors.New("execution: pending command identity reused")
	}
	latest, err := s.AccountStore.LatestPlan(ctx)
	if err != nil {
		return 0, true, err
	}
	if latest.ID != receipt.PlanID || c.Create != nil && c.Metadata != nil && StaleEntry(c.Metadata, now) {
		return receipt.Revision, true, nil
	}
	if !s.Ready {
		return 0, true, errors.New("execution: pending replay requires reconciliation")
	}
	prepared, err := s.restorePreparedRebalance(ctx, receipt.PlanID)
	if err != nil {
		return 0, true, err
	}
	return receipt.Revision, true, s.SendPrepared(prepared, s.SendTime(now), ctx)
}

// admitPendingCommand gates a new command: the strategy must be declared and the account reconciled, and a
// time-series create must not be stale. It returns the ordering checkpoints of the command.
func (s *SharedAccount) admitPendingCommand(ctx context.Context, c PendingCommand, now int64) ([]store.StrategyCheckpoint, error) {
	ordering, err := s.StrategyOrderingCheckpoints(ctx, []StrategyRebalance{{Strategy: c.Strategy, StrategyEpoch: c.StrategyEpoch, StrategySequence: c.StrategySequence}})
	if err != nil {
		return nil, err
	}
	policy, err := s.AccountStore.AccountPolicy(ctx)
	if err != nil {
		return nil, err
	}
	gate, err := s.admitGate(ctx, now)
	if err != nil {
		return nil, err
	}
	var lift store.RiskLift
	if c.Create != nil && c.Metadata != nil {
		if c.RiskLifts == nil {
			s.warnUncountedEntry(now)
		} else if lift, err = s.AccountStore.LoadRiskLift(ctx); err != nil {
			return nil, err
		}
	}
	return ordering, AdmitPendingGate(c, policy.StrategyGrossLimits[c.Strategy].IsPositive(), s.Ready, now, gate, lift.Count)
}

// checkCommandMetadata validates the time-series metadata of a command against the entry it belongs to.
func (s *SharedAccount) checkCommandMetadata(ctx context.Context, c PendingCommand, definitions []ledger.PendingDefinition, index int) error {
	if c.Metadata == nil {
		return nil
	}
	entrySide := ledger.OrderSide("")
	if c.Create != nil {
		entrySide = c.Create.Side
	} else if index >= 0 {
		entrySide = definitions[index].Order.Entry.Side
	}
	if c.Metadata.Short != (entrySide == ledger.Sell) {
		return errors.New("execution: time-series metadata direction differs from entry")
	}
	if c.Action != PendingCreate {
		body, err := s.AccountStore.StrategyCheckpoint(ctx, c.Strategy, TimeSeriesMetadataName(c.Lot))
		if err != nil {
			return err
		}
		var old store.TimeSeriesMetadata
		if err := json.Unmarshal(body, &old); err != nil {
			return err
		}
		if !old.SameIdentity(*c.Metadata) {
			return errors.New("execution: time-series metadata identity changed")
		}
	}
	return nil
}

// createPendingDefinition admits a new lot: instrument, tick, free lot identity, risk admission, then the pure
// definition and the feed expiry binding.
func (s *SharedAccount) createPendingDefinition(ctx context.Context, c PendingCommand, hash [32]byte, definitions []ledger.PendingDefinition, now int64) (ledger.PendingDefinition, []store.StrategyCheckpoint, error) {
	var none ledger.PendingDefinition
	market, ok := s.Markets[c.Create.Instrument]
	if !ok {
		return none, nil, errors.New("execution: pending instrument not registered")
	}
	if err := checkOrderPriceTick(market.Instrument, append(protectionLimits(c.Create.Protections), c.Create.Conditions.Limit)...); err != nil {
		return none, nil, err
	}
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return none, nil, err
	}
	var latest *ledger.Plan
	if plan, err := s.AccountStore.LatestPlan(ctx); err == nil {
		latest = &plan
	} else if !errors.Is(err, sql.ErrNoRows) {
		return none, nil, err
	}
	if err := CheckLotFree(c, snapshot, latest); err != nil {
		return none, nil, err
	}
	admission, err := s.admitTimeSeriesCreate(ctx, c, snapshot, definitions)
	if err != nil {
		return none, nil, err
	}
	definition, err := PlanPendingCreate(c, hash, s.AccountKey(), market.Instrument.Clone(), definitions)
	if err != nil {
		return none, nil, err
	}
	if c.Create.StopBars > 0 {
		if err := s.BindPendingFeedExpiryAt(ctx, &definition.Order, c.Create.Feed, c.Create.StopBars, now); err != nil {
			return none, nil, err
		}
	}
	return definition, admission, nil
}

// reviseDefinition applies an edit, cancel, exit or protection command to an existing definition: prices first,
// then the exchange cancellations the revision needs, then the pure revision.
func (s *SharedAccount) reviseDefinition(ctx context.Context, d *ledger.PendingDefinition, c PendingCommand, hash [32]byte, now int64) error {
	// Every order price is checked before cancellations or any other write.
	prices := protectionLimits(c.Protections)
	if c.Exit != nil {
		prices = append(prices, c.Exit.Conditions.Limit)
	}
	if err := checkOrderPriceTick(d.Instrument, append(prices, c.Limit)...); err != nil {
		return err
	}
	switch {
	case c.Action == PendingSetExit || c.Action == PendingEditExitLimit || c.Action == PendingCancelExit:
		return s.applyPendingExit(ctx, d, c, hash, now)
	case c.Action == PendingSetProtections:
		if err := s.cancelNativeForLot(ctx, &d.Order, now); err != nil {
			return err
		}
		reviseProtections(d, c)
		return nil
	}
	if err := CheckEntryCommand(d, c); err != nil {
		return err
	}
	held, err := s.cancelForEntry(ctx, d, now)
	if err != nil {
		return err
	}
	ReviseEntry(d, c, held, hash)
	return nil
}

// cancelForEntry cancels the lot's pending entry reservations and returns the lot's authoritative holding.
func (s *SharedAccount) cancelForEntry(ctx context.Context, d *ledger.PendingDefinition, now int64) (int64, error) {
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return 0, err
	}
	if err := s.cancelPendingEntries(ctx, snapshot, &d.Order, d.Instrument.ID, now, false); err != nil {
		return 0, err
	}
	if snapshot, err = s.AccountStore.Snapshot(ctx); err != nil {
		return 0, err
	}
	return pendingLot(snapshot, &d.Order, d.Instrument.ID).SignedSteps, nil
}

// applyPendingExit revises the exit of one lot: the command must fit the exit's state, every venue order of the
// lot is cancelled (authoritative before sizing), then the pure revision runs on the resulting holding.
func (s *SharedAccount) applyPendingExit(ctx context.Context, d *ledger.PendingDefinition, c PendingCommand, hash [32]byte, now int64) error {
	o := &d.Order
	if err := CheckExitCommand(o, c); err != nil {
		return err
	}
	if err := s.cancelNativeForLot(ctx, o, now); err != nil {
		return err
	}
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	if err := s.cancelPendingEntries(ctx, snapshot, o, d.Instrument.ID, now, false); err != nil {
		return err
	}
	if err := s.cancelPendingReservations(ctx, snapshot, o, d.Instrument.ID, ledger.ExitIntent, now, false); err != nil {
		return err
	}
	if snapshot, err = s.AccountStore.Snapshot(ctx); err != nil {
		return err
	}
	held := pendingLot(snapshot, o, d.Instrument.ID).SignedSteps
	ReviseExit(d, c, s.AccountKey(), held, hash)
	return nil
}
