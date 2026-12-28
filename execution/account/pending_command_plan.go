package account

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// The pure part of applyPendingCommand: every function here computes a revision of the pending book from the
// command and facts already read; none touches storage, the adapter or the clock, so each is table-testable.

// admitPendingGate refuses a command the account cannot take yet. A new entry is refused with a typed code so
// the robot drops it and keeps running; it left nothing behind. Exits, edits and protection changes stay hard
// errors (fail closed). A frozen create resent long after its signal (robot restart, outage) would fill at a
// price the strategy never chose, so a stale one is refused too (after the receipt branch, so an accepted
// command still replays idempotently).
func AdmitPendingGate(c PendingCommand, declared, ready bool, now int64, gate store.EntryGateStatus, riskLifts uint64) error {
	if !declared {
		return errors.New("execution: pending command requires a reconciled, declared strategy")
	}
	if !ready {
		if c.Create != nil {
			return ledger.RejectedAt(RejectAccountNotReady, "execution: account is not reconciled; new entry refused", ledger.RejectionScope{Strategy: c.Strategy, Lot: c.Lot, Instrument: c.Create.Instrument, Kind: ledger.EntryIntent})
		}
		return errors.New("execution: pending command requires a reconciled, declared strategy")
	}
	if c.Create != nil && c.Metadata != nil && c.RiskLifts != nil && *c.RiskLifts < riskLifts {
		return ledger.RejectedAt(RejectEntryBeforeUnfreeze, "execution: entry was created before the last risk freeze was lifted; new entry refused", ledger.RejectionScope{Strategy: c.Strategy, Lot: c.Lot, Instrument: c.Create.Instrument, Kind: ledger.EntryIntent})
	}
	if c.Create != nil && !gate.Open {
		return entryGateError(gate, ledger.RejectionScope{Strategy: c.Strategy, Lot: c.Lot, Instrument: c.Create.Instrument, Kind: ledger.EntryIntent})
	}
	if c.Create != nil && c.Metadata != nil && StaleEntry(c.Metadata, now) {
		return ledger.RejectedAt(RejectStaleEntry, "execution: entry signal is stale; new entry refused", ledger.RejectionScope{Strategy: c.Strategy, Lot: c.Lot, Instrument: c.Create.Instrument, Kind: ledger.EntryIntent})
	}
	return nil
}

// checkLotFree refuses a create whose lot already holds inventory or a target.
func CheckLotFree(c PendingCommand, snapshot ledger.AccountSnapshot, latest *ledger.Plan) error {
	for _, lot := range snapshot.Lots {
		if lot.Strategy == c.Strategy && lot.ID == c.Lot {
			return errors.New("execution: pending lot already has attributed inventory")
		}
	}
	if latest != nil {
		for _, target := range latest.Targets {
			if target.Strategy == c.Strategy && target.Lot == c.Lot {
				return errors.New("execution: pending lot already has a target")
			}
		}
	}
	return nil
}

// planPendingCreate builds the definition of a new lot.
func PlanPendingCreate(c PendingCommand, hash [32]byte, account ledger.AccountKey, instrument ledger.Instrument, definitions []ledger.PendingDefinition) (ledger.PendingDefinition, error) {
	definition := ledger.PendingDefinition{Instrument: instrument, Policy: c.Create.Policy, Specs: c.Create.Protections, Order: ledger.PendingOrder{Strategy: c.Strategy, Lot: c.Lot}}
	definition.Order.Entry = ledger.EligibleIntent{ID: ledger.VirtualIntentID(fmt.Sprintf("pending-entry/%x", hash)), Account: account, Strategy: c.Strategy, Lot: c.Lot, Instrument: c.Create.Instrument, Kind: ledger.EntryIntent, Side: c.Create.Side, QuantitySteps: c.Create.QuantitySteps, Conditions: c.Create.Conditions, State: ledger.PendingCondition}
	if err := definition.Order.Entry.Validate(); err != nil {
		return ledger.PendingDefinition{}, err
	}
	if c.Create.OCOGroup != "" {
		definition.Order.OCOGroup, definition.Order.OCOSeq = c.Create.OCOGroup, nextOCOSeq(definitions)
	}
	return definition, nil
}

// reviseProtections replaces the protection specs; the owner re-derives the levels on its next tick.
func reviseProtections(d *ledger.PendingDefinition, c PendingCommand) {
	d.Specs = c.Protections
	d.Order.Protections = nil
	d.Order.ProtectionLevels = nil
	d.Order.ProtectionDone = nil
}

// checkEntryCommand checks that an entry edit or cancel fits the lot's state.
func CheckEntryCommand(d *ledger.PendingDefinition, c PendingCommand) error {
	if d.Order.Exit != nil {
		return errors.New("execution: entry command after an exit is not supported")
	}
	e := d.Order.Entry
	if c.Action == PendingEditLimit && (d.Order.Canceled || e.State == ledger.Filled || e.State == ledger.Expired || e.State == ledger.Canceled || !e.Conditions.Limit.IsPositive()) {
		return errors.New("execution: only an active limit entry can be edited")
	}
	return nil
}

// reviseEntry applies an entry edit or cancel on the lot's holding after the pending reservations were cancelled.
func ReviseEntry(d *ledger.PendingDefinition, c PendingCommand, held int64, hash [32]byte) {
	d.Order.Entry.ReservedSteps = 0
	d.Order.Entry.FilledSteps = ledger.AbsSteps(held)
	d.Order.Entry.VenueLimit = nil
	d.Order.Desired = held
	if c.Action == PendingCancelEntry {
		d.Order.Canceled = true
		d.Order.Entry.State = ledger.Canceled
		return
	}
	d.Order.Entry.Conditions.Limit = c.Limit
	d.Order.Entry.ID = ledger.VirtualIntentID(fmt.Sprintf("pending-entry/%x", hash))
	d.Order.Entry.State = ledger.PendingCondition
	if d.Order.Entry.FilledSteps >= d.Order.Entry.QuantitySteps {
		d.Order.Entry.State = ledger.Filled
	}
}

// checkExitCommand checks that an exit command fits the lot's exit state.
func CheckExitCommand(o *ledger.PendingOrder, c PendingCommand) error {
	if c.Action != PendingSetExit && (o.Exit == nil || o.Exit.State == ledger.Filled || o.Exit.State == ledger.Canceled || o.Exit.State == ledger.Expired) {
		return errors.New("execution: exit command requires an active exit")
	}
	if c.Action == PendingEditExitLimit && !o.Exit.Conditions.Limit.IsPositive() {
		return errors.New("execution: only a limit exit can be edited")
	}
	return nil
}

// reviseExit applies a set / edit / cancel of the exit on the lot's holding after every venue order of the lot
// was cancelled. Editing keeps the original absolute goal: final fills can satisfy it, but must never turn an
// edit into a second reduction or reopen a closed lot.
func ReviseExit(d *ledger.PendingDefinition, c PendingCommand, account ledger.AccountKey, held int64, hash [32]byte) {
	o := &d.Order
	o.Canceled, o.Entry.State = true, ledger.Canceled
	o.Entry.ReservedSteps, o.ResumeEntrySteps = 0, 0
	o.Entry.VenueLimit, o.NativeExitOrders = nil, nil
	if c.Action == PendingCancelExit {
		remaining := max(int64(0), ledger.AbsSteps(held)-ledger.AbsSteps(o.Desired))
		o.Exit.FilledSteps = o.Exit.QuantitySteps - min(o.Exit.QuantitySteps, remaining)
		o.Exit.State, o.Exit.ReservedSteps = ledger.Canceled, 0
		o.Exit.VenueLimit = nil
		o.Desired = held
		return
	}
	goal := o.Desired
	if c.Action == PendingSetExit {
		if held == 0 {
			o.Desired, o.Exit = 0, nil
			return
		}
		steps := c.Exit.QuantitySteps
		if steps == 0 {
			steps = ledger.AbsSteps(held)
		}
		goal = max(int64(0), ledger.AbsSteps(held)-steps)
		if held < 0 {
			goal = -goal
		}
		side := ledger.Sell
		if o.Entry.Side == ledger.Sell {
			side = ledger.Buy
		}
		o.Exit = &ledger.EligibleIntent{Account: account, Strategy: c.Strategy, Lot: c.Lot, Instrument: d.Instrument.ID, Kind: ledger.ExitIntent, Side: side, Conditions: c.Exit.Conditions}
		o.LastProtection = ""
	} else {
		o.Exit.Conditions.Limit = c.Limit
	}
	steps := max(int64(0), ledger.AbsSteps(held)-ledger.AbsSteps(goal))
	o.Desired = held
	o.Exit.ID = ledger.VirtualIntentID(fmt.Sprintf("pending-exit/%x", hash))
	o.Exit.FilledSteps, o.Exit.ReservedSteps = 0, 0
	o.Exit.VenueLimit = nil
	o.Exit.State = ledger.Filled
	if steps > 0 {
		o.Exit.QuantitySteps = steps
		o.Desired, o.Exit.State = goal, ledger.PendingCondition
	} else {
		o.Exit.FilledSteps = o.Exit.QuantitySteps
	}
}

// pendingCommandCheckpoints are the records that commit with the revised book: the receipt (with the accepted
// event), the revision, the ordering and admission records, and the time-series metadata of the revised lot.
func PendingCommandCheckpoints(c PendingCommand, hash [32]byte, revision int64, planID string, now int64, revised ledger.PendingDefinition, ordering, extra []store.StrategyCheckpoint) ([]store.StrategyCheckpoint, error) {
	body, _ := json.Marshal(pendingCommandReceipt{Hash: hash, Revision: revision, PlanID: planID})
	version, _ := json.Marshal(revision)
	checkpoints := []store.StrategyCheckpoint{{Strategy: c.Strategy, Name: "pending-command:" + c.ID, Payload: body}, {Strategy: c.Strategy, Name: "pending-revision:" + string(c.Lot), Payload: version}}
	checkpoints = append(checkpoints, ordering...)
	checkpoints = append(checkpoints, extra...)
	if c.Metadata != nil {
		metadataCopy := *c.Metadata
		if exit := revised.Order.Exit; exit != nil {
			conditions := exit.Conditions
			metadataCopy.ExitConditions = &conditions
			metadataCopy.ExitQuantitySteps = exit.QuantitySteps
		} else {
			metadataCopy.ExitConditions = nil
			metadataCopy.ExitQuantitySteps = 0
		}
		c.Metadata = &metadataCopy
		metadata, err := TimeSeriesMetadataCheckpoint(c.Strategy, c.Lot, *c.Metadata)
		if err != nil {
			return nil, err
		}
		checkpoints = append(checkpoints, metadata)
	}
	kind := ledger.EntryIntent
	if c.Action == PendingSetExit || c.Action == PendingEditExitLimit || c.Action == PendingCancelExit {
		kind = ledger.ExitIntent
	}
	checkpoints[0].Events = []store.StrategyAcceptedEvent{{Strategy: c.Strategy, Lot: c.Lot, Kind: kind, CommandID: c.ID, AtMS: now, Metadata: c.Metadata}}
	return checkpoints, nil
}
