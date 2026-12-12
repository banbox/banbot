package execution

import (
	"encoding/json"
	"errors"
	"fmt"
)

// The pure part of applyPendingCommand: every function here computes a revision of the pending book from the
// command and facts already read; none touches storage, the adapter or the clock, so each is table-testable.

// admitPendingGate refuses a command the account cannot take yet. A new entry is refused with a typed code so
// the robot drops it and keeps running; it left nothing behind. Exits, edits and protection changes stay hard
// errors (fail closed). A frozen create resent long after its signal (robot restart, outage) would fill at a
// price the strategy never chose, so a stale one is refused too (after the receipt branch, so an accepted
// command still replays idempotently).
func admitPendingGate(c PendingCommand, declared, ready bool, now int64) error {
	if !declared {
		return errors.New("execution: pending command requires a reconciled, declared strategy")
	}
	if !ready {
		if c.Create != nil {
			return rejectedAt(RejectAccountNotReady, "execution: account is not reconciled; new entry refused", rejectionScope{Strategy: c.Strategy, Lot: c.Lot, Instrument: c.Create.Instrument, Kind: EntryIntent})
		}
		return errors.New("execution: pending command requires a reconciled, declared strategy")
	}
	if c.Create != nil && c.Metadata != nil && staleEntry(c.Metadata, now) {
		return rejectedAt(RejectStaleEntry, "execution: entry signal is stale; new entry refused", rejectionScope{Strategy: c.Strategy, Lot: c.Lot, Instrument: c.Create.Instrument, Kind: EntryIntent})
	}
	return nil
}

// checkLotFree refuses a create whose lot already holds inventory or a target.
func checkLotFree(c PendingCommand, snapshot AccountSnapshot, latest *Plan) error {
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
func planPendingCreate(c PendingCommand, hash [32]byte, account AccountKey, instrument Instrument, definitions []PendingDefinition) (PendingDefinition, error) {
	definition := PendingDefinition{Instrument: instrument, Policy: c.Create.Policy, Specs: c.Create.Protections, Order: PendingOrder{Strategy: c.Strategy, Lot: c.Lot}}
	definition.Order.Entry = EligibleIntent{ID: VirtualIntentID(fmt.Sprintf("pending-entry/%x", hash)), Account: account, Strategy: c.Strategy, Lot: c.Lot, Instrument: c.Create.Instrument, Kind: EntryIntent, Side: c.Create.Side, QuantitySteps: c.Create.QuantitySteps, Conditions: c.Create.Conditions, State: PendingCondition}
	if err := definition.Order.Entry.Validate(); err != nil {
		return PendingDefinition{}, err
	}
	if c.Create.OCOGroup != "" {
		definition.Order.OCOGroup, definition.Order.OCOSeq = c.Create.OCOGroup, nextOCOSeq(definitions)
	}
	return definition, nil
}

// reviseProtections replaces the protection specs; the owner re-derives the levels on its next tick.
func reviseProtections(d *PendingDefinition, c PendingCommand) {
	d.Specs = c.Protections
	d.Order.Protections = nil
	d.Order.ProtectionLevels = nil
	d.Order.ProtectionDone = nil
}

// checkEntryCommand checks that an entry edit or cancel fits the lot's state.
func checkEntryCommand(d *PendingDefinition, c PendingCommand) error {
	if d.Order.Exit != nil {
		return errors.New("execution: entry command after an exit is not supported")
	}
	e := d.Order.Entry
	if c.Action == PendingEditLimit && (d.Order.Canceled || e.State == Filled || e.State == Expired || e.State == Canceled || !e.Conditions.Limit.IsPositive()) {
		return errors.New("execution: only an active limit entry can be edited")
	}
	return nil
}

// reviseEntry applies an entry edit or cancel on the lot's holding after the pending reservations were cancelled.
func reviseEntry(d *PendingDefinition, c PendingCommand, held int64, hash [32]byte) {
	d.Order.Entry.ReservedSteps = 0
	d.Order.Entry.FilledSteps = absSteps(held)
	d.Order.Entry.VenueLimit = nil
	d.Order.Desired = held
	if c.Action == PendingCancelEntry {
		d.Order.Canceled = true
		d.Order.Entry.State = Canceled
		return
	}
	d.Order.Entry.Conditions.Limit = c.Limit
	d.Order.Entry.ID = VirtualIntentID(fmt.Sprintf("pending-entry/%x", hash))
	d.Order.Entry.State = PendingCondition
	if d.Order.Entry.FilledSteps >= d.Order.Entry.QuantitySteps {
		d.Order.Entry.State = Filled
	}
}

// checkExitCommand checks that an exit command fits the lot's exit state.
func checkExitCommand(o *PendingOrder, c PendingCommand) error {
	if c.Action != PendingSetExit && (o.Exit == nil || o.Exit.State == Filled || o.Exit.State == Canceled || o.Exit.State == Expired) {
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
func reviseExit(d *PendingDefinition, c PendingCommand, account AccountKey, held int64, hash [32]byte) {
	o := &d.Order
	o.Canceled, o.Entry.State = true, Canceled
	o.Entry.ReservedSteps, o.ResumeEntrySteps = 0, 0
	o.Entry.VenueLimit, o.NativeExitOrders = nil, nil
	if c.Action == PendingCancelExit {
		remaining := max(int64(0), absSteps(held)-absSteps(o.Desired))
		o.Exit.FilledSteps = o.Exit.QuantitySteps - min(o.Exit.QuantitySteps, remaining)
		o.Exit.State, o.Exit.ReservedSteps = Canceled, 0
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
			steps = absSteps(held)
		}
		goal = max(int64(0), absSteps(held)-steps)
		if held < 0 {
			goal = -goal
		}
		side := Sell
		if o.Entry.Side == Sell {
			side = Buy
		}
		o.Exit = &EligibleIntent{Account: account, Strategy: c.Strategy, Lot: c.Lot, Instrument: d.Instrument.ID, Kind: ExitIntent, Side: side, Conditions: c.Exit.Conditions}
		o.LastProtection = ""
	} else {
		o.Exit.Conditions.Limit = c.Limit
	}
	steps := max(int64(0), absSteps(held)-absSteps(goal))
	o.Desired = held
	o.Exit.ID = VirtualIntentID(fmt.Sprintf("pending-exit/%x", hash))
	o.Exit.FilledSteps, o.Exit.ReservedSteps = 0, 0
	o.Exit.VenueLimit = nil
	o.Exit.State = Filled
	if steps > 0 {
		o.Exit.QuantitySteps = steps
		o.Desired, o.Exit.State = goal, PendingCondition
	} else {
		o.Exit.FilledSteps = o.Exit.QuantitySteps
	}
}

// pendingCommandCheckpoints are the records that commit with the revised book: the receipt (with the accepted
// event), the revision, the ordering and admission records, and the time-series metadata of the revised lot.
func pendingCommandCheckpoints(c PendingCommand, hash [32]byte, revision int64, planID string, now int64, revised PendingDefinition, ordering, extra []StrategyCheckpoint) ([]StrategyCheckpoint, error) {
	body, _ := json.Marshal(pendingCommandReceipt{Hash: hash, Revision: revision, PlanID: planID})
	version, _ := json.Marshal(revision)
	checkpoints := []StrategyCheckpoint{{Strategy: c.Strategy, Name: "pending-command:" + c.ID, Payload: body}, {Strategy: c.Strategy, Name: "pending-revision:" + string(c.Lot), Payload: version}}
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
		metadata, err := timeSeriesMetadataCheckpoint(c.Strategy, c.Lot, *c.Metadata)
		if err != nil {
			return nil, err
		}
		checkpoints = append(checkpoints, metadata)
	}
	kind := EntryIntent
	if c.Action == PendingSetExit || c.Action == PendingEditExitLimit || c.Action == PendingCancelExit {
		kind = ExitIntent
	}
	checkpoints[0].Events = []StrategyAcceptedEvent{{Strategy: c.Strategy, Lot: c.Lot, Kind: kind, CommandID: c.ID, AtMS: now, Metadata: c.Metadata}}
	return checkpoints, nil
}
