package ledger

import (
	"errors"
	"fmt"

	"github.com/banbox/banbot/execution/dnum"
)

// PendingOrder is the checkpointed execution state of one economic lot. The
// strategy facade may add request/projection metadata but does not own trigger
// algorithms. Field names retain compatibility with existing checkpoints.
type PendingOrder struct {
	Strategy             StrategyID
	Lot                  VirtualLotID
	Entry                EligibleIntent
	EntryFeedExpiry      *PendingFeedExpiry `json:",omitempty"`
	Exit                 *EligibleIntent
	ResumeEntrySteps     int64
	NativeExitOrders     []string
	Desired              int64
	Canceled             bool
	Protections          map[string]EligibleIntent
	ProtectionLevels     map[string]dnum.Dec
	ProtectionDone       map[string]bool
	LastProtection       ProtectionKind
	NativeProtectionID   string
	NativeProtectionKind ProtectionKind
	NativeFillPlanID     string
	LastNativeFill       string
	LastNativeProtection ProtectionKind `json:",omitempty"`
	ProtectionPlacement  map[string]ProtectionPlacement
	// ReductionHolds counts consecutive ticks this lot's reduction was held to
	// sequence it behind an opposite-side reduction of the same strategy. It
	// orders the next conflict (see sequenceOpposite) and resets on execution.
	ReductionHolds int `json:",omitempty"`
	// ProtectionRefusals counts the stop-loss/take-profit exits the venue refused; the trigger is held until
	// ProtectionRetryAtMS before it fires again (submit_policy.go).
	ProtectionRefusals  int   `json:",omitempty"`
	ProtectionRetryAtMS int64 `json:",omitempty"`
	// OCOGroup is the optional One-Cancels-the-Other entry group key, scoped by
	// (strategy, instrument) at resolution; OCOSeq is the owner's admission
	// order of the member (tie-break, see resolvePendingOCO).
	OCOGroup string `json:",omitempty"`
	OCOSeq   int64  `json:",omitempty"`
	// ExitHeld is set while the placement lease holds (part of) this order's protective exit; it is saved with
	// the pending book, so a restart keeps it.
	ExitHeld *HeldExit `json:",omitempty"`
}

// HeldExit is what was seen of the price while a protective exit was held: since when, its range, and the last
// time it was still beyond the trigger.
type HeldExit struct {
	SinceMS, CrossedMS int64
	Low, High          dnum.Dec
	// BelowMinimum: held because the venue would refuse an order of that size, not (only) by the lease.
	BelowMinimum bool `json:",omitempty"`
}

// AdvanceProtection selects at most one reduction. Selection is deterministic
// (SL, TP, trailing); the caller must cancel/reconcile the outstanding entry
// before CommitProtection uses the final held quantity.
func (o *PendingOrder) AdvanceProtection(account AccountKey, instrument Instrument, specs []PositionProtection,
	signed int64, basis, price dnum.Dec, now, bar int64,
) (ProtectionKind, int64, error) {
	if o.Exit != nil && o.Exit.State != Canceled && o.Exit.State != Filled && o.Exit.State != Expired {
		return "", 0, nil
	}
	if now < o.ProtectionRetryAtMS {
		return "", 0, nil
	}
	held := AbsSteps(signed)
	if held == 0 {
		return "", 0, nil
	}
	if err := instrument.Validate(); err != nil {
		return "", 0, err
	}
	if o.Protections == nil {
		o.Protections = make(map[string]EligibleIntent)
	}
	if o.ProtectionLevels == nil {
		o.ProtectionLevels = make(map[string]dnum.Dec)
	}
	if o.ProtectionDone == nil {
		o.ProtectionDone = make(map[string]bool)
	}
	fillPrice := basis.Div(dnum.NewFromInt(held).Mul(instrument.QuantityStep).Mul(instrument.ContractSize))
	byKind := make(map[ProtectionKind]PositionProtection)
	for _, spec := range specs {
		byKind[spec.Kind] = spec
	}
	for _, kind := range []ProtectionKind{StopLossProtection, TakeProfitProtection, TrailingProtection} {
		key := string(kind)
		if o.NativeProtectionID != "" && o.NativeProtectionKind == kind {
			continue
		}
		if o.ProtectionDone[key] {
			continue
		}
		trigger, exists := o.Protections[key]
		if !exists {
			spec, exists := byKind[kind]
			if !exists {
				continue
			}
			side := Sell
			if signed < 0 {
				side = Buy
			}
			template := EligibleIntent{ID: VirtualIntentID(fmt.Sprintf("legacy-%s/%s", kind, o.Lot)), Account: account, Strategy: o.Strategy, Lot: o.Lot, Instrument: instrument.ID, Kind: ExitIntent, Side: side}
			var level dnum.Dec
			var configured bool
			var err error
			trigger, level, configured, err = PreparePositionProtection(template, spec, held, fillPrice, bar)
			if err != nil {
				return "", 0, err
			}
			if !configured {
				continue
			}
			o.ProtectionLevels[key] = level
		}
		steps, err := EvaluatePositionProtection(kind, &trigger, o.ProtectionLevels[key], price, now, bar)
		if err != nil {
			return "", 0, err
		}
		o.Protections[key] = trigger
		if steps > 0 {
			return kind, min(steps, held), nil
		}
	}
	return "", 0, nil
}

func (o *PendingOrder) CommitProtection(kind ProtectionKind, steps, observedHeld, finalSigned int64) error {
	trigger, exists := o.Protections[string(kind)]
	if !exists || steps <= 0 || observedHeld <= 0 {
		return errors.New("execution: missing selected protection")
	}
	held := AbsSteps(finalSigned)
	if steps >= observedHeld {
		steps = held
	}
	steps = min(steps, held)
	if steps == 0 {
		o.Entry.State = Canceled
		o.Canceled = true
		o.Desired = finalSigned
		return nil
	}
	trigger.QuantitySteps = steps
	trigger.FilledSteps, trigger.ReservedSteps = 0, 0
	o.Protections[string(kind)] = trigger
	o.Exit = &trigger
	o.NativeExitOrders = nil
	o.Entry.State = Canceled
	o.Canceled = true
	o.Desired = held - steps
	if finalSigned < 0 {
		o.Desired = -o.Desired
	}
	o.ProtectionDone[string(kind)] = true
	o.LastProtection = kind
	return nil
}

func (o *PendingOrder) AdvanceEntry(price dnum.Dec, now, bar, filled int64, policy OrderPolicy, exclusive bool) error {
	if o.Canceled || o.Entry.State == Filled {
		return nil
	}
	o.Entry.FilledSteps = AbsSteps(filled)
	if o.Entry.FilledSteps >= o.Entry.QuantitySteps {
		o.Entry.State, o.Desired = Filled, filled
		return nil
	}
	if err := policy.Admit(&o.Entry, price, now, bar, exclusive); err != nil {
		return err
	}
	available, err := o.Entry.AvailableForSubmission(price, now, bar)
	if err != nil {
		return err
	}
	if available > 0 {
		o.Desired = o.Entry.QuantitySteps
		if o.Entry.Side == Sell {
			o.Desired = -o.Desired
		}
	} else {
		// A limit that retreats before submission is no longer an executable
		// target. Confirmed live reservations are reconciled by the controller.
		o.Desired = filled
	}
	return nil
}

// ProtectionExit reports the protection whose trigger is the pending exit, "" when the exit is a close the
// strategy or an operator asked for.
func (o *PendingOrder) ProtectionExit() ProtectionKind {
	if trigger, ok := o.Protections[string(o.LastProtection)]; ok && o.Exit != nil && o.Exit.ID == trigger.ID {
		return o.LastProtection
	}
	return ""
}

// StillCrossed reports whether the trigger of the protection fires at price, judged afresh: the latch of the
// firing that is pending does not count. The order is not changed.
func (o *PendingOrder) StillCrossed(kind ProtectionKind, price dnum.Dec, now, bar int64) (bool, error) {
	trigger := o.Protections[string(kind)]
	trigger.Triggered, trigger.State, trigger.FilledSteps, trigger.ReservedSteps = false, PendingCondition, 0, 0
	steps, err := EvaluatePositionProtection(kind, &trigger, o.ProtectionLevels[string(kind)], price, now, bar)
	return steps > 0, err
}

// RearmProtection withdraws the pending exit of a fired protection and arms it again for what it still had to
// close of the lot, which now holds filled.
func (o *PendingOrder) RearmProtection(filled int64) {
	key := string(o.LastProtection)
	trigger := o.Protections[key]
	trigger.QuantitySteps = AbsSteps(filled - o.Desired)
	trigger.Triggered, trigger.State, trigger.FilledSteps, trigger.ReservedSteps = false, PendingCondition, 0, 0
	o.Protections[key] = trigger
	delete(o.ProtectionDone, key)
	o.Exit, o.ExitHeld, o.Desired = nil, nil, filled
}
