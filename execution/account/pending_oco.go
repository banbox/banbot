package account

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// OCO entry groups are enforced by the account owner.
//
// A group is scoped by (strategy, instrument, group key): the legacy
// EnterReq.OCOGroup contract is "account, symbol, strategy", and the account is
// implied by the owner. When several members of one group have an entry that
// is executable in the same tick (a gap through both legs of a breakout bracket,
// two limits crossed by one gap), at most one of them proceeds; the others are
// cancelled in the same commit as the plan (OCOSimultaneousReason). Once any
// member has a fill, its open unfilled siblings are cancelled on the next tick
// (OCOFilledSiblingReason), so OCO does not depend on a robot being online.
// The robot facade's post-fill cancel_entry remains as a harmless no-op.

const // The closed set of OCO audit reasons carried by the acceptance event and
// the pending-oco checkpoint of a cancelled sibling is
// {OCOSimultaneousReason, OCOFilledSiblingReason}.
// OCOSimultaneousReason: several members were executable in the same tick.
OCOSimultaneousReason = "oco_simultaneous"

const // OCOFilledSiblingReason is the reason of an unfilled sibling cancelled
// because another member of its group already has a fill.
OCOFilledSiblingReason = "oco_filled_sibling"

type OcoRecord struct {
	Reason     string
	Group      string
	Instrument string
	Winner     ledger.VirtualLotID
	AtMS       int64
}

// nextOCOSeq returns the admission sequence of a new group member: one above
// every sequence already in the book, so it orders members by creation.
func nextOCOSeq(definitions []ledger.PendingDefinition) int64 {
	var top int64
	for _, d := range definitions {
		top = max(top, d.Order.OCOSeq)
	}
	return top + 1
}

func ocoEntryOpen(o *ledger.PendingOrder) bool {
	return !o.Canceled && o.Entry.State != ledger.Filled && o.Entry.State != ledger.Canceled && o.Entry.State != ledger.Expired
}

// resolvePendingOCO enforces OCO groups. (1) When a member of a group already
// has a fill, every remaining unfilled open sibling is cancelled with
// OCOFilledSiblingReason, independent of the robot. (2) Otherwise all but one
// executable member are cancelled with OCOSimultaneousReason.
// definitions is the active (quoted) part of the book and is mutated in place
// for the cancelled members. It returns the audit checkpoints to commit with
// the plan. Books without a group holding two open members return at once,
// without any store read, so plans without OCO are unchanged.
//
// Executable now is the owner's own evaluation of AdvancePendingEntries: the
// entry advanced on a copy (same policy and exclusivity) and then strictly
// evaluated (a resting venue limit is delegated, not executable). Tie-break,
// mirroring the simultaneous-OCO sibling cancel of the in-process manager (lowest order ID among
// the executable): the lowest admission sequence (creation order), then the
// lot ID. One refinement the owner can see and the in-process manager cannot
// is that a member that already has a fill, a venue order or a reservation
// is never cancelled and takes precedence over unfilled members.
func (s *SharedAccount) ResolvePendingOCO(ctx context.Context, definitions []ledger.PendingDefinition, quotes map[string]ledger.VisibleQuote, now int64) ([]store.StrategyCheckpoint, error) {
	groups, multi := ocoGroups(definitions)
	if len(multi) == 0 {
		return nil, nil
	}
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	plan, err := s.AccountStore.LatestPlan(ctx)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	var intents []ledger.EligibleIntent
	for _, d := range definitions {
		intents = append(intents, d.Order.Entry)
		if d.Order.Exit != nil {
			intents = append(intents, *d.Order.Exit)
		}
	}
	r := ocoResolver{definitions: definitions, quotes: quotes, now: now, snapshot: snapshot, targets: plan.Targets, intents: intents}
	for _, k := range multi {
		if filled := r.filledMembers(groups[k]); len(filled) > 0 {
			if len(filled) > 1 {
				log.Warn("execution: several OCO members have fills; keeping all", zap.String("strategy", string(k.strategy)), zap.String("instrument", k.instrument), zap.String("group", k.group))
			}
			if err := r.cancelFilledSiblings(groups[k], definitions[filled[0]].Order.Lot); err != nil {
				return nil, err
			}
			continue
		}
		if err := r.cancelSimultaneous(groups[k]); err != nil {
			return nil, err
		}
	}
	return r.records, nil
}

type ocoGroupKey struct {
	strategy   ledger.StrategyID
	instrument string
	group      string
}

// ocoGroups indexes the members of every OCO group and returns, in a stable order, the groups that hold two
// or more members of which one entry is still open.
func ocoGroups(definitions []ledger.PendingDefinition) (map[ocoGroupKey][]int, []ocoGroupKey) {
	groups := make(map[ocoGroupKey][]int)
	open := make(map[ocoGroupKey]bool)
	for n := range definitions {
		o := &definitions[n].Order
		if o.OCOGroup != "" {
			k := ocoGroupKey{o.Strategy, definitions[n].Instrument.ID, o.OCOGroup}
			groups[k] = append(groups[k], n)
			open[k] = open[k] || ocoEntryOpen(o)
		}
	}
	multi := make([]ocoGroupKey, 0, len(groups))
	for k, members := range groups {
		if len(members) > 1 && open[k] {
			multi = append(multi, k)
		}
	}
	sort.Slice(multi, func(i, j int) bool {
		a, b := multi[i], multi[j]
		if a.strategy != b.strategy {
			return a.strategy < b.strategy
		}
		if a.instrument != b.instrument {
			return a.instrument < b.instrument
		}
		return a.group < b.group
	})
	return groups, multi
}

// ocoResolver is the read state of one ResolvePendingOCO pass and the audit checkpoints it collects.
type ocoResolver struct {
	definitions []ledger.PendingDefinition
	quotes      map[string]ledger.VisibleQuote
	now         int64
	snapshot    ledger.AccountSnapshot
	targets     []ledger.ExecutableTarget
	intents     []ledger.EligibleIntent
	records     []store.StrategyCheckpoint
}

func (r *ocoResolver) cancel(n int, winner ledger.VirtualLotID, reason string) error {
	d := &r.definitions[n]
	o := &d.Order
	o.Canceled, o.Desired = true, 0
	o.Entry.State = ledger.Canceled
	o.Entry.FilledSteps, o.Entry.ReservedSteps = 0, 0
	o.Entry.VenueLimit = nil
	body, err := json.Marshal(OcoRecord{Reason: reason, Group: o.OCOGroup, Instrument: d.Instrument.ID, Winner: winner, AtMS: r.now})
	if err != nil {
		return err
	}
	r.records = append(r.records, store.StrategyCheckpoint{
		Strategy: o.Strategy, Name: "pending-oco:" + string(o.Lot), Payload: body,
		Events: []store.StrategyAcceptedEvent{{Strategy: o.Strategy, Lot: o.Lot, Kind: ledger.EntryIntent, CommandID: fmt.Sprintf("oco-%s-%d", reason, r.now), AtMS: r.now, Rejected: reason}},
	})
	log.Info("execution: OCO sibling cancelled by owner", zap.String("strategy", string(o.Strategy)), zap.String("lot", string(o.Lot)), zap.String("group", o.OCOGroup), zap.String("winner", string(winner)), zap.String("reason", reason))
	return nil
}

// isProtected: a member is protected when it has a fill, a venue order, a reservation or an exit: the rule
// never cancels it.
func (r *ocoResolver) isProtected(n int) bool {
	d := &r.definitions[n]
	lot := pendingLot(r.snapshot, &d.Order, d.Instrument.ID)
	live := lot.SignedSteps != 0 || d.Order.Entry.FilledSteps > 0 || d.Order.Entry.ReservedSteps > 0 || d.Order.Exit != nil
	for _, order := range r.snapshot.Orders {
		live = live || pendingEntryOrder(order, &d.Order, d.Instrument.ID)
	}
	return live
}

func (r *ocoResolver) hasFill(n int) bool {
	d := &r.definitions[n]
	return pendingLot(r.snapshot, &d.Order, d.Instrument.ID).SignedSteps != 0 || d.Order.Entry.FilledSteps > 0
}

func (r *ocoResolver) filledMembers(members []int) []int {
	var filled []int
	for _, n := range members {
		if r.hasFill(n) {
			filled = append(filled, n)
		}
	}
	return filled
}

// cancelFilledSiblings cancels the open unprotected members of a group whose winner already has a fill.
func (r *ocoResolver) cancelFilledSiblings(members []int, winner ledger.VirtualLotID) error {
	for _, n := range members {
		if ocoEntryOpen(&r.definitions[n].Order) && !r.isProtected(n) {
			if err := r.cancel(n, winner, OCOFilledSiblingReason); err != nil {
				return err
			}
		}
	}
	return nil
}

// executableMembers returns the members whose entry is executable now (and which of them are protected).
func (r *ocoResolver) executableMembers(members []int) (executable, protected []int, err error) {
	for _, n := range members {
		d := &r.definitions[n]
		if !ocoEntryOpen(&d.Order) {
			continue
		}
		q, price, err := PendingQuote(r.quotes, d.Instrument.ID, r.now)
		if err != nil {
			return nil, nil, err
		}
		lot := pendingLot(r.snapshot, &d.Order, d.Instrument.ID)
		exclusive := ledger.ExclusiveOrderLot(r.snapshot, d.Instrument.ID, r.targets, r.intents)
		preview := d.Order
		if err := preview.AdvanceEntry(price, r.now, q.Bar, lot.SignedSteps, d.Policy, exclusive); err != nil {
			return nil, nil, err
		}
		if preview.Entry.State == ledger.Filled {
			continue
		}
		strict := preview.Entry
		available, err := strict.Evaluate(price, r.now, q.Bar)
		if err != nil {
			return nil, nil, err
		}
		if available == 0 {
			continue
		}
		executable = append(executable, n)
		if r.isProtected(n) {
			protected = append(protected, n)
		}
	}
	return executable, protected, nil
}

// cancelSimultaneous keeps one of the members executable in the same tick (a protected one first, then the
// lowest admission sequence, then the lot ID) and cancels the rest.
func (r *ocoResolver) cancelSimultaneous(members []int) error {
	executable, protected, err := r.executableMembers(members)
	if err != nil {
		return err
	}
	if len(executable) < 2 {
		return nil
	}
	less := func(a, b int) bool {
		x, y := &r.definitions[a].Order, &r.definitions[b].Order
		if x.OCOSeq != y.OCOSeq {
			return x.OCOSeq < y.OCOSeq
		}
		return x.Lot < y.Lot
	}
	sort.Slice(executable, func(i, j int) bool { return less(executable[i], executable[j]) })
	sort.Slice(protected, func(i, j int) bool { return less(protected[i], protected[j]) })
	winner := executable[0]
	if len(protected) > 0 {
		winner = protected[0]
	}
	keep := make(map[int]bool, len(protected)+1)
	keep[winner] = true
	for _, n := range protected {
		keep[n] = true
	}
	for _, n := range executable {
		if !keep[n] {
			if err := r.cancel(n, r.definitions[winner].Order.Lot, OCOSimultaneousReason); err != nil {
				return err
			}
		}
	}
	return nil
}
