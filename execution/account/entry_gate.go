package account

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// The account entry gate (store/entry_gate.go lists the reasons). The owner is the single writer of the
// account, so it is where the gate is enforced:
//
//   - a new entry command (PendingCreate) is refused with the typed code RejectEntriesClosed (AdmitPendingGate),
//     before anything is stored;
//   - every plan the owner prepares is clamped to reduce-only (clampEntries): a target that would open or add to
//     a lot is held at the lot's confirmed position, so entries that were pending before the gate closed stay
//     unsent while exits, stop-loss / take-profit, reductions and protection orders are planned as usual.
//
// The operator closure is stored before it takes effect (SetEntryGate), so a restart keeps the gate closed.

// operatorGateMaxNote bounds the free text kept with an operator closure.
const operatorGateMaxNote = 200

// gateCache is the owner's in-memory copy of the stored gate state. The owner is the single writer of both
// records, so the copy is loaded once when the account opens and replaced under the same call that persists a
// change; the per-command check is two atomic loads, with no store access and no allocation.
type gateCache struct {
	op    atomic.Pointer[store.EntryGateRecord]
	pause atomic.Pointer[gatePause]
}

// gatePause is the part of the loss-stop state the gate reads.
type gatePause struct {
	untilMS, trippedMS int64
	reason             string
}

func pauseOf(st store.LossStopStatus) *gatePause {
	return &gatePause{untilMS: st.PausedUntilMS, trippedMS: st.TrippedAtMS, reason: st.Reason}
}

func (c *gateCache) setPause(st store.LossStopStatus) {
	if c != nil {
		c.pause.Store(pauseOf(st))
	}
}

func (c *gateCache) setOperator(rec store.EntryGateRecord) {
	if c != nil {
		c.op.Store(&rec)
	}
}

// load reads both records once; an unreadable record fails the account start (it must not default to open).
func (c *gateCache) load(ctx context.Context, st *store.Store) error {
	rec, err := st.LoadEntryGate(ctx)
	if err != nil {
		return err
	}
	pause, err := st.LossStopState(ctx)
	if err != nil {
		return err
	}
	c.op.Store(&rec)
	c.pause.Store(pauseOf(pause.LossStopStatus))
	return nil
}

// EntriesOpen is the hot check of an entry command: true when no reason holds at now. It reads memory only.
// ok is false when the executor has no loaded cache (a bare executor); the caller then uses EntryGate.
func (e *OwnerExecutor) EntriesOpen(now int64) (open, ok bool) {
	if e.Gate == nil {
		return false, false
	}
	op, pause := e.Gate.op.Load(), e.Gate.pause.Load()
	if op == nil || pause == nil {
		return false, false
	}
	if op.Closed || pause.untilMS > now || e.Guard != nil && e.Guard.State().Halted || !e.Lease.EntriesAllowed() {
		return false, true
	}
	return true, true
}

// EntryGate merges every reason the account's entries are closed at now: the operator closure, the loss-stop
// pause (loss_stop / maintenance_margin) and the order-rate halt. It reads the cache when loaded, else the store.
func (e *OwnerExecutor) EntryGate(ctx context.Context, now int64) (store.EntryGateStatus, error) {
	status, err := e.storedEntryGate(ctx, now)
	if err != nil || e.Lease.EntriesAllowed() {
		return status, err
	}
	status.Open = false
	status.Reasons = append(status.Reasons, store.EntryGateReason{Code: store.GateLeaseExpired})
	return status, nil
}

// storedEntryGate is the entry gate without the lease, which has no stored state.
func (e *OwnerExecutor) storedEntryGate(ctx context.Context, now int64) (store.EntryGateStatus, error) {
	var halt store.OrderHalt
	if e.Guard != nil {
		halt = e.Guard.State()
	}
	if e.Gate != nil {
		if op, pause := e.Gate.op.Load(), e.Gate.pause.Load(); op != nil && pause != nil {
			return store.MergeEntryGate(*op, store.LossStopStatus{PausedUntilMS: pause.untilMS, TrippedAtMS: pause.trippedMS, Reason: pause.reason}, halt, now), nil
		}
	}
	operator, err := e.Store.LoadEntryGate(ctx)
	if err != nil {
		return store.EntryGateStatus{}, err
	}
	pause, err := e.Store.LossStopState(ctx)
	if err != nil {
		return store.EntryGateStatus{}, err
	}
	return store.MergeEntryGate(operator, pause.LossStopStatus, halt, now), nil
}

// EntryGateStatus is the merged entry gate of the account now.
func (s *SharedAccount) EntryGateStatus(ctx context.Context) (store.EntryGateStatus, error) {
	return s.Executor.EntryGate(ctx, s.Opts.Timing.Clock.NowMS())
}

// SetEntryGate closes (closed) or opens the operator gate of the account and returns the merged status. The
// record is stored before the gate takes effect: a failed write leaves the gate as it was and returns the error.
// Setting the state the gate already has is a no-op that keeps the first operator and time.
func (s *SharedAccount) SetEntryGate(ctx context.Context, closed bool, by, note string) (store.EntryGateStatus, error) {
	if by == "" {
		return store.EntryGateStatus{}, errors.New("execution: entry gate change requires an operator name")
	}
	if len(note) > operatorGateMaxNote {
		note = note[:operatorGateMaxNote]
	}
	s.gateMu.Lock()
	defer s.gateMu.Unlock()
	current, err := s.AccountStore.LoadEntryGate(ctx)
	if err != nil {
		return store.EntryGateStatus{}, err
	}
	now := s.Opts.Timing.Clock.NowMS()
	if current.Closed != closed {
		rec := store.EntryGateRecord{Closed: closed, By: by, AtMS: now}
		if closed {
			rec.Note = note
		}
		if err := s.AccountStore.SaveEntryGate(detachedPersist(ctx), rec); err != nil {
			return store.EntryGateStatus{}, err
		}
		s.Executor.Gate.setOperator(rec)
		log.Warn("execution: the account entry gate changed", zap.String("account", s.Owner.Token().Key.Account),
			zap.Bool("allow_open", !closed), zap.String("by", by))
	}
	return s.Executor.EntryGate(ctx, now)
}

// admitGate reads the merged gate for a command admission.
func (s *SharedAccount) admitGate(ctx context.Context, now int64) (store.EntryGateStatus, error) {
	if open, ok := s.Executor.EntriesOpen(now); ok && open {
		return store.EntryGateStatus{Open: true}, nil
	}
	return s.Executor.EntryGate(ctx, now)
}

// entryGateError is the typed refusal of a new entry while the gate is closed.
func entryGateError(gate store.EntryGateStatus, scope ledger.RejectionScope) error {
	text := "execution: new entries are closed"
	if codes := gate.Codes(); len(codes) > 0 {
		text += " (" + strings.Join(codes, ",") + ")"
	}
	return ledger.RejectedAt(RejectEntriesClosed, text, scope)
}

// clampEntries turns a combined rebalance into a reduce-only one: no target may open a lot or move it away from
// zero. A target on the held side of a lot is capped at the held steps, one on the other side is cut to zero (a
// flip is a reduction followed by an entry, and only the reduction is allowed). Contributor entry conditions of a
// clamped lot are dropped, like those of an isolated entry (pending_isolation.go). The request is copied; the
// caller's slices are untouched. The clamped targets are returned so the owner can report them.
func clampEntries(request ledger.CombinedRebalance, snapshot ledger.AccountSnapshot) (ledger.CombinedRebalance, []GatedTarget, error) {
	lots, _, err := ledger.ConfirmedExposure(snapshot)
	if err != nil {
		return request, nil, err
	}
	type key struct {
		instrument string
		strategy   ledger.StrategyID
		lot        ledger.VirtualLotID
	}
	held := make(map[key]int64, len(lots))
	for _, lot := range lots {
		held[key{lot.Instrument.ID, lot.Strategy, lot.ID}] = lot.SignedSteps
	}
	out := request
	out.Requests = make([]ledger.InstrumentRebalance, len(request.Requests))
	var gated []GatedTarget
	for i, r := range request.Requests {
		out.Requests[i] = r
		targets := make([]ledger.ExecutableTarget, len(r.Targets))
		clamped := map[key]bool{}
		for j, target := range r.Targets {
			targets[j] = target
			k := key{r.Instrument.ID, target.Strategy, target.Lot}
			have := held[k]
			want := target.SignedSteps
			switch {
			case have >= 0 && want > have:
				want = have
			case have <= 0 && want < have:
				want = have
			case have > 0 && want < 0, have < 0 && want > 0:
				want = 0
			}
			if want != target.SignedSteps {
				targets[j].SignedSteps = want
				clamped[k] = true
				gated = append(gated, GatedTarget{Strategy: target.Strategy, Lot: target.Lot, Instrument: r.Instrument.ID, Wanted: target.SignedSteps, Held: want, Flip: have > 0 && target.SignedSteps < 0 || have < 0 && target.SignedSteps > 0})
			}
		}
		out.Requests[i].Targets = targets
		if len(clamped) > 0 {
			kept := make([]ledger.EligibleIntent, 0, len(r.IntentConstraints))
			for _, c := range r.IntentConstraints {
				if c.Kind == ledger.EntryIntent && clamped[key{r.Instrument.ID, c.Strategy, c.Lot}] {
					continue
				}
				kept = append(kept, c)
			}
			out.Requests[i].IntentConstraints = kept
		}
	}
	return out, gated, nil
}

// entryGateClosedNow reports whether new entries are closed at the plan's decision time (any reason except the
// order-rate halt, which stops every send before a plan is prepared).
func (e *OwnerExecutor) entryGateClosedNow(ctx context.Context, decisionMS int64) (bool, error) {
	if !e.Lease.EntriesAllowed() {
		return true, nil
	}
	if e.Gate != nil {
		if op, pause := e.Gate.op.Load(), e.Gate.pause.Load(); op != nil && pause != nil {
			return op.Closed || pause.untilMS > decisionMS, nil
		}
	}
	gate, err := e.EntryGate(ctx, decisionMS)
	if err != nil {
		return false, err
	}
	for _, r := range gate.Reasons {
		if r.Code != store.GateOrderRateHalt {
			return true, nil
		}
	}
	return false, nil
}

// GatedTarget is a target the closed entry gate held back: the lot wanted Wanted signed steps, the plan carries
// Held (the confirmed position, or flat for a flip). The entry part of the target was not carried out.
type GatedTarget struct {
	Strategy   ledger.StrategyID
	Lot        ledger.VirtualLotID
	Instrument string
	Wanted     int64
	Held       int64
	Flip       bool
}

// gatedCheckpoint records one gated target: a StrategyAcceptedEvent{Rejected: entries_closed} of the lot, the
// same typed report an isolated entry gets (pending_isolation.go), so the strategy sees which part of its intent
// was not carried out. The event id is derived from the plan, so a replayed plan reports once.
func gatedCheckpoint(planID string, g GatedTarget, atMS int64) (store.StrategyCheckpoint, error) {
	body, err := json.Marshal(g)
	if err != nil {
		return store.StrategyCheckpoint{}, err
	}
	return store.StrategyCheckpoint{
		Strategy: g.Strategy, Name: "entry-gated:" + string(g.Lot), Payload: body,
		Events: []store.StrategyAcceptedEvent{{Strategy: g.Strategy, Lot: g.Lot, Kind: ledger.EntryIntent, CommandID: "gated-" + planID, AtMS: atMS, Rejected: RejectEntriesClosed}},
	}, nil
}

// reportGated commits the typed rejection of every gated target whose lot is not a pending time-series entry
// (those are ended whole by the tick, see IsolateEntries) and returns the targets that were reported.
func (e *OwnerExecutor) reportGated(ctx context.Context, planID string, atMS int64, gated []GatedTarget) ([]GatedTarget, error) {
	if len(gated) == 0 {
		return nil, nil
	}
	book, err := e.Store.LoadPendingBook(ctx)
	if err != nil {
		return nil, err
	}
	pending := make(map[LotRef]bool, len(book))
	for _, d := range book {
		pending[LotRef{d.Order.Strategy, d.Order.Lot}] = true
	}
	reported := gated[:0:0]
	for _, g := range gated {
		if pending[LotRef{g.Strategy, g.Lot}] {
			continue
		}
		checkpoint, err := gatedCheckpoint(planID, g, atMS)
		if err != nil {
			return nil, err
		}
		if err := e.Store.SaveAcceptedCheckpoint(ctx, checkpoint); err != nil {
			return nil, err
		}
		log.Warn("execution: a target was held back by the closed entry gate", zap.String("strategy", string(g.Strategy)),
			zap.String("lot", string(g.Lot)), zap.String("instrument", g.Instrument), zap.Int64("wanted", g.Wanted), zap.Int64("held", g.Held))
		reported = append(reported, g)
	}
	return reported, nil
}
