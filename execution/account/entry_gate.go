package account

import (
	"context"
	"errors"
	"strings"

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

// EntryGate merges every reason the account's entries are closed at now: the operator closure, the loss-stop
// pause (loss_stop / maintenance_margin) and the order-rate halt.
func (e *OwnerExecutor) EntryGate(ctx context.Context, now int64) (store.EntryGateStatus, error) {
	operator, err := e.Store.LoadEntryGate(ctx)
	if err != nil {
		return store.EntryGateStatus{}, err
	}
	pause, err := e.Store.LossStopState(ctx)
	if err != nil {
		return store.EntryGateStatus{}, err
	}
	var halt store.OrderHalt
	if e.Guard != nil {
		halt = e.Guard.State()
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
		log.Warn("execution: the account entry gate changed", zap.String("account", s.Owner.Token().Key.Account),
			zap.Bool("allow_open", !closed), zap.String("by", by))
	}
	return s.Executor.EntryGate(ctx, now)
}

// admitGate reads the merged gate for a command admission.
func (s *SharedAccount) admitGate(ctx context.Context, now int64) (store.EntryGateStatus, error) {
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
// caller's slices are untouched. changed reports whether any target moved.
func clampEntries(request ledger.CombinedRebalance, snapshot ledger.AccountSnapshot) (ledger.CombinedRebalance, bool, error) {
	lots, _, err := ledger.ConfirmedExposure(snapshot)
	if err != nil {
		return request, false, err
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
	changed := false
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
				changed = true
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
	return out, changed, nil
}

// entryGateClosedNow reports whether new entries are closed at the plan's decision time (any reason except the
// order-rate halt, which stops every send before a plan is prepared).
func (e *OwnerExecutor) entryGateClosedNow(ctx context.Context, decisionMS int64) (bool, error) {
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
