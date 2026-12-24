package account

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"sync"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// The placement lease of a live bot (internal/botlease) is enforced by the account owner: the entry gate refuses
// new entries (entry_gate.go), every send asks leaseRefusal, and resting entries are cancelled while the lease is
// not valid. Reductions, protection and cancels go on; a superseded process sends nothing at all.

// strategyLeases are the leases bound for strategies whose processes are not this one (an external Hub's
// robots), stored so that a restarted owner still enforces them.
type strategyLeases struct {
	mu     sync.Mutex
	bound  map[ledger.StrategyID]leaseBinding
	guards map[ledger.StrategyID]*botlease.Guard
}

type leaseBinding struct {
	Path     string `json:"path"`
	Epoch    int64  `json:"epoch"`
	AllExits bool   `json:"all_exits,omitempty"`
}

const (
	leaseCheckpointOwner = "account-risk"
	leaseCheckpointName  = "strategy-leases-v1"
)

func (l *strategyLeases) guard(strategy ledger.StrategyID) *botlease.Guard {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.guards[strategy]
}

func (l *strategyLeases) set(strategy ledger.StrategyID, b leaseBinding) {
	if l.bound == nil {
		l.bound, l.guards = map[ledger.StrategyID]leaseBinding{}, map[ledger.StrategyID]*botlease.Guard{}
	}
	if l.bound[strategy] == b {
		return
	}
	l.bound[strategy] = b
	l.guards[strategy] = botlease.NewBound(b.Path, b.Epoch, b.AllExits, string(strategy))
}

func (l *strategyLeases) load(ctx context.Context, st *store.Store) error {
	body, err := st.StrategyCheckpoint(ctx, leaseCheckpointOwner, leaseCheckpointName)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var bound map[ledger.StrategyID]leaseBinding
	if err := json.Unmarshal(body, &bound); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for strategy, b := range bound {
		l.set(strategy, b)
	}
	return nil
}

// BindStrategyLeases makes this owner enforce the placement lease file of a robot for its strategies. The newest
// placement wins; binding an older one than is bound is refused with botlease.ErrSuperseded.
func (s *SharedAccount) BindStrategyLeases(ctx context.Context, strategies []ledger.StrategyID, path string, epoch int64, allExits bool) error {
	if path == "" || epoch <= 0 || len(strategies) == 0 {
		return errors.New("execution: a lease binding needs strategies, an absolute path and a run epoch")
	}
	if s.Executor.Leases == nil { // only an account assembled without NewSharedAccount
		s.Executor.Leases = &strategyLeases{}
	}
	leases := s.Executor.Leases
	leases.mu.Lock()
	defer leases.mu.Unlock()
	for _, strategy := range strategies {
		if leases.bound[strategy].Epoch > epoch {
			return botlease.ErrSuperseded
		}
	}
	next := maps.Clone(leases.bound)
	if next == nil {
		next = map[ledger.StrategyID]leaseBinding{}
	}
	for _, strategy := range strategies {
		next[strategy] = leaseBinding{Path: path, Epoch: epoch, AllExits: allExits}
	}
	body, err := json.Marshal(next)
	if err != nil {
		return err
	}
	// stored before it is enforced: a binding that would be forgotten at a restart is refused
	if err := s.AccountStore.SaveStrategyCheckpoint(ctx, leaseCheckpointOwner, leaseCheckpointName, body); err != nil {
		return err
	}
	for _, strategy := range strategies {
		leases.set(strategy, next[strategy])
	}
	return nil
}

// leaseVerdict is the worst lease state over the process's own lease and those bound for the strategies of an
// order, and whether that state lets every closing order through.
func (e *OwnerExecutor) leaseVerdict(intent ledger.OrderIntent) (state botlease.State, allExits bool) {
	allExits = true
	judge := func(g *botlease.Guard) {
		if g == nil {
			return
		}
		if next := g.Check().State; next != botlease.Valid {
			state = max(state, next)
			allExits = allExits && g.AllExits()
		}
	}
	judge(e.Lease)
	for _, allocation := range intent.Allocations {
		judge(e.Leases.guard(allocation.Strategy))
	}
	return state, allExits
}

// opensExposure reports an order that may open or add to a position: not a reduction, and not one that only
// carries exits (an exit netted against another strategy can raise the venue position).
func opensExposure(intent ledger.OrderIntent) bool {
	if intent.ReduceOnly || intent.Conditional != nil {
		return false
	}
	for _, allocation := range intent.Allocations {
		if allocation.Kind != ledger.ExitIntent {
			return true
		}
	}
	return len(intent.Allocations) == 0
}

// leaseRefusal is why the lease does not let intent be sent, nil when it does.
func (e *OwnerExecutor) leaseRefusal(intent ledger.OrderIntent) error {
	state, allExits := e.leaseVerdict(intent)
	refuse := func(why string) error {
		return ledger.RejectedAt(RejectEntriesClosed, "execution: "+why, ledger.RejectionScope{Instrument: intent.Instrument.ID, Kind: ledger.EntryIntent})
	}
	switch state {
	case botlease.Superseded:
		if e.Lease.Superseded() {
			return botlease.ErrSuperseded
		}
		return refuse("the strategy's placement was superseded: nothing is sent (lease_superseded)")
	case botlease.Expired:
		reduces := intent.ReduceOnly || intent.Conditional != nil
		if !reduces && (!allExits || opensExposure(intent)) {
			return refuse(botlease.PausedText + " (lease_expired)")
		}
	}
	return nil
}

// CancelLeaseEntries cancels the resting entry orders of lapsed leases: the process's own while it is expired
// (a superseded process sends nothing), and those bound for strategies while expired or superseded (this owner is
// still the one that holds those orders). An order whose outcome is not known yet is left to recovery and
// cancelled by a later call.
func (s *SharedAccount) CancelLeaseEntries(ctx context.Context, now int64) error {
	if s.Executor.Lease.Superseded() || !s.leaseLapsed() {
		return nil
	}
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	orders := append([]ledger.StoredOrder(nil), snapshot.Orders...)
	sort.Slice(orders, func(i, j int) bool { return orders[i].Intent.ID < orders[j].Intent.ID })
	var failed []string
	for _, order := range orders {
		switch order.State {
		case ledger.OrderFilled, ledger.OrderCanceled, ledger.OrderRejected, ledger.OrderUnknown, ledger.OrderSending:
			continue
		}
		if state, _ := s.Executor.leaseVerdict(order.Intent); state == botlease.Valid || !opensExposure(order.Intent) {
			continue
		}
		log.Warn(botlease.PausedText+"; cancelling a resting entry order", zap.String("order", order.Intent.ID))
		if err := s.executorFor(ctx).Cancel(order.Intent.ID, now); err != nil {
			failed = append(failed, order.Intent.ID+": "+err.Error())
		}
	}
	if len(failed) > 0 {
		return fmt.Errorf("execution: cancel resting entries: %v", failed)
	}
	return nil
}

// leaseLapsed reports whether any lease this owner enforces is not valid.
func (s *SharedAccount) leaseLapsed() bool {
	if s.Executor.Lease.Check().State != botlease.Valid {
		return true
	}
	l := s.Executor.Leases
	if l == nil {
		return false
	}
	l.mu.Lock()
	guards := slices.Collect(maps.Values(l.guards))
	l.mu.Unlock()
	return slices.ContainsFunc(guards, func(g *botlease.Guard) bool { return g.Check().State != botlease.Valid })
}

// enforceLease runs on every tick of the report worker, also while venue reads are paused.
func (w *reportWorker) enforceLease() {
	if !w.service.leaseLapsed() {
		return
	}
	if err := w.borrow.Use(func(s *SharedAccount) error { return s.CancelLeaseEntries(w.ctx, w.timing.Clock.NowMS()) }); err != nil {
		log.Warn("lease: resting entries not cancelled yet", zap.Error(err))
	}
}
