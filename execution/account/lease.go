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
	"github.com/banbox/banbot/internal/startfail"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// The placement lease of a live bot (internal/botlease) is enforced by the account owner: the entry gate refuses
// new entries (entry_gate.go), every send asks leaseRefusal, and resting entries are cancelled while the lease is
// not valid. Reductions, protection and cancels go on, and a strategy exit the lease refuses is held, never ended
// (lease_hold.go); a superseded process sends nothing at all.

// strategyLeases are the leases bound for strategies whose processes are not this one (an external Hub's
// robots), stored so that a restarted owner still enforces them.
// ErrLeaseBound refuses removing or weakening the lease binding of a strategy by a caller that does not hold it.
var ErrLeaseBound = startfail.Sentinel("lease_bound", "execution: these strategies are bound to the placement lease of another run of a bot: start with that lease; or, for a robot no supervisor runs any more, stop it and run `banbot tool release-lease <data dir> --name <robot>`")

type strategyLeases struct {
	mu     sync.Mutex
	bound  map[ledger.StrategyID]leaseBinding
	guards map[ledger.StrategyID]*botlease.Guard
	lapsed map[ledger.StrategyID]int64 // since when a binding has not been valid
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
	delete(l.lapsed, strategy)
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
// placement of a lease file wins; binding an older one of the same file than is bound is refused with
// botlease.ErrSuperseded. Another file (another bot using the strategy ids) replaces the binding, but while the
// bound lease is valid only a lease that is valid itself does (else ErrLeaseBound).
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
		bound := leases.bound[strategy]
		if bound.Path == path && bound.Epoch > epoch {
			return botlease.ErrSuperseded
		}
		if bound.Path != "" && bound.Path != path && leases.guards[strategy].Check().State == botlease.Valid &&
			botlease.NewBound(path, epoch, allExits, string(strategy)).Check().State != botlease.Valid {
			return ErrLeaseBound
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

// UnbindStrategyLeases stops enforcing the leases of strategies for the run that holds them: path and epoch must be
// those bound, else ErrLeaseBound and nothing is removed. A caller without a lease (path "") removes nothing that
// is bound. The owner's own expiry path is releaseStaleLeases.
func (s *SharedAccount) UnbindStrategyLeases(ctx context.Context, strategies []ledger.StrategyID, path string, epoch int64) error {
	leases := s.Executor.Leases
	if leases == nil {
		return nil
	}
	leases.mu.Lock()
	defer leases.mu.Unlock()
	for _, strategy := range strategies {
		if bound, ok := leases.bound[strategy]; ok && (bound.Path != path || bound.Epoch != epoch) {
			return ErrLeaseBound
		}
	}
	return s.removeLeases(ctx, leases, strategies)
}

// removeLeases stores and drops the bindings of strategies (leases.mu held).
func (s *SharedAccount) removeLeases(ctx context.Context, leases *strategyLeases, strategies []ledger.StrategyID) error {
	next := maps.Clone(leases.bound)
	for _, strategy := range strategies {
		delete(next, strategy)
	}
	if len(next) == len(leases.bound) {
		return nil
	}
	body, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if err := s.AccountStore.SaveStrategyCheckpoint(ctx, leaseCheckpointOwner, leaseCheckpointName, body); err != nil {
		return err
	}
	for _, strategy := range strategies {
		delete(leases.bound, strategy)
		delete(leases.guards, strategy)
		delete(leases.lapsed, strategy)
	}
	return nil
}

// leaseReleaseAfterMS is how long a bound lease must have been invalid before a binding that guards nothing is
// removed (a deleted, stopped or moved bot).
const leaseReleaseAfterMS = 24 * 60 * 60 * 1000

// releaseStaleLeases removes the long lapsed bindings of strategies that hold no lot, no working order and no
// pending entry or position: there is nothing left to enforce them on.
func (s *SharedAccount) releaseStaleLeases(ctx context.Context, snapshot ledger.AccountSnapshot, now int64) error {
	l := s.Executor.Leases
	if l == nil {
		return nil
	}
	l.mu.Lock()
	var stale []ledger.StrategyID
	for strategy, guard := range l.guards {
		if guard.Check().State == botlease.Valid {
			delete(l.lapsed, strategy)
			continue
		}
		since, known := l.lapsed[strategy]
		if !known {
			if l.lapsed == nil {
				l.lapsed = map[ledger.StrategyID]int64{}
			}
			l.lapsed[strategy] = now
		} else if now-since >= leaseReleaseAfterMS {
			stale = append(stale, strategy)
		}
	}
	l.mu.Unlock()
	if len(stale) == 0 {
		return nil
	}
	held := map[ledger.StrategyID]bool{}
	for _, lot := range snapshot.Lots {
		held[lot.Strategy] = held[lot.Strategy] || lot.SignedSteps != 0
	}
	for _, order := range snapshot.Orders {
		if store.TerminalOrder(string(order.State)) {
			continue
		}
		for _, a := range order.Intent.Allocations {
			held[a.Strategy] = true
		}
	}
	definitions, err := s.AccountStore.LoadPendingBook(ctx)
	if err != nil {
		return err
	}
	for _, d := range definitions {
		entry := d.Order.Entry.State
		if d.Order.Desired != 0 || !d.Order.Canceled && entry != ledger.Filled && entry != ledger.Canceled && entry != ledger.Expired {
			held[d.Order.Strategy] = true
		}
	}
	stale = slices.DeleteFunc(stale, func(strategy ledger.StrategyID) bool { return held[strategy] })
	if len(stale) == 0 {
		return nil
	}
	log.Info("lease: released the bindings of strategies that hold nothing", zap.Int("strategies", len(stale)))
	l.mu.Lock()
	defer l.mu.Unlock()
	return s.removeLeases(ctx, l, stale)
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
	return s.releaseStaleLeases(ctx, snapshot, now)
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

// StoredLease is one stored lease binding of a strategy.
type StoredLease struct {
	Strategy ledger.StrategyID `json:"strategy"`
	Path     string            `json:"path"`
	Epoch    int64             `json:"epoch"`
	// Valid reports that the bound lease file still grants the placement: its bot counts as alive.
	Valid bool `json:"valid"`
}

// StoredLeases reads the lease bindings of an account ledger, by strategy.
func StoredLeases(ctx context.Context, st *store.Store) ([]StoredLease, error) {
	l := &strategyLeases{}
	if err := l.load(ctx, st); err != nil {
		return nil, err
	}
	var out []StoredLease
	for _, strategy := range slices.Sorted(maps.Keys(l.bound)) {
		b := l.bound[strategy]
		out = append(out, StoredLease{Strategy: strategy, Path: b.Path, Epoch: b.Epoch, Valid: l.guards[strategy].Check().State == botlease.Valid})
	}
	return out, nil
}

// ReleaseStoredLeases removes every lease binding of an account ledger. It is the operator's path (tool
// release-lease) for a ledger no process owns; the caller holds the ledger's locks.
func ReleaseStoredLeases(ctx context.Context, st *store.Store) error {
	return st.SaveStrategyCheckpoint(ctx, leaseCheckpointOwner, leaseCheckpointName, []byte("{}"))
}
