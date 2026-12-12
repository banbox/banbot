package execution

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"sync"
	"time"

	"github.com/banbox/banbot/execution/dnum"
)

// SharedExecutionOptions describes a process-owned service, never a second
// SQLite view or a borrower-owned adapter. Adapter identity must match exactly
// across borrowers. AuthoritativeSnapshot is an explicit composition proof
// that Snapshot includes all open orders, including native conditional orders.
type SharedExecutionOptions struct {
	Memory                bool
	HistoryPath           string
	StorePath             string
	SenderLeaseDir        string
	Adapter               ExecutionAdapter
	AuthoritativeSnapshot bool
	TakeoverStrategy      StrategyID
	// FX values cash and positions in currencies other than the account's settlement domain (its base
	// currency). An account without it only admits instruments settled in the settlement domain.
	FX FXRates
	// Instruments are the rule-derived descriptors the account trades. They are bound to the store
	// (Store.BindInstruments) before the adapter is, so a durable paper venue can replay rule-bound orders.
	Instruments []Instrument
	// Calendars resolves the trading calendars the account counts the settlement date of a bond trade by
	// (the accrued interest is counted to it). Required for a bond settling on T+N: without it such a fill
	// is refused with ErrCalendarUnknown. Set on the store and on a simulated venue alike.
	Calendars CalendarSource
	// SubmitGuard is the submit policy of the account: throttle retry bounds and the order-rate guard (zero = defaults).
	SubmitGuard SubmitGuardConfig
	// Timing is the report worker cadence (zero fields = defaults); not part of the borrower identity.
	Timing ExecutionTiming
}

func (o SharedExecutionOptions) Validate() error {
	if o.TakeoverStrategy != "" && !canonicalID(string(o.TakeoverStrategy)) {
		return errors.New("execution: invalid takeover strategy")
	}
	if o.Memory {
		if paper, simulated := o.Adapter.(*PaperAdapter); !simulated || paper == nil || o.StorePath != "" || o.SenderLeaseDir != "" {
			return errors.New("execution: memory account requires a simulated venue and no store or sender lease paths")
		}
		if o.HistoryPath != "" && !filepath.IsAbs(o.HistoryPath) {
			return errors.New("execution: optional memory history needs an absolute path")
		}
		return nil
	}
	if o.HistoryPath != "" {
		return errors.New("execution: cold memory history is only available for simulated memory accounts")
	}
	if !filepath.IsAbs(o.StorePath) || !filepath.IsAbs(o.SenderLeaseDir) || !adapterBound(o.Adapter) {
		return errors.New("execution: shared execution needs absolute store/lease paths and one pointer-owned adapter")
	}
	return nil
}

// adapterBound validates the adapter at construction without reflection: it must be set, must not be a
// nil pointer of one of the adapter types this package builds, and must be comparable (borrowers are matched
// by adapter identity, see Same).
func adapterBound(a ExecutionAdapter) (ok bool) {
	switch v := a.(type) {
	case nil:
		return false
	case *PaperAdapter:
		if v == nil {
			return false
		}
	case *BanexgAdapter:
		if v == nil {
			return false
		}
	}
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	return a == a
}

func (o SharedExecutionOptions) Same(other SharedExecutionOptions) bool {
	return o.Memory == other.Memory && filepath.Clean(o.HistoryPath) == filepath.Clean(other.HistoryPath) && filepath.Clean(o.StorePath) == filepath.Clean(other.StorePath) && filepath.Clean(o.SenderLeaseDir) == filepath.Clean(other.SenderLeaseDir) && o.Adapter == other.Adapter && o.AuthoritativeSnapshot == other.AuthoritativeSnapshot && o.TakeoverStrategy == other.TakeoverStrategy
}

// SharedAccount is owned by Process. Its keeper is independent of Runtime
// borrowers, so releasing the final Runtime does not invalidate the executor.
type SharedAccount struct {
	mu                   sync.Mutex
	ctx                  context.Context
	cancel               context.CancelFunc
	owner                *AccountHandle
	store                *Store
	env                  *LedgerEnv // the market ports of the ledger (FX, calendars, marks); the store reads through it
	executor             *OwnerExecutor
	opts                 SharedExecutionOptions
	ready                bool
	policyCancellationID string // only set while the serialized cancellation is executing
	closed               bool
	closeErr             error
	reportCancel         context.CancelFunc
	reportDone           chan struct{}
	reportErrors         chan error
	reportShutdownErr    error
	failureFreezeMu      sync.Mutex
	listeners            map[uint64]func()
	listenerSerial       uint64
	markets              map[string]accountMarket
	policyEvidenceCache  map[StrategyID]policyFillCache
	guard                *SubmitGuard
	haltMu               sync.Mutex        // orders the stored halted state of the guard against its reset (order_halt.go)
	settle               settleTracker     // settlement event delivery record (settle_remote.go)
	quotes               pendingQuoteState // in-process quote bookkeeping of pending execution (pending_registry.go)
}

func NewSharedAccount(owner *AccountHandle, opts SharedExecutionOptions) (*SharedAccount, error) {
	if owner == nil {
		return nil, ErrOwnerToken
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	var store *Store
	var err error
	if opts.Memory {
		store, err = NewMemoryStoreWithHistory(owner.Token().Key, opts.HistoryPath)
	} else {
		store, err = OpenStoreWithLeaseDir(opts.StorePath, owner.Token().Key, opts.SenderLeaseDir)
	}
	if err != nil {
		return nil, err
	}
	env := NewLedgerEnv()
	env.SetFX(opts.FX)
	store.UseEnv(env)
	if opts.Calendars != nil {
		env.SetCalendars(opts.Calendars)
		if paper, ok := opts.Adapter.(*PaperAdapter); ok && paper != nil {
			paper.SetCalendars(opts.Calendars)
		}
	}
	if err := store.BindInstruments(opts.Instruments...); err != nil {
		_ = store.Close()
		return nil, err
	}
	if binder, ok := opts.Adapter.(interface{ BindStore(*Store) error }); ok {
		if err := binder.BindStore(store); err != nil {
			_ = store.Close()
			return nil, err
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	guard := NewSubmitGuard(opts.SubmitGuard)
	account := &SharedAccount{ctx: ctx, cancel: cancel, owner: owner, store: store, env: env, guard: guard, executor: &OwnerExecutor{Handle: owner, Token: owner.Token(), Store: store, Adapter: opts.Adapter, Guard: guard}, opts: opts}
	// the halted state of the order-rate guard is stored: a restart keeps the account halted until it is reset
	if err := account.bindOrderHalt(); err != nil {
		cancel()
		_ = store.Close()
		return nil, err
	}
	return account, nil
}

// ledgerEnv is the account's market ports; an account built without NewSharedAccount uses its store's.
func (s *SharedAccount) ledgerEnv() *LedgerEnv {
	if s.env != nil {
		return s.env
	}
	return s.store.Env()
}

func (s *SharedAccount) Matches(opts SharedExecutionOptions) bool { return s.opts.Same(opts) }

// Borrowers share the same service/executor but retain independent admission.
type SharedAccountBorrow struct {
	mu       sync.Mutex
	service  *SharedAccount
	released bool
	ctx      context.Context
	cancel   context.CancelFunc
}

var ErrSharedCheckpoint = errors.New("execution: shared account checkpoint changed; rebuild combined targets")

func (b *SharedAccountBorrow) LatestPlan(ctx context.Context) (Plan, error) {
	var result Plan
	err := b.use(func(s *SharedAccount) error { var err error; result, err = s.store.LatestPlan(ctx); return err })
	return result, err
}

func (s *SharedAccount) Borrow() *SharedAccountBorrow {
	ctx, cancel := context.WithCancel(s.ctx)
	return &SharedAccountBorrow{service: s, ctx: ctx, cancel: cancel}
}
func (b *SharedAccountBorrow) Service() *SharedAccount { return b.service }
func (b *SharedAccountBorrow) Stop() {
	if b != nil && b.cancel != nil {
		b.cancel()
	}
}
func (b *SharedAccountBorrow) Release() { b.Stop(); b.mu.Lock(); b.released = true; b.mu.Unlock() }
func (b *SharedAccountBorrow) use(call func(*SharedAccount) error) error {
	if b == nil || b.service == nil {
		return ErrReleased
	}
	b.mu.Lock()
	released := b.released
	b.mu.Unlock()
	if released || b.ctx.Err() != nil {
		return ErrReleased
	}
	s := b.service
	s.mu.Lock()
	defer s.mu.Unlock()
	if b.ctx.Err() != nil {
		return ErrReleased
	}
	if s.closed {
		return ErrOwnerStopped
	}
	return call(s)
}

func (b *SharedAccountBorrow) Snapshot(ctx context.Context) (AccountSnapshot, error) {
	var result AccountSnapshot
	err := b.use(func(s *SharedAccount) error {
		return s.owner.DoLocal(s.owner.Token(), func(ownerCtx context.Context) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var err error
			result, err = s.store.Snapshot(ownerCtx)
			return err
		})
	})
	return result, err
}

// AtSnapshot runs a small, synchronous boundary change while the account owner
// holds the same serialized revision that produced the snapshot. The callback
// must not perform I/O, invoke account methods, or wait on execution work.
func (b *SharedAccountBorrow) AtSnapshot(ctx context.Context, change func(AccountSnapshot) error) error {
	if change == nil {
		return errors.New("execution: snapshot boundary needs a callback")
	}
	return b.use(func(s *SharedAccount) error {
		return s.owner.DoLocal(s.owner.Token(), func(ownerCtx context.Context) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			snapshot, err := s.store.Snapshot(ownerCtx)
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			return change(snapshot)
		})
	})
}

// CashEvent is explicit funding/allocation, never an inferred strategy deposit.
func (b *SharedAccountBorrow) CashEvent(event CashEvent) error {
	_, err := b.CashEventApplied(event)
	return err
}

func (b *SharedAccountBorrow) CashEventApplied(event CashEvent) (bool, error) {
	var applied bool
	err := b.use(func(s *SharedAccount) error {
		return s.owner.DoLocal(s.owner.Token(), func(ctx context.Context) error {
			var err error
			applied, err = s.store.ApplyCashEvent(ctx, event)
			return err
		})
	})
	if err == nil && applied {
		b.service.notifyCommitted()
	}
	return applied, err
}

func (b *SharedAccountBorrow) StrategyTotals(ctx context.Context, strategy StrategyID) (StrategyTotals, error) {
	var result StrategyTotals
	err := b.use(func(s *SharedAccount) error {
		var err error
		result, err = s.store.StrategyTotals(ctx, strategy)
		return err
	})
	return result, err
}

// Reconcile checks open-order identity in addition to cash and positions. Any
// unmatched/manual order persists a risk freeze before returning. A failed or
// incomplete snapshot never publishes ready and never clears a prior freeze.
func (b *SharedAccountBorrow) Reconcile(id string, nowMS int64) error {
	return b.reconcile(id, nowMS, nil)
}

func (b *SharedAccountBorrow) reconcile(id string, nowMS int64, finality *string) error {
	adopted := false
	err := b.use(func(s *SharedAccount) error {
		s.ready = false
		return s.owner.DoLocal(s.owner.Token(), func(ownerCtx context.Context) error {
			ownerCtx, done := joinedOperationContext(ownerCtx, b.ctx)
			defer done()
			if !s.opts.AuthoritativeSnapshot {
				return errors.New("execution: complete open/conditional order snapshot capability is unproven")
			}
			ctx, cancel := context.WithTimeout(ownerCtx, 15*time.Second)
			defer cancel()
			if err := s.store.requireNoAccountPolicyCancellation(ctx, ""); err != nil {
				return err
			}
			venue, err := s.opts.Adapter.Snapshot(ctx)
			if err != nil {
				return err
			}
			local, err := s.store.Snapshot(ctx)
			if err != nil {
				return err
			}
			known := make(map[string]bool)
			// Orders whose cancel/outcome is still unresolved are locally owned: a
			// matching venue open order is not a manual order and must not freeze.
			// They are not required to be present (the cancel may have landed), and
			// the uncertain-order guard keeps ordinary submission blocked.
			uncertain := make(map[string]bool)
			for _, o := range local.Orders {
				if o.State == OrderAcknowledged || o.State == OrderPartial {
					known[o.ExchangeID] = true
				} else if (o.State == OrderCancelPending || o.State == OrderUnknown) && o.ExchangeID != "" {
					uncertain[o.ExchangeID] = true
				}
			}
			seen := make(map[string]bool)
			for _, o := range venue.OpenOrders {
				if !o.Found || !o.Authoritative || !o.Complete || o.Canceled || o.Receipt.ExchangeID == "" || !(known[o.Receipt.ExchangeID] || uncertain[o.Receipt.ExchangeID]) || seen[o.Receipt.ExchangeID] {
					freezeErr := s.freezeFailure(context.Background(), id+"/unmatched-order", nowMS)
					return errors.Join(errors.New("execution: unmatched or incomplete venue open order freezes shared account"), freezeErr)
				}
				seen[o.Receipt.ExchangeID] = true
			}
			for exID := range known {
				if !seen[exID] {
					return fmt.Errorf("%w: order %s", ErrReconciliationOrderAbsent, exID)
				}
			}
			if finality != nil {
				*finality = "ok"
				for _, order := range local.Orders {
					if order.State != OrderPrepared && !terminalOrder(string(order.State)) {
						*finality = "unconfirmed"
						break
					}
				}
			}
			cash, err := dnum.NewFromString(venue.Cash)
			if err != nil {
				return err
			}
			if s.opts.TakeoverStrategy != "" && takeoverSnapshotMatches(local, cash, venue.Positions) {
				records, err := s.store.AutoTakeoverExternal(ctx, s.opts.TakeoverStrategy, nowMS)
				if err != nil {
					return err
				}
				adopted = len(records) > 0
			}
			if _, err := s.store.ExplainVenueSettlement(ctx, cash, venue.Positions, nowMS); err != nil {
				return err
			}
			// The prefix labels the caller, while the timestamp and full snapshot
			// identify its revision. Repeated startup prefixes never alias a new
			// authoritative snapshot; identical revisions remain idempotent.
			revision, _ := json.Marshal(struct {
				Cash      string
				Positions map[string]int64
				AtMS      int64
			}{cash.String(), venue.Positions, nowMS})
			snapshotID := fmt.Sprintf("%s/%x", id, sha256.Sum256(revision))
			_, err = s.store.Reconcile(ctx, AccountReconciliation{ID: snapshotID, AccountCash: cash, Positions: venue.Positions, Buckets: venue.Buckets, AtMS: nowMS})
			if err == nil {
				s.ready = true
			}
			return err
		})
	})
	if adopted {
		b.service.notifyCommitted()
	}
	return err
}

// RecoverPersisted refreshes all transmitted durable orders before startup
// reconciliation. It never resends Prepared or uncertain orders and preserves
// frozen attribution/highwater dedup while admitting no new trading. Stable
// bounded pages include terminal history for offline fills/fees. Missing or
// incomplete historical queries fail startup rather than assuming finality.
func (b *SharedAccountBorrow) RecoverPersisted(ctx context.Context) error {
	return b.use(func(s *SharedAccount) error {
		s.ready = false
		operationCtx, cancel := joinedOperationContext(b.ctx, ctx)
		defer cancel()
		for after := ""; ; {
			ids, err := s.store.recoveryOrdersAfter(operationCtx, after)
			if err != nil {
				return err
			}
			if len(ids) == 0 {
				return nil
			}
			for _, id := range ids {
				if err := s.executorFor(operationCtx).Recover(id); err != nil {
					return fmt.Errorf("execution: startup recover %s: %w", id, err)
				}
			}
			after = ids[len(ids)-1]
		}
	})
}

func (b *SharedAccountBorrow) Submit(plan Plan, order OrderIntent, nowMS int64) error {
	return b.use(func(s *SharedAccount) error {
		if !s.ready {
			return errors.New("execution: shared account is not reconciled")
		}
		return s.executorFor(b.ctx).SubmitEligible(plan, order, s.sendTime(nowMS))
	})
}

// PrepareRebalance uses the same durable coordinator as TS requests. Internal
// crossing and real residual allocations are committed before any network send.
func (b *SharedAccountBorrow) PrepareRebalance(request CombinedRebalance) (PreparedRebalance, error) {
	var result PreparedRebalance
	err := b.use(func(s *SharedAccount) error {
		if !s.ready {
			return errors.New("execution: shared account is not reconciled")
		}
		var err error
		result, err = s.prepareRebalance(request, b.ctx, nil)
		return err
	})
	return result, err
}

// Account sequence belongs to this shared service, whereas incoming portfolio
// sequences belong to individual strategies. Persisted plan IDs reuse their
// sequence on retry so request-hash validation still detects changed contents.
func (s *SharedAccount) prepareRebalance(request CombinedRebalance, operationCtx context.Context, checkpoint *StrategyCheckpoint) (PreparedRebalance, error) {
	var checkpoints []StrategyCheckpoint
	if checkpoint != nil {
		checkpoints = []StrategyCheckpoint{*checkpoint}
	}
	return s.prepareRebalanceWithCheckpoints(request, operationCtx, checkpoints)
}

func (s *SharedAccount) prepareRebalanceWithCheckpoints(request CombinedRebalance, operationCtx context.Context, checkpoints []StrategyCheckpoint) (PreparedRebalance, error) {
	prepare := func(request CombinedRebalance) (PreparedRebalance, error) {
		executor := s.executorFor(operationCtx)
		if len(checkpoints) > 0 {
			return executor.PrepareRebalanceWithCheckpoints(request, checkpoints)
		}
		return executor.PrepareRebalance(request)
	}
	var risk PortfolioRisk
	var validUntil int64
	riskErr := s.owner.DoLocal(s.owner.Token(), func(ctx context.Context) error {
		var err error
		ctx, cancel := joinedOperationContext(ctx, operationCtx)
		defer cancel()
		risk, validUntil, err = s.accountRisk(ctx, &request)
		return err
	})
	if riskErr != nil {
		return PreparedRebalance{}, riskErr
	}
	request.Risk = risk
	for index := range request.Requests {
		request.Requests[index].Quote.ValidUntilMS = min(request.Requests[index].Quote.ValidUntilMS, validUntil)
	}
	plan, err := s.store.Plan(context.Background(), request.PlanID)
	if err == nil {
		request.Sequence = plan.Sequence
	} else if errors.Is(err, sql.ErrNoRows) {
		latest, readErr := s.store.LatestPlanSequence(context.Background())
		if readErr != nil {
			return PreparedRebalance{}, readErr
		}
		if latest == math.MaxInt64 {
			return PreparedRebalance{}, errors.New("execution: account plan sequence exhausted")
		}
		request.Sequence = latest + 1
	} else {
		return PreparedRebalance{}, err
	}
	// Other strategy pending definitions remain in the combined membership.
	// Runtime trigger state is retained by Store; stable definitions are carried
	// without replacing their original IDs or visibility conditions.
	latestPlan, latestErr := s.store.LatestPlan(context.Background())
	if latestErr != nil && !errors.Is(latestErr, sql.ErrNoRows) {
		return PreparedRebalance{}, latestErr
	}
	if err == nil {
		request.CarryIntents = plan.CarriedIntents
		request.CarryTargets = plan.CarriedTargets
		for index := range request.Requests {
			r := &request.Requests[index]
			if len(r.IntentConstraints) == 0 {
				for _, constraint := range plan.ContributorConstraints {
					if constraint.Instrument == r.Instrument.ID {
						r.IntentConstraints = append(r.IntentConstraints, constraint)
					}
				}
			}
		}
		return prepare(request)
	}
	// A touched instrument may contain another strategy's still-pending target.
	// Preserve its contributor definition; plan membership alone cannot prevent
	// a replacement delta from losing its limit or renewing its expiry.
	confirmed, readErr := s.store.Snapshot(operationCtx)
	if readErr != nil {
		return PreparedRebalance{}, readErr
	}
	projectedLots, _, readErr := confirmedExposure(confirmed)
	if readErr != nil {
		return PreparedRebalance{}, readErr
	}
	for index := range request.Requests {
		r := &request.Requests[index]
		for _, target := range r.Targets {
			projected := int64(0)
			for _, lot := range projectedLots {
				if lot.Strategy == target.Strategy && lot.ID == target.Lot && lot.Instrument.ID == r.Instrument.ID {
					projected = lot.SignedSteps
				}
			}
			// Settled inherited quantities have no new execution delta. Carrying
			// a canceled reservation's old placement permission would resurrect
			// its sole-owner admission after a contributor transition.
			if target.SignedSteps == projected {
				continue
			}
			carried := false
			for _, old := range latestPlan.Targets {
				if old.Strategy == target.Strategy && old.Lot == target.Lot && old.Instrument == r.Instrument.ID && old.SignedSteps == target.SignedSteps {
					carried = true
					break
				}
			}
			if !carried {
				continue
			}
			for _, original := range latestPlan.Intents {
				if original.Strategy != target.Strategy || original.Lot != target.Lot || original.Instrument != r.Instrument.ID {
					continue
				}
				explicit := false
				for _, existing := range r.IntentConstraints {
					if existing.Strategy == original.Strategy && existing.Lot == original.Lot && existing.Side == original.Side && existing.Kind == original.Kind {
						explicit = true
						break
					}
				}
				if explicit {
					continue
				}
				current, readErr := s.store.Intent(context.Background(), original.ID)
				if readErr != nil {
					return PreparedRebalance{}, readErr
				}
				if current.State == Filled {
					continue
				}
				current.ReservedSteps = 0
				if current.Conditions.ExpiresAtMS == 0 || latestPlan.ExpiresMS < current.Conditions.ExpiresAtMS {
					current.Conditions.ExpiresAtMS = latestPlan.ExpiresMS
				}
				r.IntentConstraints = append(r.IntentConstraints, current)
			}
		}
	}
	seen := make(map[VirtualIntentID]bool)
	for _, intent := range request.CarryIntents {
		seen[intent.ID] = true
	}
	for _, intent := range latestPlan.Intents {
		current, readErr := s.store.Intent(context.Background(), intent.ID)
		if readErr != nil {
			return PreparedRebalance{}, readErr
		}
		intent = current
		if !seen[intent.ID] && intent.State != Filled && intent.State != Canceled && intent.State != Expired {
			request.CarryIntents = append(request.CarryIntents, intent)
		}
	}
	requested := make(map[string]bool)
	for _, r := range request.Requests {
		requested[r.Instrument.ID] = true
	}
	request.CarryTargets = nil
	snapshot, err := s.store.Snapshot(operationCtx)
	if err != nil {
		return PreparedRebalance{}, err
	}
	latestPlan.Targets, err = s.retainedPlanTargets(operationCtx, latestPlan, snapshot)
	if err != nil {
		return PreparedRebalance{}, err
	}

	for _, target := range latestPlan.Targets {
		if !requested[target.Instrument] {
			request.CarryTargets = append(request.CarryTargets, target)
		}
	}
	return prepare(request)
}

func (b *SharedAccountBorrow) Send(id string, nowMS int64) error {
	return b.use(func(s *SharedAccount) error {
		if !s.ready {
			return errors.New("execution: shared account is not reconciled")
		}
		return s.executorFor(b.ctx).Send(id, s.sendTime(nowMS))
	})
}

// Rebalance sends in the coordinator's decrease-first order. Each increase
// remains protected by its persisted RequiresFilled check; an asynchronous
// decrease returns an error rather than bypassing the dependency.
func (b *SharedAccountBorrow) Rebalance(request CombinedRebalance, nowMS int64) error {
	return b.use(func(s *SharedAccount) error {
		return s.rebalance(request, nowMS, b.ctx)
	})
}

func (s *SharedAccount) executorFor(ctx context.Context) *OwnerExecutor {
	executor := *s.executor
	executor.Context = ctx
	return &executor
}

func (s *SharedAccount) rebalance(request CombinedRebalance, nowMS int64, ctx context.Context) error {
	if !s.ready {
		return errors.New("execution: shared account is not reconciled")
	}
	prepared, err := s.prepareRebalance(request, ctx, nil)
	if err != nil {
		return err
	}
	return s.sendPreparedRebalance(prepared, nowMS, ctx)
}

func (s *SharedAccount) sendPreparedRebalance(prepared PreparedRebalance, nowMS int64, ctx context.Context) (sendErr error) {
	if err := s.store.requireNoAccountPolicyCancellation(ctx, s.policyCancellationID); err != nil {
		return err
	}
	// Orders the venue refused end the pending entries/exits that planned them (pending_refusal.go), also when a
	// later order of the plan fails.
	var refused []refusedOrder
	defer func() {
		if len(refused) == 0 {
			return
		}
		if err := s.endRefusedPending(ctx, refused, s.sendTime(max(nowMS, prepared.Plan.DecisionMS))); err != nil {
			sendErr = errors.Join(sendErr, err)
		}
	}()
	for _, id := range prepared.OrderIDs {
		order, err := s.store.Order(context.Background(), id)
		if err != nil {
			return err
		}
		if order.State == OrderUnknown || order.State == OrderSending || order.State == OrderCancelPending || order.State == OrderRejected || order.State == OrderCanceled {
			return fmt.Errorf("execution: rebalance order %s requires recovery or replacement: %s", id, order.State)
		}
		if order.State != OrderPrepared {
			continue
		}
		dependsOnRefused := false
		for _, prerequisite := range order.Intent.RequiresFilled {
			for _, r := range refused {
				dependsOnRefused = dependsOnRefused || r.order.Intent.ID == prerequisite
			}
		}
		if dependsOnRefused {
			// the decrease leg this order follows was refused: the order can never be sent
			if err := s.executorFor(ctx).Cancel(id, s.sendTime(max(nowMS, prepared.Plan.DecisionMS))); err != nil {
				return err
			}
			continue
		}
		if err := s.executorFor(ctx).Send(id, s.sendTime(max(nowMS, prepared.Plan.DecisionMS))); err != nil {
			var halted *RejectedError
			if errors.As(err, &halted) && halted.Code == RejectOrderHalted {
				// the order-rate guard tripped on this order: it is never sent, the entry/exit that planned it ends
				// with a typed rejection instead of being planned again (the guard says so, loudly)
				if cancelErr := s.executorFor(ctx).Cancel(id, s.sendTime(max(nowMS, prepared.Plan.DecisionMS))); cancelErr != nil {
					return errors.Join(err, cancelErr)
				}
				if unsent, readErr := s.store.Order(context.Background(), id); readErr == nil {
					refused = append(refused, refusedOrder{order: unsent, code: RejectOrderHalted})
				}
				continue
			}
			return err
		}
		if sent, err := s.store.Order(context.Background(), id); err == nil && sent.State == OrderRejected {
			refused = append(refused, refusedOrder{order: sent, code: s.store.orderRefusalCode(ctx, sent)})
		}
	}
	return nil
}
func (b *SharedAccountBorrow) Cancel(id string, nowMS int64) error {
	return b.use(func(s *SharedAccount) error { return s.executorFor(b.ctx).Cancel(id, nowMS) })
}
func (b *SharedAccountBorrow) Recover(id string) error {
	return b.use(func(s *SharedAccount) error { s.ready = false; return s.executorFor(b.ctx).Recover(id) })
}
func (b *SharedAccountBorrow) ApplyTrade(report FillReport) error {
	return b.use(func(s *SharedAccount) error { return s.executorFor(b.ctx).ApplyTrade(report) })
}

// ProjectionEvents returns committed state only. Callbacks run outside owner
// admission and must deduplicate the stable event ID across crash replay.
func (b *SharedAccountBorrow) ProjectionEvents(ctx context.Context, name string, limit int) ([]CommittedEvent, error) {
	var result []CommittedEvent
	err := b.use(func(s *SharedAccount) error {
		cursor, err := s.store.ProjectionCursor(ctx, name)
		if err != nil {
			return err
		}
		result, err = s.store.EventsAfter(ctx, cursor, limit)
		return err
	})
	return result, err
}

func (b *SharedAccountBorrow) AdvanceProjection(ctx context.Context, name string, through int64) error {
	return b.use(func(s *SharedAccount) error { return s.store.AdvanceProjection(ctx, name, through) })
}

// Close follows Process account-owner Stop/Join. Adapters with a Close method
// are closed once here, after admitted network/report work has joined.
func (s *SharedAccount) Close() error {
	s.cancel()
	s.mu.Lock()
	if s.reportCancel != nil {
		s.reportCancel()
	}
	done := s.reportDone
	s.mu.Unlock()
	if done != nil {
		<-done
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return s.closeErr
	}
	s.closed = true
	s.ready = false
	var adapterErr error
	if closer, ok := s.opts.Adapter.(interface{ Close() error }); ok {
		adapterErr = closer.Close()
	}
	s.owner.Release()
	s.closeErr = errors.Join(s.reportShutdownErr, adapterErr, s.store.Close())
	return s.closeErr
}
