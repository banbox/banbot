package account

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
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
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
	Adapter               ledger.ExecutionAdapter
	AuthoritativeSnapshot bool
	TakeoverStrategy      ledger.StrategyID
	// FX values cash and positions in currencies other than the account's settlement domain (its base
	// currency). An account without it only admits instruments settled in the settlement domain.
	FX ledger.FXRates
	// Instruments are the rule-derived descriptors the account trades. They are bound to the store
	// (Store.BindInstruments) before the adapter is, so a durable paper venue can replay rule-bound orders.
	Instruments []ledger.Instrument
	// Calendars resolves the trading calendars the account counts the settlement date of a bond trade by
	// (the accrued interest is counted to it). Required for a bond settling on T+N: without it such a fill
	// is refused with ErrCalendarUnknown. Set on the store and on a simulated venue alike.
	Calendars ledger.CalendarSource
	// SubmitGuard is the submit policy of the account: throttle retry bounds and the order-rate guard (zero = defaults).
	SubmitGuard SubmitGuardConfig
	// EntryGate is the startup state of the operator entry gate (entry_gate.go): false closes it (stored before the
	// first order is planned), true opens an earlier closure, nil keeps the stored state.
	EntryGate *bool
	// LateFeeCap bounds the sum of the allowances for order fees not stated yet (late_fees.go) as a fraction of
	// the account's cash; zero is DefaultLateFeeCap, negative allows none.
	LateFeeCap float64
	// Timing is the report worker cadence (zero fields = defaults); not part of the borrower identity.
	Timing ExecutionTiming
	// Lease fences the sends of a live bot's account (lease.go); nil applies none.
	Lease *botlease.Guard `json:"-"`
}

func (o SharedExecutionOptions) Validate() error {
	if o.TakeoverStrategy != "" && !ledger.CanonicalID(string(o.TakeoverStrategy)) {
		return errors.New("execution: invalid takeover strategy")
	}
	if o.Memory {
		if _, simulated := AsSimulated(o.Adapter); !simulated || o.StorePath != "" || o.SenderLeaseDir != "" {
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
	if !filepath.IsAbs(o.StorePath) || !filepath.IsAbs(o.SenderLeaseDir) || !AdapterBound(o.Adapter) {
		return errors.New("execution: shared execution needs absolute store/lease paths and one pointer-owned adapter")
	}
	return nil
}

// adapterBound validates the adapter at construction without reflection: it must be set, must not be a
// nil pointer of one of the adapter types this package builds, and must be comparable (borrowers are matched
// by adapter identity, see Same).
func AdapterBound(a ledger.ExecutionAdapter) (ok bool) {
	switch v := a.(type) {
	case nil:
		return false
	case boundAdapter:
		if !v.Bound() {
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
	Mu                   sync.Mutex      `json:"-"`
	Ctx                  context.Context `json:"-"`
	cancel               context.CancelFunc
	Owner                *AccountHandle         `json:"-"`
	AccountStore         *storepkg.Store        `json:"-"`
	env                  *ledger.LedgerEnv      // the market ports of the ledger (FX, calendars, marks); the store reads through it
	Executor             *OwnerExecutor         `json:"-"`
	Opts                 SharedExecutionOptions `json:"-"`
	Ready                bool                   `json:"-"`
	replayPending        bool                   // replay: see SetReplay
	heldExits            map[string]bool        // instruments with an open held-exit condition
	PolicyCancellationID string                 `json:"-"` // only set while the serialized cancellation is executing
	closed               bool
	closeErr             error
	reportCancel         context.CancelFunc
	ReportDone           chan struct{} `json:"-"`
	reportErrors         chan error
	reportJournal        *lifecycle.Journal
	ReportShutdownErr    error `json:"-"`
	failureFreezeMu      sync.Mutex
	listeners            map[uint64]func()
	listenerSerial       uint64
	Markets              map[string]AccountMarket `json:"-"`
	policyEvidenceCache  map[ledger.StrategyID]policyFillCache
	Guard                *SubmitGuard      `json:"-"`
	haltMu               sync.Mutex        // orders the stored halted state of the guard against its reset (order_halt.go)
	gateMu               sync.Mutex        // orders the stored operator entry gate (entry_gate.go)
	settle               settleTracker     // settlement event delivery record (settle_remote.go)
	quotes               pendingQuoteState // in-process quote bookkeeping of pending execution (pending_registry.go)
	cycleMu              sync.Mutex        // guards cycle (reconcile_cycle.go)
	cycle                chan struct{}     // open while the report worker runs a reconciliation cycle
	cycleWasReady        bool              // the account was ready when that cycle began
	exchangeReads        exchangeReads     // throttle of the dashboard's reads of the exchange (exchange_data.go)
	uncountedWarnedMS    atomic.Int64      // last warning about an entry without a lift count (warnUncountedEntry)
	stickyHeld           atomic.Bool       // a reconciliation left the account frozen behind a sticky cause
}

func NewSharedAccount(owner *AccountHandle, opts SharedExecutionOptions) (*SharedAccount, error) {
	if owner == nil {
		return nil, ErrOwnerToken
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	var store *storepkg.Store
	var err error
	if opts.Memory {
		store, err = storepkg.NewMemoryStoreWithHistory(owner.Token().Key, opts.HistoryPath)
	} else {
		store, err = storepkg.OpenStoreWithLeaseDir(opts.StorePath, owner.Token().Key, opts.SenderLeaseDir)
	}
	if err != nil {
		return nil, err
	}
	env := ledger.NewLedgerEnv()
	env.SetFX(opts.FX)
	store.UseEnv(env)
	if opts.Calendars != nil {
		env.SetCalendars(opts.Calendars)
		if paper, ok := AsSimulated(opts.Adapter); ok {
			paper.SetCalendars(opts.Calendars)
		}
	}
	if err := store.BindInstruments(opts.Instruments...); err != nil {
		_ = store.Close()
		return nil, err
	}
	if binder, ok := opts.Adapter.(interface{ BindStore(*storepkg.Store) error }); ok {
		if err := binder.BindStore(store); err != nil {
			_ = store.Close()
			return nil, err
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := store.CheckUnitMultipliers(ctx, opts.Instruments); err != nil {
		cancel()
		_ = store.Close()
		if errors.Is(err, storepkg.ErrContractSizeUnits) {
			err = fmt.Errorf("%w (store %s)", err, opts.StorePath)
		}
		return nil, err
	}
	guard := NewSubmitGuard(opts.SubmitGuard)
	guard.Clock = opts.Timing.Clock
	account := &SharedAccount{Ctx: ctx, cancel: cancel, Owner: owner, AccountStore: store, env: env, Guard: guard, Executor: &OwnerExecutor{Handle: owner, Token: owner.Token(), Store: store, Adapter: opts.Adapter, Guard: guard, Gate: &gateCache{}, Lease: opts.Lease, Leases: &strategyLeases{}}, Opts: opts}
	// the halted state of the order-rate guard is stored: a restart keeps the account halted until it is reset
	if err := account.BindOrderHalt(ctx); err != nil {
		cancel()
		_ = store.Close()
		return nil, err
	}
	if pruned, err := store.PruneAtOpen(ctx); err != nil {
		cancel()
		_ = store.Close()
		return nil, err
	} else if pruned > 0 {
		log.Info("execution: pruned superseded plans", zap.Int("plans", pruned))
	}
	if err := account.Executor.Leases.load(ctx, store); err != nil {
		cancel()
		_ = store.Close()
		return nil, err
	}
	if err := account.Executor.Gate.load(ctx, store); err != nil {
		cancel()
		_ = store.Close()
		return nil, err
	}
	if opts.EntryGate != nil {
		if _, err := account.SetEntryGate(ctx, !*opts.EntryGate, "config", "entry_gate.allow_open"); err != nil {
			cancel()
			_ = store.Close()
			return nil, err
		}
	}
	return account, nil
}

// ledgerEnv is the account's market ports; an account built without NewSharedAccount uses its store's.
func (s *SharedAccount) ledgerEnv() *ledger.LedgerEnv {
	if s.env != nil {
		return s.env
	}
	return s.AccountStore.Env()
}

func (s *SharedAccount) Matches(opts SharedExecutionOptions) bool { return s.Opts.Same(opts) }

// Borrowers share the same service/executor but retain independent admission.
type SharedAccountBorrow struct {
	mu       sync.Mutex
	service  *SharedAccount
	released bool
	Ctx      context.Context `json:"-"`
	cancel   context.CancelFunc
}

var ErrSharedCheckpoint = errors.New("execution: shared account checkpoint changed; rebuild combined targets")

func (b *SharedAccountBorrow) LatestPlan(ctx context.Context) (ledger.Plan, error) {
	var result ledger.Plan
	err := b.Use(func(s *SharedAccount) error { var err error; result, err = s.AccountStore.LatestPlan(ctx); return err })
	return result, err
}

func (s *SharedAccount) Borrow() *SharedAccountBorrow {
	ctx, cancel := context.WithCancel(s.Ctx)
	return &SharedAccountBorrow{service: s, Ctx: ctx, cancel: cancel}
}

func (b *SharedAccountBorrow) Service() *SharedAccount { return b.service }

func (b *SharedAccountBorrow) Stop() {
	if b != nil && b.cancel != nil {
		b.cancel()
	}
}

func (b *SharedAccountBorrow) Release() { b.Stop(); b.mu.Lock(); b.released = true; b.mu.Unlock() }

func (b *SharedAccountBorrow) Use(call func(*SharedAccount) error) error {
	if b == nil || b.service == nil {
		return ErrReleased
	}
	b.mu.Lock()
	released := b.released
	b.mu.Unlock()
	if released || b.Ctx.Err() != nil {
		return ErrReleased
	}
	s := b.service
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if b.Ctx.Err() != nil {
		return ErrReleased
	}
	if s.closed {
		return ErrOwnerStopped
	}
	return call(s)
}

func (b *SharedAccountBorrow) Snapshot(ctx context.Context) (ledger.AccountSnapshot, error) {
	var result ledger.AccountSnapshot
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var err error
			result, err = s.AccountStore.Snapshot(ownerCtx)
			return err
		})
	})
	return result, err
}

// AtSnapshot runs a small, synchronous boundary change while the account owner
// holds the same serialized revision that produced the snapshot. The callback
// must not perform I/O, invoke account methods, or wait on execution work.
func (b *SharedAccountBorrow) AtSnapshot(ctx context.Context, change func(ledger.AccountSnapshot) error) error {
	if change == nil {
		return errors.New("execution: snapshot boundary needs a callback")
	}
	return b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			snapshot, err := s.AccountStore.Snapshot(ownerCtx)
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
func (b *SharedAccountBorrow) CashEvent(event ledger.CashEvent) error {
	_, err := b.CashEventApplied(event)
	return err
}

func (b *SharedAccountBorrow) CashEventApplied(event ledger.CashEvent) (bool, error) {
	var applied bool
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ctx context.Context) error {
			var err error
			applied, err = s.AccountStore.ApplyCashEvent(ctx, event)
			return err
		})
	})
	if err == nil && applied {
		b.service.NotifyCommitted()
	}
	return applied, err
}

func (b *SharedAccountBorrow) StrategyTotals(ctx context.Context, strategy ledger.StrategyID) (storepkg.StrategyTotals, error) {
	var result storepkg.StrategyTotals
	err := b.Use(func(s *SharedAccount) error {
		var err error
		result, err = s.AccountStore.StrategyTotals(ctx, strategy)
		return err
	})
	return result, err
}

// Reconcile checks open-order identity in addition to cash and positions. Any
// unmatched/manual order persists a risk freeze before returning. A failed or
// incomplete snapshot never publishes ready and never clears a prior freeze.
// It is the routine reconciliation: it succeeds but leaves the account frozen
// and unready while a sticky freeze cause is active (store.FreezeSticky).
func (b *SharedAccountBorrow) Reconcile(id string, nowMS int64) error {
	return b.reconcile(id, nowMS, nil, false)
}

// liftSticky marks an explicit reconciliation (start-up, operator unfreeze).
func (b *SharedAccountBorrow) reconcile(id string, nowMS int64, finality *string, liftSticky bool) error {
	adopted := false
	err := b.Use(func(s *SharedAccount) error {
		s.Ready = false
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			ownerCtx, done := JoinedOperationContext(ownerCtx, b.Ctx)
			defer done()
			if !s.Opts.AuthoritativeSnapshot {
				return errors.New("execution: complete open/conditional order snapshot capability is unproven")
			}
			ctx, cancel := context.WithTimeout(ownerCtx, 15*time.Second)
			defer cancel()
			if err := s.AccountStore.RequireNoAccountPolicyCancellation(ctx, ""); err != nil {
				return err
			}
			venue, err := s.Opts.Adapter.Snapshot(ctx)
			if err != nil {
				return err
			}
			local, err := s.AccountStore.Snapshot(ctx)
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
				if o.State == ledger.OrderAcknowledged || o.State == ledger.OrderPartial {
					known[o.ExchangeID] = true
				} else if (o.State == ledger.OrderCancelPending || o.State == ledger.OrderUnknown) && o.ExchangeID != "" {
					uncertain[o.ExchangeID] = true
				}
			}
			seen := make(map[string]bool)
			for _, o := range venue.OpenOrders {
				if !o.Found || !o.Authoritative || !o.Complete || o.Canceled || o.Receipt.ExchangeID == "" || !(known[o.Receipt.ExchangeID] || uncertain[o.Receipt.ExchangeID]) || seen[o.Receipt.ExchangeID] {
					freezeErr := s.FreezeFailure(detachedPersist(ctx), id+"/unmatched-order", nowMS)
					return errors.Join(fmt.Errorf("execution: unmatched or incomplete venue open order %s freezes shared account", o.Receipt.ExchangeID), freezeErr)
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
					if order.State != ledger.OrderPrepared && !storepkg.TerminalOrder(string(order.State)) {
						*finality = "unconfirmed"
						break
					}
				}
			}
			cash, err := dnum.NewFromString(venue.Cash)
			if err != nil {
				return err
			}
			if !cash.Equal(local.AccountSettledCash) {
				restated, err := s.restateRounding(ctx, cash, nowMS)
				if err != nil {
					return err
				}
				if restated {
					if local, err = s.AccountStore.Snapshot(ctx); err != nil {
						return err
					}
				}
			}
			if s.Opts.TakeoverStrategy != "" && takeoverSnapshotMatches(local, cash, venue.Positions) {
				records, err := s.AccountStore.AutoTakeoverExternal(ctx, s.Opts.TakeoverStrategy, nowMS)
				if err != nil {
					return err
				}
				adopted = len(records) > 0
			}
			if _, err := s.AccountStore.ExplainVenueSettlement(ctx, cash, venue.Positions, nowMS); err != nil {
				return err
			}
			// The prefix labels the caller, while the timestamp and full snapshot
			// identify its revision. Repeated startup prefixes never alias a new
			// authoritative snapshot; identical revisions remain idempotent.
			revision, _ := json.Marshal(struct {
				Cash       string
				Positions  map[string]int64
				AtMS       int64
				LiftSticky bool `json:",omitempty"`
			}{cash.String(), venue.Positions, nowMS, liftSticky})
			snapshotID := fmt.Sprintf("%s/%x", id, sha256.Sum256(revision))
			record := storepkg.AccountReconciliation{ID: snapshotID, AccountCash: cash, Positions: venue.Positions, Buckets: venue.Buckets, AtMS: nowMS, LiftSticky: liftSticky}
			fees, limit, err := s.lateFeeAllowance(ctx, cash)
			if err != nil {
				return err
			}
			if fees.Allowance.IsPositive() {
				record.FeeAllowance = &fees.Allowance
			}
			ledgerCash, err := s.AccountStore.Snapshot(ctx)
			if err != nil {
				return err
			}
			_, err = s.AccountStore.Reconcile(ctx, record)
			s.reportLateFees(fees, limit, ledgerCash.AccountSettledCash.Sub(cash), err == nil)
			if err != nil {
				return err
			}
			return s.publishReconciled(ctx)
		})
	})
	if adopted {
		b.service.NotifyCommitted()
	}
	return err
}

// restateRounding books a cash difference that is only rounding: of unrounded funding on a simulated account
// (Store.RestatePaperRounding), or of the venue's own per-fill arithmetic on a real one (Store.RestateVenueRounding).
func (s *SharedAccount) restateRounding(ctx context.Context, venueCash dnum.Dec, nowMS int64) (bool, error) {
	if _, simulated := AsSimulated(s.Opts.Adapter); simulated {
		return s.AccountStore.RestatePaperRounding(ctx, venueCash, nowMS)
	}
	booked, err := s.AccountStore.RestateVenueRounding(ctx, venueCash, nowMS)
	if booked {
		log.Info("execution: booked the venue's rounding of settled cash", zap.String("venue_cash", venueCash.String()))
	}
	return booked, err
}

// RecoverPersisted refreshes all transmitted durable orders before startup
// reconciliation. It never resends Prepared or uncertain orders and preserves
// frozen attribution/highwater dedup while admitting no new trading. Stable
// bounded pages include terminal history for offline fills/fees. Missing or
// incomplete historical queries fail startup rather than assuming finality.
func (b *SharedAccountBorrow) RecoverPersisted(ctx context.Context) error {
	return b.Use(func(s *SharedAccount) error {
		s.Ready = false
		operationCtx, cancel := JoinedOperationContext(b.Ctx, ctx)
		defer cancel()
		for after := ""; ; {
			ids, err := s.AccountStore.RecoveryOrdersAfter(operationCtx, after)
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

func (b *SharedAccountBorrow) Submit(plan ledger.Plan, order ledger.OrderIntent, nowMS int64) error {
	return b.Use(func(s *SharedAccount) error {
		if !s.Ready {
			return errors.New("execution: shared account is not reconciled")
		}
		return s.executorFor(b.Ctx).SubmitEligible(plan, order, s.sendTime(nowMS))
	})
}

// PrepareRebalance uses the same durable coordinator as TS requests. Internal
// crossing and real residual allocations are committed before any network send.
func (b *SharedAccountBorrow) PrepareRebalance(request ledger.CombinedRebalance) (PreparedRebalance, error) {
	var result PreparedRebalance
	err := b.Use(func(s *SharedAccount) error {
		if !s.Ready {
			return errors.New("execution: shared account is not reconciled")
		}
		var err error
		result, err = s.prepareRebalance(request, b.Ctx, nil)
		return err
	})
	return result, err
}

// Account sequence belongs to this shared service, whereas incoming portfolio
// sequences belong to individual strategies. Persisted plan IDs reuse their
// sequence on retry so request-hash validation still detects changed contents.
func (s *SharedAccount) prepareRebalance(request ledger.CombinedRebalance, operationCtx context.Context, checkpoint *storepkg.StrategyCheckpoint) (PreparedRebalance, error) {
	var checkpoints []storepkg.StrategyCheckpoint
	if checkpoint != nil {
		checkpoints = []storepkg.StrategyCheckpoint{*checkpoint}
	}
	return s.prepareRebalanceWithCheckpoints(request, operationCtx, checkpoints)
}

func (s *SharedAccount) prepareRebalanceWithCheckpoints(request ledger.CombinedRebalance, operationCtx context.Context, checkpoints []storepkg.StrategyCheckpoint) (PreparedRebalance, error) {
	return s.prepareRebalanceRecords(request, operationCtx, checkpoints, false)
}

// prepareRebalanceUnlessUnchanged is prepareRebalanceWithCheckpoints for an autonomous tick (see OwnerExecutor.PrepareUnlessUnchanged).
func (s *SharedAccount) prepareRebalanceUnlessUnchanged(request ledger.CombinedRebalance, operationCtx context.Context, checkpoints []storepkg.StrategyCheckpoint) (PreparedRebalance, error) {
	return s.prepareRebalanceRecords(request, operationCtx, checkpoints, true)
}

func (s *SharedAccount) prepareRebalanceRecords(request ledger.CombinedRebalance, operationCtx context.Context, checkpoints []storepkg.StrategyCheckpoint, unlessUnchanged bool) (PreparedRebalance, error) {
	risk, validUntil, riskErr := s.rebalanceRisk(operationCtx, &request)
	if riskErr != nil {
		return PreparedRebalance{}, riskErr
	}
	request.Risk = risk
	for index := range request.Requests {
		request.Requests[index].Quote.ValidUntilMS = min(request.Requests[index].Quote.ValidUntilMS, validUntil)
	}
	plan, err := s.AccountStore.Plan(operationCtx, request.PlanID)
	if err == nil {
		request.Sequence = plan.Sequence
	} else if errors.Is(err, sql.ErrNoRows) {
		latest, readErr := s.AccountStore.LatestPlanSequence(operationCtx)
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
	latestPlan, latestErr := s.AccountStore.LatestPlan(operationCtx)
	if latestErr != nil && !errors.Is(latestErr, sql.ErrNoRows) {
		return PreparedRebalance{}, latestErr
	}
	if err == nil {
		carryKnownPlan(&request, plan)
		return s.executeRebalancePrepare(operationCtx, request, checkpoints, false)
	}
	if err := s.carryContributorConstraints(operationCtx, &request, latestPlan); err != nil {
		return PreparedRebalance{}, err
	}
	if err := s.carryLatestPlan(operationCtx, &request, latestPlan); err != nil {
		return PreparedRebalance{}, err
	}
	return s.executeRebalancePrepare(operationCtx, request, checkpoints, unlessUnchanged)
}

// rebalanceRisk reads the portfolio risk and the quote validity horizon under the owner's local lane.
func (s *SharedAccount) rebalanceRisk(operationCtx context.Context, request *ledger.CombinedRebalance) (ledger.PortfolioRisk, int64, error) {
	var risk ledger.PortfolioRisk
	var validUntil int64
	err := s.Owner.DoLocal(s.Owner.Token(), func(ctx context.Context) error {
		var err error
		ctx, cancel := JoinedOperationContext(ctx, operationCtx)
		defer cancel()
		risk, validUntil, err = s.accountRisk(ctx, request)
		return err
	})
	return risk, validUntil, err
}

func (s *SharedAccount) executeRebalancePrepare(operationCtx context.Context, request ledger.CombinedRebalance, checkpoints []storepkg.StrategyCheckpoint, unlessUnchanged bool) (PreparedRebalance, error) {
	executor := s.executorFor(operationCtx)
	if unlessUnchanged {
		return executor.PrepareUnlessUnchanged(request, checkpoints)
	}
	if len(checkpoints) > 0 {
		return executor.PrepareRebalanceWithCheckpoints(request, checkpoints)
	}
	return executor.PrepareRebalance(request)
}

// carryKnownPlan re-prepares an already stored plan: its carried definitions and per-instrument constraints
// are reused as stored.
func carryKnownPlan(request *ledger.CombinedRebalance, plan ledger.Plan) {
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
}

// carryContributorConstraints preserves, for a new plan, the contributor definitions of other strategies'
// still-pending targets on the touched instruments. Plan membership alone cannot prevent a replacement delta
// from losing its limit or renewing its expiry.
func (s *SharedAccount) carryContributorConstraints(operationCtx context.Context, request *ledger.CombinedRebalance, latestPlan ledger.Plan) error {
	confirmed, readErr := s.AccountStore.Snapshot(operationCtx)
	if readErr != nil {
		return readErr
	}
	projectedLots, _, readErr := ledger.ConfirmedExposure(confirmed)
	if readErr != nil {
		return readErr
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
			if target.SignedSteps == projected || !planCarriedTarget(latestPlan, target, r.Instrument.ID) {
				continue
			}
			if err := s.carryTargetIntents(operationCtx, r, latestPlan, target); err != nil {
				return err
			}
		}
	}
	return nil
}

func planCarriedTarget(latestPlan ledger.Plan, target ledger.ExecutableTarget, instrument string) bool {
	for _, old := range latestPlan.Targets {
		if old.Strategy == target.Strategy && old.Lot == target.Lot && old.Instrument == instrument && old.SignedSteps == target.SignedSteps {
			return true
		}
	}
	return false
}

func (s *SharedAccount) carryTargetIntents(operationCtx context.Context, r *ledger.InstrumentRebalance, latestPlan ledger.Plan, target ledger.ExecutableTarget) error {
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
		current, readErr := s.AccountStore.Intent(operationCtx, original.ID)
		if readErr != nil {
			return readErr
		}
		if current.State == ledger.Filled {
			continue
		}
		current.ReservedSteps = 0
		if current.Conditions.ExpiresAtMS == 0 || latestPlan.ExpiresMS < current.Conditions.ExpiresAtMS {
			current.Conditions.ExpiresAtMS = latestPlan.ExpiresMS
		}
		r.IntentConstraints = append(r.IntentConstraints, current)
	}
	return nil
}

// carryLatestPlan carries the latest plan's still-open intents and its retained targets of instruments this
// request does not touch.
func (s *SharedAccount) carryLatestPlan(operationCtx context.Context, request *ledger.CombinedRebalance, latestPlan ledger.Plan) error {
	seen := make(map[ledger.VirtualIntentID]bool)
	for _, intent := range request.CarryIntents {
		seen[intent.ID] = true
	}
	for _, intent := range latestPlan.Intents {
		current, readErr := s.AccountStore.Intent(operationCtx, intent.ID)
		if readErr != nil {
			return readErr
		}
		intent = current
		if !seen[intent.ID] && intent.State != ledger.Filled && intent.State != ledger.Canceled && intent.State != ledger.Expired {
			request.CarryIntents = append(request.CarryIntents, intent)
		}
	}
	requested := make(map[string]bool)
	for _, r := range request.Requests {
		requested[r.Instrument.ID] = true
	}
	request.CarryTargets = nil
	snapshot, err := s.AccountStore.Snapshot(operationCtx)
	if err != nil {
		return err
	}
	retained, err := s.RetainedPlanTargets(operationCtx, latestPlan, snapshot)
	if err != nil {
		return err
	}
	for _, target := range retained {
		if !requested[target.Instrument] {
			request.CarryTargets = append(request.CarryTargets, target)
		}
	}
	return nil
}

func (b *SharedAccountBorrow) Send(id string, nowMS int64) error {
	return b.Use(func(s *SharedAccount) error {
		if !s.Ready {
			return errors.New("execution: shared account is not reconciled")
		}
		return s.executorFor(b.Ctx).Send(id, s.sendTime(nowMS))
	})
}

// Rebalance sends in the coordinator's decrease-first order. Each increase
// remains protected by its persisted RequiresFilled check; an asynchronous
// decrease returns an error rather than bypassing the dependency.
func (b *SharedAccountBorrow) Rebalance(request ledger.CombinedRebalance, nowMS int64) error {
	return b.Use(func(s *SharedAccount) error {
		return s.rebalance(request, nowMS, b.Ctx)
	})
}

func (s *SharedAccount) executorFor(ctx context.Context) *OwnerExecutor {
	executor := *s.Executor
	executor.Context = ctx
	// the request of a limit order cancelled on the exchange ends with it; planning it again would undo the cancel
	executor.VenueCanceled = func(ctx context.Context, order ledger.StoredOrder) error {
		if order.Intent.Conditional != nil {
			return s.noteNativeExitCanceled(ctx, order)
		}
		if !order.Intent.Limit.IsPositive() {
			return nil
		}
		return s.endRefusedPending(ctx, []refusedOrder{{order: order, code: RejectVenueCanceled}}, s.Opts.Timing.WithDefaults().Clock.NowMS())
	}
	return &executor
}

func (s *SharedAccount) rebalance(request ledger.CombinedRebalance, nowMS int64, ctx context.Context) error {
	if !s.Ready {
		return errors.New("execution: shared account is not reconciled")
	}
	prepared, err := s.prepareRebalance(request, ctx, nil)
	if err != nil {
		return err
	}
	return s.sendPreparedRebalance(prepared, nowMS, ctx)
}

func (s *SharedAccount) sendPreparedRebalance(prepared PreparedRebalance, nowMS int64, ctx context.Context) (sendErr error) {
	if err := s.AccountStore.RequireNoAccountPolicyCancellation(ctx, s.PolicyCancellationID); err != nil {
		return err
	}
	// the outcome of an order already sent is read even when ctx ends meanwhile: a refusal must not be missed
	settled := detachedPersist(ctx)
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
		order, err := s.AccountStore.Order(ctx, id)
		if err != nil {
			return err
		}
		if order.State == ledger.OrderUnknown || order.State == ledger.OrderSending || order.State == ledger.OrderCancelPending || order.State == ledger.OrderRejected || order.State == ledger.OrderCanceled {
			return fmt.Errorf("execution: rebalance order %s requires recovery or replacement: %s", id, order.State)
		}
		if order.State != ledger.OrderPrepared {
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
			var halted *ledger.RejectedError
			if errors.As(err, &halted) && (halted.Code == RejectOrderHalted || halted.Code == RejectEntriesClosed) {
				// the lease of the bot ran out (lease.go), or the order-rate guard tripped on this order: it is never sent, the entry/exit that planned it ends
				// with a typed rejection instead of being planned again (the guard says so, loudly)
				if cancelErr := s.executorFor(ctx).Cancel(id, s.sendTime(max(nowMS, prepared.Plan.DecisionMS))); cancelErr != nil {
					return errors.Join(err, cancelErr)
				}
				if unsent, readErr := s.AccountStore.Order(settled, id); readErr == nil {
					refused = append(refused, refusedOrder{order: unsent, code: halted.Code})
				}
				continue
			}
			return err
		}
		if sent, err := s.AccountStore.Order(settled, id); err == nil && sent.State == ledger.OrderRejected {
			refused = append(refused, refusedOrder{order: sent, code: s.AccountStore.OrderRefusalCode(ctx, sent)})
		}
	}
	return nil
}

func (b *SharedAccountBorrow) Cancel(id string, nowMS int64) error {
	return b.Use(func(s *SharedAccount) error { return s.executorFor(b.Ctx).Cancel(id, nowMS) })
}

func (b *SharedAccountBorrow) Recover(id string) error {
	return b.Use(func(s *SharedAccount) error { s.Ready = false; return s.executorFor(b.Ctx).Recover(id) })
}

// ApplyTrades applies the trades of one owner step as a group commit (OwnerExecutor.ApplyTrades).
func (b *SharedAccountBorrow) ApplyTrades(reports []ledger.FillReport) error {
	return b.Use(func(s *SharedAccount) error { return s.executorFor(b.Ctx).ApplyTrades(reports) })
}

func (b *SharedAccountBorrow) ApplyTrade(report ledger.FillReport) error {
	return b.Use(func(s *SharedAccount) error { return s.executorFor(b.Ctx).ApplyTrade(report) })
}

// ProjectionEvents returns committed state only. Callbacks run outside owner
// admission and must deduplicate the stable event ID across crash replay.
func (b *SharedAccountBorrow) ProjectionEvents(ctx context.Context, name string, limit int) ([]storepkg.CommittedEvent, error) {
	var result []storepkg.CommittedEvent
	err := b.Use(func(s *SharedAccount) error {
		cursor, err := s.AccountStore.ProjectionCursor(ctx, name)
		if err != nil {
			return err
		}
		result, err = s.AccountStore.EventsAfter(ctx, cursor, limit)
		return err
	})
	return result, err
}

func (b *SharedAccountBorrow) AdvanceProjection(ctx context.Context, name string, through int64) error {
	return b.Use(func(s *SharedAccount) error { return s.AccountStore.AdvanceProjection(ctx, name, through) })
}

// Close follows Process account-owner Stop/Join. Adapters with a Close method
// are closed once here, after admitted network/report work has joined.
func (s *SharedAccount) Close() error {
	s.cancel()
	s.Mu.Lock()
	if s.reportCancel != nil {
		s.reportCancel()
	}
	done := s.ReportDone
	s.Mu.Unlock()
	if done != nil {
		<-done
	}
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if s.closed {
		return s.closeErr
	}
	s.closed = true
	s.Ready = false
	var adapterErr error
	if closer, ok := s.Opts.Adapter.(interface{ Close() error }); ok {
		adapterErr = closer.Close()
	}
	s.Owner.Release()
	s.closeErr = errors.Join(s.ReportShutdownErr, adapterErr, s.AccountStore.Close())
	return s.closeErr
}
