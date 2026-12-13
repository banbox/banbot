package biz

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/banbox/banbot/strat/engine"
	"go.uber.org/zap"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/utils"
)

type SharedStrategyBinding struct {
	ID               execution.StrategyID
	StakeNAVFraction dnum.Dec
	MaxNotional      dnum.Dec
}

// SharedOrderBridgeConfig fixes strategy attribution and instrument units.
// Quote must return an actually visible bid/ask, not an OHLC future range.
type SharedOrderBridgeConfig struct {
	OrderPolicy       execution.OrderPolicy
	DefaultLimitPrice func(context.Context, string, execution.OrderSide, int) (float64, error)
	Version           string
	Instruments       map[string]execution.Instrument
	Strategies        map[string]SharedStrategyBinding
	Risk              execution.PortfolioRisk
	Quote             func(string, int64) (execution.VisibleQuote, error)
	QuoteContext      func(context.Context, string, int64) (execution.VisibleQuote, error)
	IntentTTLMS       int64
}

func (c *SharedOrderBridgeConfig) Validate() error {
	if c == nil || c.Version == "" || len(c.Instruments) == 0 || len(c.Strategies) == 0 || c.Quote == nil && c.QuoteContext == nil || c.IntentTTLMS <= 0 {
		return errors.New("biz: incomplete shared legacy bridge declaration")
	}
	if err := c.OrderPolicy.Validate(); err != nil {
		return err
	}
	seen := map[execution.StrategyID]bool{}
	for name, b := range c.Strategies {
		if name == "" || b.ID == "" || seen[b.ID] || !b.MaxNotional.IsPositive() || b.StakeNAVFraction.IsNegative() || b.StakeNAVFraction.GreaterThan(dnum.NewFromInt(1)) {
			return errors.New("biz: invalid shared strategy attribution/budget")
		}
		seen[b.ID] = true
		if cap, ok := c.Risk.StrategyGrossLimits[b.ID]; !ok || !cap.IsPositive() {
			return errors.New("biz: shared legacy strategy risk policy missing")
		}
	}
	seenInstruments := map[string]bool{}
	for symbol, i := range c.Instruments {
		if symbol == "" {
			return errors.New("biz: empty shared instrument symbol")
		}
		if err := i.Validate(); err != nil {
			return err
		}
		if seenInstruments[i.ID] {
			return errors.New("biz: duplicate shared instrument identity")
		}
		seenInstruments[i.ID] = true
	}
	return nil
}

type sharedTSOrder struct {
	execution.PendingOrder
	ID               int64
	StrategyName     string
	Symbol           string
	SID              int32
	TimeFrame        string
	Request          strat.EnterReq
	SourceTaskID     int64
	SourceEntrySteps *int64 `json:",omitempty"`
	SourceInfo       map[string]any
	SourceExit       *ormo.ExOrder
	SourceLotFees    dnum.Dec
	CreatedMS        int64
	InitPrice        float64
	ExitTag          string
	FeedExpiry       bool
	CreatedFeedBar   int64
	// Ladder is the take-profit ladder progress (ts_ladder.go); nil until the first protection build.
	Ladder *tpLadder `json:",omitempty"`
}
type sharedTSCheckpoint struct {
	Version        string
	Serial         int64
	StorageVersion int                       `json:",omitempty"`
	ActiveOrders   []string                  `json:",omitempty"`
	Orders         map[string]*sharedTSOrder `json:",omitempty"`
	Feeds          map[string]sharedFeedProgress
	Admission      sharedEntryAdmission
	Commands       map[string]sharedTSCommand        `json:",omitempty"`
	Accepted       []execution.StrategyAcceptedEvent `json:"-"`
	store          *execution.Store
	ctx            context.Context
	pendingOrders  map[sharedPendingKey]execution.PendingOrder
	carriedPending map[sharedPendingKey]execution.PendingDefinition
}

type sharedPendingKey struct {
	Strategy execution.StrategyID
	Lot      execution.VirtualLotID
}

type sharedTSCommand struct {
	Hash   string
	Orders []int64
}

var errSharedCommandReplay = errors.New("biz: shared command already accepted")

func sharedCommand(state *sharedTSCheckpoint, id string, request any) (sharedTSCommand, error) {
	if id == "" {
		return sharedTSCommand{}, nil
	}
	body, err := commandBody(request)
	if err != nil {
		return sharedTSCommand{}, err
	}
	hash := sha256.Sum256([]byte(body))
	command := sharedTSCommand{Hash: hex.EncodeToString(hash[:])}
	previous, found, err := state.loadCommand(id)
	if err != nil {
		return command, err
	}
	if found {
		if previous.Hash != command.Hash {
			return command, errors.New("biz: command ID reused with different content")
		}
		return previous, errSharedCommandReplay
	}
	if state.Commands == nil {
		state.Commands = map[string]sharedTSCommand{}
	}
	return command, nil
}

type sharedEntryAdmission struct {
	BarMS         int64
	SimulOpen     int
	Strategies    map[string]int
	AccountLimits *sharedEntryLimits
	PolicyLimits  map[string]sharedEntryLimits
}

type sharedEntryLimits struct {
	MaxOpen  int
	MaxSimul int
}

var errSharedEntryRejected = errors.New("biz: shared entry rejected by admission")

type sharedFeedProgress struct {
	EndMS int64
	Bars  int64
}

type sharedJobIdentity struct{ Strategy, Symbol, TimeFrame string }

func sharedFeedKey(sid int32, tf string) string { return fmt.Sprintf("%d/%s", sid, tf) }

// sharedProtectionSpecsForOrder is the protection set of a bridge order. With a take-profit ladder the take-profit
// is the active rung of the order's tpLadder, resolved against the lot's real fill price once it is known.
func sharedProtectionSpecsForOrder(od *sharedTSOrder, fillPrice float64) []execution.PositionProtection {
	if od == nil {
		return nil
	}
	specs := protectionSpecs(od.Request)
	if len(od.Request.TakeProfits) == 0 {
		return specs
	}
	if !od.ensureLadder().Resolved && od.Ladder.resolve(fillPrice) {
		od.Ladder.Resolved = true
	}
	if od.Ladder.Resolved && od.Ladder.Remaining > 1e-9 && od.Ladder.Index < len(od.Ladder.Rungs) {
		for i := range specs {
			if specs[i].Kind == execution.TakeProfitProtection {
				specs[i] = od.Ladder.tpSpec()
			}
		}
	}
	return specs
}

func (od *sharedTSOrder) ensureLadder() *tpLadder {
	if od.Ladder == nil {
		od.Ladder = &tpLadder{Raw: slices.Clone(od.Request.TakeProfits), Remaining: 1, Short: od.Request.Short}
	}
	return od.Ladder
}

// activeRung is the take-profit rung the order is waiting on; false when it has no ladder or the ladder is done.
func (od *sharedTSOrder) activeRung() (strat.TakeProfitTarget, bool) {
	rungs, index := od.Request.TakeProfits, 0
	if od.Ladder != nil {
		index = od.Ladder.Index
		if od.Ladder.Resolved {
			rungs = od.Ladder.Rungs
		}
	}
	if index < 0 || index >= len(rungs) {
		return strat.TakeProfitTarget{}, false
	}
	return rungs[index], true
}

// SharedOrderMgr is the BACKTEST order manager of time-series strategies that
// trade through a SharedAccount (mixed factor + time-series replay). It
// implements the existing request facade without a Local/LiveOrderMgr network
// path; all fills and cash remain in SharedAccount. Live and dry-run accounts
// never build it: they use HubOrderMgr (runtime.Options rejects a
// SharedOrderBridge outside backtest mode).
type SharedOrderMgr struct {
	mu                sync.Mutex
	deps              *RuntimeDeps
	account           *execution.SharedAccountBorrow
	config            *SharedOrderBridgeConfig
	callback          FnOdCb
	jobs              map[sharedJobIdentity]*strat.StratJob
	projecting        bool
	projectionPending bool
	lastError         error
	settleOnce        sync.Once
	settle            *execution.SettleHost
	rolls             *rollBook // roll state machine, records in memory (roll_state.go)
	rollOnce          sync.Once
}

func NewSharedOrderMgr(deps *RuntimeDeps, account *execution.SharedAccountBorrow, config *SharedOrderBridgeConfig, callback FnOdCb) (*SharedOrderMgr, error) {
	if account == nil || deps.Orders == nil || deps.Clock == nil {
		return nil, errors.New("biz: shared manager requires bound account, order projection and clock")
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	manager := &SharedOrderMgr{deps: deps, account: account, config: config, callback: callback, jobs: map[sharedJobIdentity]*strat.StratJob{}}
	if policy, active, err := timeSeriesLossStop(deps); err != nil {
		return nil, err
	} else if active {
		if err = account.SetLossStopPolicy(account.Context(), policy); err != nil {
			return nil, err
		}
	}
	if err := account.WithState(func(s *execution.SharedAccount) error {
		state, err := loadSharedCheckpoint(s.Store(), account.Context(), config.Version)
		if err != nil {
			return err
		}
		if len(state.Orders) == 0 {
			return nil
		}
		definitions, err := manager.pendingDefinitions(&state)
		if err != nil {
			return err
		}
		feeds := make(map[execution.PendingFeedID]execution.PendingFeedProgress, len(state.Feeds))
		for id, progress := range state.Feeds {
			feeds[execution.PendingFeedID(id)] = execution.PendingFeedProgress{EndMS: progress.EndMS, Bars: progress.Bars}
		}
		legacy := make(map[sharedPendingKey]*sharedTSOrder, len(state.Orders))
		for _, old := range state.Orders {
			legacy[sharedPendingKey{old.Strategy, old.Lot}] = old
		}
		var bindings []execution.LegacyPendingFeedBinding
		for n := range definitions {
			order := &definitions[n].Order
			old := legacy[sharedPendingKey{order.Strategy, order.Lot}]
			if old == nil || !old.FeedExpiry || old.Request.StopBars <= 0 || order.EntryFeedExpiry != nil {
				continue
			}
			if old.CreatedFeedBar < 0 || old.CreatedFeedBar > math.MaxInt64-int64(old.Request.StopBars) {
				return errors.New("biz: invalid legacy entry feed deadline")
			}
			bindings = append(bindings, execution.LegacyPendingFeedBinding{Strategy: order.Strategy, Lot: order.Lot,
				Expiry: execution.PendingFeedExpiry{Feed: execution.PendingFeedID(sharedFeedKey(old.SID, old.TimeFrame)), ExpiresAtBar: old.CreatedFeedBar + int64(old.Request.StopBars)}})
		}
		return s.SeedPendingBookWithFeeds(account.Context(), definitions, feeds, bindings)
	}); err != nil {
		return nil, err
	}
	return manager, nil
}

// BindJobs restores projections into configured jobs without trading or replaying
// historical callbacks. Subsequent real Trader callbacks use this same facade.
func (m *SharedOrderMgr) BindJobs(jobs []*strat.StratJob) error {
	pending := map[sharedJobIdentity]*strat.StratJob{}
	for _, job := range jobs {
		if job == nil || job.Strat == nil || job.Ins == nil {
			return errors.New("biz: invalid shared legacy job")
		}
		binding, ok := m.config.Strategies[job.Strat.Name]
		if !ok || binding.ID == "" {
			return errors.New("biz: legacy job strategy not declared")
		}
		key := sharedJobIdentity{job.Strat.Name, job.Ins.Symbol, job.TimeFrame}
		if job.TimeFrame == "" || pending[key] != nil {
			return errors.New("biz: duplicate or incomplete shared legacy job identity")
		}
		pending[key] = job
	}
	m.mu.Lock()
	for key, job := range pending {
		m.jobs[key] = job
	}
	m.mu.Unlock()
	return m.project(true)
}

func initSharedOrderMgr(deps *RuntimeDeps, callback FnOdCb) {
	manager, err := NewSharedOrderMgr(deps, deps.SharedExecution, deps.SharedOrderBridge, callback)
	if err != nil {
		panic(err)
	}
	if existing := deps.Trading.OrderManager(deps.DefaultAccount); existing != nil {
		if k, ok := existing.(kindedMgr); !ok || k.accountKind() != AccountShared {
			panic("biz: legacy manager must stop before shared cutover")
		}
		return
	}
	if err := manager.project(true); err != nil {
		panic(err)
	}
	deps.Trading.SetOrderManager(deps.DefaultAccount, manager)
	if deps.Strategies != nil {
		deps.Strategies.AddAdjEventSub(manager.observeAdjEvent)
	}
	deps.Orders.SetSoftwareEditListener(func(od *ormo.InOutOrder, action string) { manager.EditOrder(od, action) })
	unsubscribe, err := deps.SharedExecution.SubscribeCommitted(func() {
		if deps.Callbacks != nil {
			if !deps.Callbacks.EnterCallback() {
				return
			}
			defer deps.Callbacks.LeaveCallback()
		}
		if err := manager.project(false); err != nil {
			manager.failClosed(err, "private-projection")
		}
	})
	if err != nil {
		panic(err)
	}
	if lifecycle, ok := deps.Callbacks.(data.LifecycleRegistrar); ok {
		lifecycle.OnClose(unsubscribe)
	}
}
func sharedBridgeError(err error) *errs.Error {
	if err == nil {
		return nil
	}
	return errs.New(core.ErrBadConfig, err)
}
func sharedOrderKey(strategy execution.StrategyID, id int64) string {
	return fmt.Sprintf("%s/%d", strategy, id)
}

func (m *SharedOrderMgr) mutate(change func(*execution.SharedAccount, *sharedTSCheckpoint, execution.AccountSnapshot, int64, int64) error) error {
	return m.account.WithState(func(s *execution.SharedAccount) error {
		now := m.deps.Clock.TimeMS()
		state, err := loadSharedCheckpoint(s.Store(), m.account.Context(), m.config.Version)
		if err != nil {
			return err
		}
		snapshot, err := s.Store().Snapshot(context.Background())
		if err != nil {
			return err
		}
		state.Serial++
		if err := change(s, &state, snapshot, now, state.Serial); err != nil {
			if errors.Is(err, errSharedCommandReplay) {
				return nil
			}
			return err
		}
		now = s.SendTime(now)
		snapshot, err = s.Store().Snapshot(context.Background())
		if err != nil {
			return err
		}
		request, err := m.coordinate(s, &state, snapshot, now)
		if err != nil {
			return err
		}
		checkpoint, err := splitSharedCheckpoint(state, snapshot)
		if err != nil {
			return err
		}
		if !s.Reconciled() {
			return errors.New("biz: shared account is not reconciled")
		}
		var updates []execution.StrategyRebalance
		for _, binding := range m.config.Strategies {
			update := execution.StrategyRebalance{Strategy: binding.ID, PlanID: request.PlanID, DecisionMS: request.DecisionMS, ExpiresMS: request.ExpiresMS, Mode: execution.StrategyTargetsPatch}
			for _, r := range request.Requests {
				owned := execution.InstrumentRebalance{Instrument: r.Instrument, Quote: r.Quote}
				for _, target := range r.Targets {
					if target.Strategy == binding.ID {
						owned.Targets = append(owned.Targets, target)
					}
				}
				for _, reservation := range r.ConditionalReservations {
					if reservation.Intent.Strategy == binding.ID {
						owned.ConditionalReservations = append(owned.ConditionalReservations, reservation)
					}
				}
				for _, intent := range r.IntentConstraints {
					if intent.Strategy == binding.ID {
						owned.IntentConstraints = append(owned.IntentConstraints, intent)
					}
				}
				if len(owned.Targets) > 0 {
					update.Requests = append(update.Requests, owned)
				}
			}
			updates = append(updates, update)
		}
		definitions, err := m.pendingDefinitions(&state)
		if err != nil {
			return err
		}
		pendingCheckpoint, err := execution.PendingBookCheckpoint(definitions)
		if err != nil {
			return err
		}
		prepared, err := s.PrepareStrategiesWithCheckpoints(updates, m.account.Context(), []execution.StrategyCheckpoint{checkpoint, pendingCheckpoint})
		if err != nil {
			return err
		}
		return s.SendPrepared(prepared, now, m.account.Context())
	})
}

func (m *SharedOrderMgr) quote(s *execution.SharedAccount, id string, now int64) (execution.VisibleQuote, error) {
	quote, err := s.ReadQuote(m.account.Context(), id, now)
	if err == nil {
		now = s.SendTime(now)
		if !quote.Bid.IsPositive() || quote.Ask.LessThan(quote.Bid) || quote.AtMS <= 0 || quote.AtMS > quote.ReceivedMS || quote.ReceivedMS > now || quote.ValidUntilMS <= now {
			return execution.VisibleQuote{}, errors.New("biz: execution quote is not visible at IO completion")
		}
	}
	return quote, err
}
func (m *SharedOrderMgr) contextFor(s *execution.SharedAccount, snapshot execution.AccountSnapshot, name string, instrument execution.Instrument, lot execution.VirtualLotID, intent execution.VirtualIntentID, now, bar int64) (IntentBridgeContext, error) {
	b, ok := m.config.Strategies[name]
	if !ok {
		return IntentBridgeContext{}, errors.New("biz: strategy is not declared for shared account")
	}
	quote, err := m.quote(s, instrument.ID, now)
	if err != nil {
		return IntentBridgeContext{}, err
	}
	now = s.SendTime(now)
	if !quote.Bid.IsPositive() || quote.Ask.LessThan(quote.Bid) || quote.ReceivedMS > now || quote.AtMS > quote.ReceivedMS || quote.ValidUntilMS <= now {
		return IntentBridgeContext{}, errors.New("biz: execution quote is not visible")
	}
	nav := snapshot.SyntheticStrategyCash[b.ID]
	for _, l := range snapshot.Lots {
		if l.Strategy == b.ID {
			q, err := m.quote(s, l.Instrument.ID, now)
			if err != nil {
				return IntentBridgeContext{}, err
			}
			now = s.SendTime(now)
			// EquityValue, as on the Hub path: for cash-settled instruments the
			// strategy cash has already paid the cost basis, so the lot adds its
			// market value; for perpetuals it equals the unrealized PnL.
			nav = nav.Add(l.EquityValue(q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2))))
		}
	}
	if quote.ValidUntilMS <= now {
		return IntentBridgeContext{}, errors.New("biz: execution quote expired during NAV collection")
	}
	return IntentBridgeContext{Account: s.AccountKey(), Strategy: b.ID, StrategyName: name, Lot: lot, Intent: intent, Instrument: instrument.ID, QuantityStep: instrument.QuantityStep, ContractSize: instrument.ContractSize, ReferencePrice: quote.Bid.Add(quote.Ask).Div(dnum.NewFromInt(2)), StrategyNAV: nav, StakeNAVFraction: b.StakeNAVFraction, MaxNotional: b.MaxNotional, NowMS: now, Bar: bar}, nil
}

func (m *SharedOrderMgr) EnterOrder(exs *orm.Instrument, tf string, req *strat.EnterReq) (*ormo.InOutOrder, *errs.Error) {
	return m.enterOrder(exs, tf, req, nil, false)
}

func (m *SharedOrderMgr) enterOrder(exs *orm.Instrument, tf string, req *strat.EnterReq, sourceInfo map[string]any, relay bool) (*ormo.InOutOrder, *errs.Error) {
	if exs == nil || req == nil {
		return nil, sharedBridgeError(errors.New("biz: missing shared entry symbol/request"))
	}
	if m.deps.Core != nil && m.deps.Core.IsReal() {
		defaults := makeRuntimeOrderConfig(m.deps, m.deps.DefaultAccount)
		if req.Leverage != 0 && req.Leverage != defaults.accountLeverage {
			return nil, sharedBridgeError(errors.New("biz: live execution does not support requested leverage changes"))
		}
	}
	instrument, ok := m.config.Instruments[exs.Symbol]
	if !ok {
		return nil, sharedBridgeError(errors.New("biz: undeclared shared instrument"))
	}
	if _, active, _ := timeSeriesLossStop(m.deps); active {
		status, err := m.account.LossStopStatus(m.account.Context(), m.deps.Clock.TimeMS())
		if err != nil {
			return nil, sharedBridgeError(err)
		}
		if err = applyLossStopPause(m.deps, status); err != nil {
			return nil, sharedBridgeError(err)
		}
	}
	e := &sharedEntry{exs: exs, tf: tf, req: req, sourceInfo: sourceInfo, relay: relay, instrument: instrument}
	err := m.mutate(func(s *execution.SharedAccount, state *sharedTSCheckpoint, snapshot execution.AccountSnapshot, now, serial int64) error {
		return m.recordEntry(e, s, state, snapshot, now, serial)
	})
	id := e.id
	if errors.Is(err, errSharedEntryRejected) {
		return nil, nil
	}
	if err != nil {
		return nil, sharedBridgeError(err)
	}
	if err := m.project(false); err != nil {
		return nil, sharedBridgeError(err)
	}
	orders, lock := m.deps.Orders.GetOpenODs(m.deps.DefaultAccount)
	lock.Lock()
	od := orders[id]
	lock.Unlock()
	if od == nil {
		// A reentrant or concurrent projection only schedules event delivery.
		// Publish this committed row now without replaying callbacks or advancing
		// their cursor; waiting for the active projection could deadlock its caller.
		if err := m.projectSnapshot(false, id); err != nil {
			return nil, sharedBridgeError(err)
		}
		lock.Lock()
		od = orders[id]
		lock.Unlock()
	}
	if od == nil {
		return nil, sharedBridgeError(errors.New("biz: committed shared entry projection missing"))
	}
	m.pruneClosedFacades()
	return od, nil
}

// sharedEntry carries one entry request through the stages of recordEntry (inside the account mutation):
// resolve and replay-check -> normalize -> admit -> price -> build the order record.
type sharedEntry struct {
	exs        *orm.Instrument
	tf         string
	req        *strat.EnterReq
	sourceInfo map[string]any
	relay      bool
	instrument execution.Instrument

	name         string
	binding      SharedStrategyBinding
	copy         strat.EnterReq
	defaults     runtimeOrderConfig
	defaultStyle bool
	commandKey   string
	command      sharedTSCommand
	id           int64
}

// recordEntry runs the stages of an entry against the checkpoint; errSharedCommandReplay answers a repeated
// command ID with the first order, errSharedEntryRejected refuses the entry without recording anything.
func (m *SharedOrderMgr) recordEntry(e *sharedEntry, s *execution.SharedAccount, state *sharedTSCheckpoint, snapshot execution.AccountSnapshot, now, serial int64) error {
	if err := m.resolveEntry(e, state); err != nil {
		return err
	}
	if err := m.normalizeEntry(e); err != nil {
		return err
	}
	allowed, err := m.allowEntry(state, snapshot, e.exs, e.tf, &e.copy)
	if err != nil {
		return err
	}
	if !allowed {
		return errSharedEntryRejected
	}
	e.id = serial
	lot := execution.VirtualLotID(fmt.Sprintf("legacy/%s/%d", e.binding.ID, e.id))
	q, err := m.quote(s, e.instrument.ID, now)
	if err != nil {
		return err
	}
	if err := m.priceEntry(e, s, q); err != nil {
		return err
	}
	c, err := m.contextFor(s, snapshot, e.name, e.instrument, lot, execution.VirtualIntentID(fmt.Sprintf("legacy-entry/%s/%d", e.binding.ID, e.id)), now, q.Bar)
	if err != nil {
		return err
	}
	bridge, err := BridgeEntryReq(c, &e.copy)
	if err != nil {
		return err
	}
	record := &sharedTSOrder{ID: e.id, StrategyName: e.name, PendingOrder: execution.PendingOrder{Strategy: e.binding.ID, Lot: lot, Entry: bridge.Intent, Protections: map[string]execution.EligibleIntent{}, ProtectionDone: map[string]bool{}}, Symbol: e.exs.Symbol, SID: e.exs.ID, TimeFrame: e.tf, Request: bridge.Original}
	state.Orders[sharedOrderKey(e.binding.ID, e.id)] = record
	if q.Bar == 0 && e.copy.StopBars > 0 {
		if err := s.BindPendingFeedExpiry(m.account.Context(), &record.PendingOrder, execution.PendingFeedID(sharedFeedKey(e.exs.ID, e.tf)), int64(e.copy.StopBars)); err != nil {
			return err
		}
	}
	record.CreatedMS, record.InitPrice = c.NowMS, q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2)).InexactFloat64()
	record.SourceInfo = map[string]any{}
	for key, value := range e.req.Infos {
		record.SourceInfo[key] = value
	}
	for key, value := range e.sourceInfo {
		record.SourceInfo[key] = value
	}
	if e.commandKey != "" {
		e.command.Orders = []int64{e.id}
		state.Commands[e.commandKey] = e.command
	}
	acceptedID := e.req.CommandID
	if acceptedID == "" {
		acceptedID = fmt.Sprintf("legacy-entry/%d", serial)
	}
	state.Accepted = append(state.Accepted, execution.StrategyAcceptedEvent{Strategy: e.binding.ID, Lot: lot, Kind: execution.EntryIntent, CommandID: acceptedID, AtMS: now})
	return nil
}

// resolveEntry binds the request to its strategy and replays a command ID already accepted.
func (m *SharedOrderMgr) resolveEntry(e *sharedEntry, state *sharedTSCheckpoint) error {
	e.name = e.req.StratName
	if e.name == "" && len(m.config.Strategies) == 1 {
		for n := range m.config.Strategies {
			e.name = n
		}
	}
	binding, ok := m.config.Strategies[e.name]
	if !ok {
		return errors.New("biz: ambiguous shared entry strategy")
	}
	e.binding = binding
	e.copy = *e.req
	e.copy.StratName = e.name
	if e.req.CommandID != "" {
		e.commandKey = string(binding.ID) + "/entry/" + e.req.CommandID
	}
	command, err := sharedCommand(state, e.commandKey, struct {
		Symbol, TimeFrame string
		Request           strat.EnterReq
		SourceInfo        map[string]any
	}{e.exs.Symbol, e.tf, e.copy, e.sourceInfo})
	e.command = command
	if errors.Is(err, errSharedCommandReplay) {
		e.id = command.Orders[0]
	}
	return err
}

// normalizeEntry applies the account's default order style and leverage.
func (m *SharedOrderMgr) normalizeEntry(e *sharedEntry) error {
	e.defaults = makeRuntimeOrderConfig(m.deps, m.deps.DefaultAccount)
	req := &e.copy
	if req.Limit > 0 && req.OrderType == core.OrderTypeEmpty {
		req.OrderType = core.OrderTypeLimit
	}
	e.defaultStyle = req.OrderType == core.OrderTypeEmpty && e.defaults.orderType != ""
	if e.defaultStyle {
		req.OrderType = slices.Index(core.OrderTypeEnums, e.defaults.orderType)
		if req.OrderType < core.OrderTypeEmpty || req.OrderType > core.OrderTypeLimitMaker {
			return errors.New("biz: unsupported configured shared order style")
		}
	}
	if req.Leverage == 0 {
		gate := entryGate{runtimeCfg: e.defaults}
		req.Leverage = gate.accountLeverage()
	}
	return nil
}

// priceEntry fills an omitted limit from the passive side (or the configured default) and rounds the entry
// prices. The limit is read inside the owner and after the command replay check so a retry retains the first
// committed limit and request identity.
func (m *SharedOrderMgr) priceEntry(e *sharedEntry, s *execution.SharedAccount, q execution.VisibleQuote) error {
	req := &e.copy
	if core.IsLimitOrder(req.OrderType) && (e.relay && (req.Stop == 0 || req.Limit == 0) || e.defaultStyle && req.Limit == 0) {
		price := q.Bid
		if req.Short {
			price = q.Ask
		}
		if !e.relay && m.config.DefaultLimitPrice != nil {
			side := execution.Buy
			if req.Short {
				side = execution.Sell
			}
			value, err := s.ReadLimitPrice(m.account.Context(), m.config.DefaultLimitPrice, e.instrument.ID, side, e.defaults.limitVolSecs)
			if err != nil {
				return err
			}
			if value <= 0 {
				return errors.New("biz: execution default limit price unavailable")
			}
			price = dnum.NewFromFloat(value)
		}
		req.Limit = price.InexactFloat64()
	}
	if !e.relay && req.Limit > 0 && req.StopBars == 0 {
		req.StopBars = e.defaults.stopEnterBars
	}
	roundEntryLimits(req, e.instrument.PriceTick)
	return nil
}

func (m *SharedOrderMgr) allowEntry(state *sharedTSCheckpoint, snapshot execution.AccountSnapshot, exs *orm.Instrument, tf string, req *strat.EnterReq) (bool, error) {
	m.mu.Lock()
	jobPolicies := timeSeriesJobPolicies(m.jobs, exs.Symbol, tf)
	m.mu.Unlock()
	return admitTimeSeriesEntry(m.deps, jobPolicies, state, snapshot, exs, tf, req)
}

func (m *SharedOrderMgr) ExitOpenOrders(pairs string, req *strat.ExitReq) ([]*ormo.InOutOrder, *errs.Error) {
	return m.exitOpenOrders(pairs, req, "")
}

func (m *SharedOrderMgr) exitOpenOrders(pairs string, req *strat.ExitReq, timeframe string) ([]*ormo.InOutOrder, *errs.Error) {
	req, err := m.validateExit(pairs, req)
	if err != nil {
		return nil, sharedBridgeError(err)
	}
	e := &sharedExit{pairs: pairs, tf: timeframe, req: req}
	if err := m.mutate(func(s *execution.SharedAccount, state *sharedTSCheckpoint, snapshot execution.AccountSnapshot, now, serial int64) error {
		return m.recordExit(e, s, state, snapshot, now, serial)
	}); err != nil {
		return nil, sharedBridgeError(err)
	}
	if err := m.project(false); err != nil {
		return nil, sharedBridgeError(err)
	}
	var result []*ormo.InOutOrder
	orders, lock := m.deps.Orders.GetOpenODs(m.deps.DefaultAccount)
	for _, id := range e.ids {
		lock.Lock()
		missing := orders[id] == nil
		lock.Unlock()
		if missing {
			if err := m.projectSnapshot(false, id); err != nil {
				return nil, sharedBridgeError(err)
			}
		}
	}
	lock.Lock()
	for _, id := range e.ids {
		if od := orders[id]; od != nil {
			result = append(result, od)
		}
	}
	lock.Unlock()
	m.pruneClosedFacades()
	return result, nil
}

// validateExit checks the request and rounds its limit to the instrument's price tick (on a copy).
func (m *SharedOrderMgr) validateExit(pairs string, req *strat.ExitReq) (*strat.ExitReq, error) {
	if req == nil {
		return nil, errors.New("biz: missing shared exit request")
	}
	if err := validateLegacyNumbers(req); err != nil {
		return nil, err
	}
	if (req.OrderType != core.OrderTypeEmpty && req.OrderType != core.OrderTypeMarket && req.OrderType != core.OrderTypeLimit && req.OrderType != core.OrderTypeLimitMaker) || req.ExitRate > 1 || req.OrderID < 0 || (core.IsLimitOrder(req.OrderType) && req.Limit <= 0) || (req.Dirt != core.OdDirtBoth && req.Dirt != core.OdDirtLong && req.Dirt != core.OdDirtShort) || req.FilledOnly && req.UnFillOnly {
		return nil, errors.New("biz: invalid or unsupported shared exit request")
	}
	if req.Limit > 0 {
		orderSymbol := ""
		if req.OrderID > 0 {
			orders, lock := m.deps.Orders.GetOpenODs(m.deps.DefaultAccount)
			lock.Lock()
			if od := orders[req.OrderID]; od != nil {
				orderSymbol = od.Symbol
			}
			lock.Unlock()
		}
		if tick, ok := exitTick(m.config.Instruments, pairs, orderSymbol); ok {
			rounded := *req
			rounded.Limit = roundToTick(req.Limit, tick)
			req = &rounded
		}
	}
	return req, nil
}

// sharedExit carries one exit request through recordExit: replay check -> match -> order -> reduce each match.
type sharedExit struct {
	pairs, tf  string
	req        *strat.ExitReq
	commandKey string
	command    sharedTSCommand
	forceExit  bool
	defaults   runtimeOrderConfig
	matches    []*sharedTSOrder
	views      map[int64]*ormo.InOutOrder
	remaining  dnum.Dec
	ids        []int64
}

// lotCapacity is what a bridge order holds: filled steps, steps of its entry still waiting, and the signed
// position of its lot.
func lotCapacity(snapshot execution.AccountSnapshot, od *sharedTSOrder) (filled, pending, signed int64) {
	for _, lot := range snapshot.Lots {
		if lot.Strategy == od.Strategy && lot.ID == od.Lot {
			signed = lot.SignedSteps
		}
	}
	filled = signed
	if filled < 0 {
		filled = -filled
	}
	pending = max(int64(0), od.Entry.QuantitySteps-filled)
	if od.Canceled {
		pending = 0
	}
	return
}

func (m *SharedOrderMgr) recordExit(e *sharedExit, s *execution.SharedAccount, state *sharedTSCheckpoint, snapshot execution.AccountSnapshot, now, serial int64) error {
	req := e.req
	if req.CommandID != "" {
		e.commandKey = req.StratName + "/exit/" + req.CommandID
	}
	command, commandErr := sharedCommand(state, e.commandKey, struct {
		Pairs, TimeFrame string
		Request          strat.ExitReq
	}{e.pairs, e.tf, *req})
	e.command = command
	if errors.Is(commandErr, errSharedCommandReplay) {
		e.ids = command.Orders
		return commandErr
	}
	if commandErr != nil {
		return commandErr
	}
	// Legacy direct-order exits bypass the close delay. Derive that flag
	// after checking the original command content; never mutate the caller.
	e.forceExit = req.Force || req.OrderID > 0
	e.defaults = makeRuntimeOrderConfig(m.deps, m.deps.DefaultAccount)
	m.matchExit(e, state, snapshot)
	useRate := req.ExitRate > 0 && req.ExitRate < 1
	if useRate {
		e.remaining = e.remaining.Mul(dnum.NewFromFloat(req.ExitRate))
	} else if req.Amount > 0 {
		e.remaining = dnum.NewFromFloat(req.Amount)
	}
	isTakeProfit, err := m.exitIsTakeProfit(e, s, now)
	if err != nil {
		return err
	}
	sort.Slice(e.matches, func(a, b int) bool {
		return compareExitOpenOrders(e.views[e.matches[a].ID], e.views[e.matches[b].ID], isTakeProfit || req.FilledOnly) < 0
	})
	for _, od := range e.matches {
		if !e.remaining.IsPositive() {
			break
		}
		if snapshot, err = m.reduceMatch(e, od, s, state, snapshot, now, serial); err != nil {
			return err
		}
	}
	if e.commandKey != "" {
		e.command.Orders = append([]int64(nil), e.ids...)
		state.Commands[e.commandKey] = e.command
	}
	return nil
}

// matchExit selects the bridge orders the request addresses and the quantity they can give up.
func (m *SharedOrderMgr) matchExit(e *sharedExit, state *sharedTSCheckpoint, snapshot execution.AccountSnapshot) {
	req := e.req
	pairSet := map[string]bool{}
	for _, symbol := range strings.Split(e.pairs, ",") {
		if symbol != "" {
			pairSet[symbol] = true
		}
	}
	e.views = map[int64]*ormo.InOutOrder{}
	e.remaining = dnum.Zero
	for _, od := range state.Orders {
		if len(pairSet) > 0 && !pairSet[od.Symbol] || req.StratName != "" && req.StratName != od.StrategyName || e.tf != "" && e.tf != od.TimeFrame || req.OrderID != 0 && req.OrderID != od.ID || req.EnterTag != "" && req.EnterTag != od.Request.Tag || req.Dirt == core.OdDirtLong && od.Request.Short || req.Dirt == core.OdDirtShort && !od.Request.Short {
			continue
		}
		filled, pending, _ := lotCapacity(snapshot, od)
		signedFilled := filled
		if od.Request.Short {
			signedFilled = -signedFilled
		}
		if filled+pending == 0 || req.FilledOnly && filled == 0 || req.UnFillOnly && pending == 0 || od.Exit != nil && signedFilled != od.Desired {
			continue
		}
		instrument := m.config.Instruments[od.Symbol]
		amount := dnum.NewFromInt(filled + pending).Mul(instrument.QuantityStep)
		e.remaining = e.remaining.Add(amount)
		e.views[od.ID] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: od.ID, EnterAt: od.CreatedMS, InitPrice: od.InitPrice}, Enter: &ormo.ExOrder{Amount: amount.InexactFloat64(), Filled: dnum.NewFromInt(filled).Mul(instrument.QuantityStep).InexactFloat64()}}
		e.matches = append(e.matches, od)
	}
}

// exitIsTakeProfit tells whether a limit exit sits on the profit side of the market (it decides the match order).
func (m *SharedOrderMgr) exitIsTakeProfit(e *sharedExit, s *execution.SharedAccount, now int64) (bool, error) {
	req := e.req
	if req.Limit <= 0 || !core.IsLimitOrder(req.OrderType) || len(e.matches) == 0 {
		return false, nil
	}
	for _, od := range e.matches[1:] {
		if od.Symbol != e.matches[0].Symbol {
			return false, errors.New("biz: ExitReq.Limit invalid for multi pairs")
		}
	}
	quote, err := m.quote(s, m.config.Instruments[e.matches[0].Symbol].ID, now)
	if err != nil {
		return false, err
	}
	price := quote.Bid
	if req.Dirt == core.OdDirtShort {
		price = quote.Ask
	}
	return dnum.NewFromFloat(req.Limit).Sub(price).Mul(dnum.NewFromInt(int64(req.Dirt))).IsPositive(), nil
}

// exitLimit fills an omitted exit limit with the configured default style's price.
func (m *SharedOrderMgr) exitLimit(e *sharedExit, req *strat.ExitReq, od *sharedTSOrder, s *execution.SharedAccount, instrument execution.Instrument, q execution.VisibleQuote) error {
	if req.OrderType != core.OrderTypeEmpty || e.defaults.orderType == "" {
		return nil
	}
	req.OrderType = slices.Index(core.OrderTypeEnums, e.defaults.orderType)
	if req.OrderType < core.OrderTypeEmpty || req.OrderType > core.OrderTypeLimitMaker {
		return errors.New("biz: unsupported configured shared exit style")
	}
	if !core.IsLimitOrder(req.OrderType) || req.Limit != 0 {
		return nil
	}
	price := q.Ask
	if od.Request.Short {
		price = q.Bid
	}
	if m.config.DefaultLimitPrice != nil {
		side := execution.Sell
		if od.Request.Short {
			side = execution.Buy
		}
		value, err := s.ReadLimitPrice(m.account.Context(), m.config.DefaultLimitPrice, instrument.ID, side, e.defaults.limitVolSecs)
		if err != nil {
			return err
		}
		if value <= 0 {
			return errors.New("biz: execution default exit limit price unavailable")
		}
		price = dnum.NewFromFloat(value)
	}
	req.Limit = price.InexactFloat64()
	return nil
}

// reduceMatch exits (part of) one matched order: price, build the intent, cancel the waiting entry when needed,
// and record the reduction on the order. It appends the order to e.ids when something was booked.
func (m *SharedOrderMgr) reduceMatch(e *sharedExit, od *sharedTSOrder, s *execution.SharedAccount, state *sharedTSCheckpoint, snapshot execution.AccountSnapshot, now, serial int64) (execution.AccountSnapshot, error) {
	req := e.req
	if !e.forceExit {
		filled, _, _ := lotCapacity(snapshot, od)
		if filled > 0 && od.TimeFrame != "ws" {
			entryAt, err := sharedLotEntryTime(s.Store(), od)
			if err != nil {
				return snapshot, err
			}
			if float64(now-entryAt) <= float64(utils.TFToSecs(od.TimeFrame)*1000)*0.9 {
				return snapshot, nil
			}
		}
	}
	localReq := *req
	localReq.Force = e.forceExit
	localReq.Amount = e.remaining.InexactFloat64()
	localReq.ExitRate = 0
	instrument := m.config.Instruments[od.Symbol]
	q, err := m.quote(s, instrument.ID, now)
	if err != nil {
		return snapshot, err
	}
	if err := m.exitLimit(e, &localReq, od, s, instrument, q); err != nil {
		return snapshot, err
	}
	intentID := execution.VirtualIntentID(fmt.Sprintf("legacy-exit/%s/%d", od.Lot, serial))
	build := func(snapshot execution.AccountSnapshot) (*ExitIntentBridge, int64, int64, int64, error) {
		filled, pending, signed := lotCapacity(snapshot, od)
		c, err := m.contextFor(s, snapshot, od.StrategyName, instrument, od.Lot, intentID, now, q.Bar)
		if err != nil {
			return nil, 0, 0, 0, err
		}
		bridge, err := BridgeExitReq(c, &localReq, LegacyIntentLot{Selection: execution.LotSelection{Account: c.Account, Strategy: c.Strategy, Lot: c.Lot, Instrument: c.Instrument, FilledSteps: filled, PendingEntrySteps: pending}, OrderID: od.ID, EnterTag: od.Request.Tag, Short: od.Request.Short})
		return bridge, filled, pending, signed, err
	}
	bridge, filled, pending, signed, err := build(snapshot)
	if err != nil {
		return snapshot, err
	}
	if !bridge.Matched || bridge.Reduction == nil && bridge.CancelEntrySteps == 0 {
		return snapshot, nil
	}
	if bridge.CancelEntrySteps > 0 || (bridge.Reduction != nil && pending > 0) {
		if err := m.cancelPending(s, snapshot, od); err != nil {
			return snapshot, err
		}
		if snapshot, err = s.Store().Snapshot(context.Background()); err != nil {
			return snapshot, err
		}
		_, _, signed = lotCapacity(snapshot, od)
		od.Entry.FilledSteps = max(od.Entry.FilledSteps, max(signed, -signed))
		if bridge, filled, pending, signed, err = build(snapshot); err != nil {
			return snapshot, err
		}
	}
	if err := m.bookReduction(od, bridge, req.Tag, filled, pending, signed, s, snapshot); err != nil {
		return snapshot, err
	}
	used := bridge.CancelEntrySteps
	if bridge.Reduction != nil {
		used += bridge.Reduction.QuantitySteps
	}
	e.remaining = e.remaining.Sub(dnum.NewFromInt(used).Mul(instrument.QuantityStep))
	e.ids = append(e.ids, od.ID)
	acceptedID := req.CommandID
	if acceptedID == "" {
		acceptedID = fmt.Sprintf("legacy-exit/%d", serial)
	}
	state.Accepted = append(state.Accepted, execution.StrategyAcceptedEvent{Strategy: od.Strategy, Lot: od.Lot, Kind: execution.ExitIntent, CommandID: acceptedID, AtMS: now})
	return snapshot, nil
}

// bookReduction records on the bridge order what the exit intent decided: the waiting entry cancelled (fully or in
// part) and the position reduction, with the lot's desired position and the entry resumption.
func (m *SharedOrderMgr) bookReduction(od *sharedTSOrder, bridge *ExitIntentBridge, tag string, filled, pending, signed int64, s *execution.SharedAccount, snapshot execution.AccountSnapshot) error {
	if bridge.CancelEntrySteps > 0 {
		remainingSteps := od.Entry.QuantitySteps - bridge.CancelEntrySteps
		// A fully unfilled cancellation retains its source quantity; the
		// terminal state, not an invalid zero-sized intent, prevents reuse.
		if remainingSteps > 0 {
			od.Entry.QuantitySteps = remainingSteps
		}
		od.Desired = filled
		if od.Request.Short {
			od.Desired = -od.Desired
		}
		if remainingSteps <= filled {
			od.Canceled = true
			od.Entry.State = execution.Canceled
		}
		if err := m.cancelPending(s, snapshot, od); err != nil {
			return err
		}
	}
	if bridge.Reduction != nil {
		if pending > bridge.CancelEntrySteps {
			if err := m.cancelPending(s, snapshot, od); err != nil {
				return err
			}
			od.ResumeEntrySteps = pending - bridge.CancelEntrySteps
		}
		od.Exit = bridge.Reduction
		od.LastProtection = ""
		od.SourceExit, od.NativeExitOrders = nil, nil
		od.Desired = filled - bridge.Reduction.QuantitySteps
		if signed < 0 {
			od.Desired = -od.Desired
		}
		od.ExitTag = tag
		od.Canceled = true
		od.Entry.State = execution.Canceled
	}
	return nil
}

func (m *SharedOrderMgr) cancelPending(s *execution.SharedAccount, snapshot execution.AccountSnapshot, od *sharedTSOrder) error {
	return m.cancelKind(s, snapshot, od, execution.EntryIntent)
}

func sharedLotEntryTime(store *execution.Store, od *sharedTSOrder) (int64, error) {
	side := execution.Buy
	if od.Request.Short {
		side = execution.Sell
	}
	at, err := store.LotEntryTime(context.Background(), od.Strategy, od.Lot, side)
	if at == 0 {
		at = od.CreatedMS
	}
	return at, err
}

func (m *SharedOrderMgr) cancelKind(s *execution.SharedAccount, snapshot execution.AccountSnapshot, od *sharedTSOrder, kind execution.IntentKind) error {
	for _, order := range snapshot.Orders {
		matched := false
		for _, a := range order.Intent.Allocations {
			if a.Strategy == od.Strategy && a.Lot == od.Lot && a.Kind == kind {
				matched = true
			}
		}
		if matched {
			if err := s.ExecutorFor(m.account.Context()).Cancel(order.Intent.ID, m.deps.Clock.TimeMS()); err != nil {
				return err
			}
			refreshed, err := s.Store().Order(context.Background(), order.Intent.ID)
			if err != nil {
				return err
			}
			if refreshed.State != execution.OrderCanceled && refreshed.State != execution.OrderFilled && refreshed.State != execution.OrderRejected {
				return errors.New("biz: pending entry cancellation unconfirmed")
			}
		}
	}
	return nil
}
func (m *SharedOrderMgr) ExitOrder(od *ormo.InOutOrder, req *strat.ExitReq) (*ormo.InOutOrder, *errs.Error) {
	if od == nil || req == nil {
		return nil, sharedBridgeError(errors.New("biz: missing shared lot exit"))
	}
	copy := *req
	copy.OrderID = od.ID
	copy.StratName = od.Strategy
	ods, err := m.ExitOpenOrders(od.Symbol, &copy)
	if len(ods) > 0 {
		return ods[0], err
	}
	return od, err
}
func (m *SharedOrderMgr) ExitAndFill(orders []*ormo.InOutOrder, req *strat.ExitReq) *errs.Error {
	for _, od := range orders {
		if _, err := m.ExitOrder(od, req); err != nil {
			return err
		}
	}
	return nil
}
func (m *SharedOrderMgr) RelayOrders(orders []*ormo.InOutOrder) *errs.Error {
	for _, source := range orders {
		if source == nil || source.IOrder == nil || source.Enter == nil {
			return sharedBridgeError(errors.New("biz: incomplete relay source"))
		}
		amount := source.Enter.Amount
		if source.Exit != nil {
			amount -= source.Exit.Filled
		}
		if amount <= 0 {
			continue
		}
		style := slices.Index(core.OrderTypeEnums, source.Enter.OrderType)
		if style < core.OrderTypeEmpty || style > core.OrderTypeLimitMaker {
			return sharedBridgeError(errors.New("biz: unsupported relay order style"))
		}
		req := &strat.EnterReq{CommandID: fmt.Sprintf("relay/%d/%d", source.TaskID, source.ID), Tag: source.EnterTag, StratName: source.Strategy, Short: source.Short, Amount: amount, Leverage: source.Leverage, OrderType: style, Stop: source.Stop, OCOGroup: source.OCOGroup}
		if core.IsLimitOrder(style) {
			req.Limit = source.Enter.Price
		}
		if trigger := source.GetStopLoss(); trigger != nil && trigger.ExitTrigger != nil {
			req.StopLoss, req.StopLossLimit, req.StopLossRate, req.StopLossTag = trigger.Price, trigger.Limit, trigger.Rate, trigger.Tag
		}
		if ladder := source.GetTakeProfits(); ladder != nil && len(ladder.Rungs) > 0 {
			for _, r := range ladder.Rungs {
				if r == nil || r.Done {
					continue
				}
				req.TakeProfits = append(req.TakeProfits, strat.TakeProfitTarget{
					Price: r.Price, Val: r.Val, Rate: r.Rate, Limit: r.Limit,
					ExitRate: r.ExitRate, MoveSLToBreakeven: r.MoveSLToBreakeven, Tag: r.Tag,
				})
			}
		} else if trigger := source.GetTakeProfit(); trigger != nil && trigger.ExitTrigger != nil {
			req.TakeProfit, req.TakeProfitLimit, req.TakeProfitRate, req.TakeProfitTag = trigger.Price, trigger.Limit, trigger.Rate, trigger.Tag
		}
		req.CallbackPct, req.ActivationPrice = source.GetInfoFloat64(ormo.OdInfoCallbackPct), source.GetInfoFloat64(ormo.OdInfoActivePrice)
		info := map[string]any{}
		for key, value := range source.Info {
			if !strings.HasPrefix(key, "shared_") {
				info[key] = value
			}
		}
		od, err := m.enterOrder(&orm.Instrument{ID: int32(source.Sid), Symbol: source.Symbol}, source.Timeframe, req, info, true)
		if err != nil {
			return err
		}
		if od == nil {
			continue
		}
	}
	return nil
}
func (m *SharedOrderMgr) EditOrder(od *ormo.InOutOrder, action string) {
	if od == nil {
		return
	}
	err := m.mutate(func(s *execution.SharedAccount, state *sharedTSCheckpoint, snapshot execution.AccountSnapshot, _ int64, serial int64) error {
		binding, ok := m.config.Strategies[od.Strategy]
		if !ok {
			return errors.New("biz: shared edit strategy is undeclared")
		}
		record := state.Orders[sharedOrderKey(binding.ID, od.ID)]
		if record == nil {
			return errors.New("biz: shared edit lot is unmapped")
		}
		switch action {
		case ormo.OdInfoStopLoss:
			trigger := od.GetStopLoss()
			record.Request.StopLossVal = 0
			record.Request.StopLoss, record.Request.StopLossLimit, record.Request.StopLossRate, record.Request.StopLossTag = 0, 0, 0, ""
			if trigger != nil && trigger.ExitTrigger != nil {
				record.Request.StopLoss, record.Request.StopLossLimit, record.Request.StopLossRate, record.Request.StopLossTag = trigger.Price, trigger.Limit, trigger.Rate, trigger.Tag
			}
			delete(record.Protections, "stop_loss")
			delete(record.ProtectionLevels, "stop_loss")
			delete(record.ProtectionDone, "stop_loss")
		case ormo.OdInfoTakeProfit:
			trigger := od.GetTakeProfit()
			record.Request.TakeProfitVal = 0
			record.Request.TakeProfit, record.Request.TakeProfitLimit, record.Request.TakeProfitRate, record.Request.TakeProfitTag = 0, 0, 0, ""
			if trigger != nil && trigger.ExitTrigger != nil {
				record.Request.TakeProfit, record.Request.TakeProfitLimit, record.Request.TakeProfitRate, record.Request.TakeProfitTag = trigger.Price, trigger.Limit, trigger.Rate, trigger.Tag
			}
			delete(record.Protections, "take_profit")
			delete(record.ProtectionLevels, "take_profit")
			delete(record.ProtectionDone, "take_profit")
		case ormo.OdActionLimitEnter:
			if od.Enter == nil || od.Enter.Price <= 0 {
				return errors.New("biz: shared limit edit missing entry")
			}
			if err := m.cancelPending(s, snapshot, record); err != nil {
				return err
			}
			record.Request.Limit = od.Enter.Price
			record.Entry.Conditions.Limit = dnum.NewFromFloat(od.Enter.Price)
			record.Entry.ID = execution.VirtualIntentID(fmt.Sprintf("legacy-entry-edit/%s/%d", record.Lot, serial))
			record.Entry.State = execution.PendingCondition
		case ormo.OdActionLimitExit:
			if od.Exit == nil || od.Exit.Price <= 0 || record.Exit == nil {
				return errors.New("biz: shared limit edit missing exit")
			}
			if err := m.cancelKind(s, snapshot, record, execution.ExitIntent); err != nil {
				return err
			}
			refreshed, err := s.Store().Snapshot(m.account.Context())
			if err != nil {
				return err
			}
			var remaining int64
			for _, lot := range refreshed.Lots {
				if lot.Strategy == record.Strategy && lot.ID == record.Lot {
					remaining = lot.SignedSteps - record.Desired
				}
			}
			if remaining < 0 {
				remaining = -remaining
			}
			record.Exit.QuantitySteps, record.Exit.FilledSteps = remaining, 0
			record.Exit.Conditions.Limit = dnum.NewFromFloat(od.Exit.Price)
			record.Exit.ID = execution.VirtualIntentID(fmt.Sprintf("legacy-exit-edit/%s/%d", record.Lot, serial))
			record.Exit.State = execution.PendingCondition
			record.NativeExitOrders = nil
		case ormo.OdActionTrailing:
			record.Request.CallbackPct = od.GetInfoFloat64(ormo.OdInfoCallbackPct)
			record.Request.ActivationPrice = od.GetInfoFloat64(ormo.OdInfoActivePrice)
			delete(record.Protections, "trailing")
			delete(record.ProtectionDone, "trailing")
		default:
			return fmt.Errorf("biz: unsupported shared edit action %s", action)
		}
		return validateLegacyNumbers(&record.Request)
	})
	if err == nil {
		err = m.project(false)
	}
	if err != nil {
		m.failClosed(err, fmt.Sprintf("edit/%d/%s", od.ID, action))
	}
}

func (m *SharedOrderMgr) failClosed(cause error, source string) {
	hash := sha256.Sum256([]byte(source + "/" + cause.Error()))
	freezeErr := m.account.FreezeFailure("shared-failure/"+hex.EncodeToString(hash[:16]), m.deps.Clock.TimeMS())
	m.mu.Lock()
	m.lastError = errors.Join(cause, freezeErr)
	m.mu.Unlock()
}
func (m *SharedOrderMgr) LastError() error     { m.mu.Lock(); defer m.mu.Unlock(); return m.lastError }
func (m *SharedOrderMgr) CleanUp() *errs.Error { m.account.Release(); return nil }
func (m *SharedOrderMgr) OnEnvEnd(evt *orm.DataSeries) *errs.Error {
	if evt == nil {
		return nil
	}
	exs := orm.ResolveSeriesExSymbolWithSymbolState(m.deps.Symbols, evt)
	if exs == nil || exs.Symbol == "" {
		return sharedBridgeError(errors.New("biz: environment end requires a resolved symbol"))
	}
	_, err := m.ExitOpenOrders(exs.Symbol, &strat.ExitReq{
		Tag:  core.ExitTagEnvEnd,
		Dirt: core.OdDirtBoth,
	})
	return err
}

// UpdateByDataSeries evaluates software protections at one actually observable
// execution quote; OHLC high/low ranges never trigger fills or protection.
func (m *SharedOrderMgr) UpdateByDataSeries(_ []*ormo.InOutOrder, evt *orm.DataSeries) *errs.Error {
	if evt == nil {
		return nil
	}
	if err := m.observeLedgerBar(evt); err != nil {
		return sharedBridgeError(err)
	}
	if _, err := m.account.ObservePendingFeed(m.account.Context(), execution.PendingFeedObservation{
		Feed: execution.PendingFeedID(sharedFeedKey(evt.Sid, evt.TimeFrame)), EndMS: evt.EndMS, Closed: evt.Closed, WarmUp: evt.IsWarmUp,
	}); err != nil {
		return sharedBridgeError(err)
	}
	if err := m.account.WithState(func(s *execution.SharedAccount) error {
		now := m.deps.Clock.TimeMS()
		for _, instrument := range m.config.Instruments {
			quote, err := m.quote(s, instrument.ID, now)
			if err != nil {
				return err
			}
			if err := s.AdvancePaperQuote(m.account.Context(), instrument.ID, quote, s.SendTime(now)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return sharedBridgeError(err)
	}
	err := m.mutate(func(s *execution.SharedAccount, state *sharedTSCheckpoint, snapshot execution.AccountSnapshot, now, serial int64) error {
		if err := m.cancelFilledOCOSiblings(s, state, snapshot); err != nil {
			return err
		}
		snapshot, err := s.Store().Snapshot(context.Background())
		if err != nil {
			return err
		}
		quotes := make(map[string]execution.VisibleQuote)
		var requests []execution.PendingProtectionRequest
		lotFillPrices := make(map[sharedPendingKey]float64)
		for _, lot := range snapshot.Lots {
			if lot.SignedSteps == 0 {
				continue
			}
			abs := lot.SignedSteps
			if abs < 0 {
				abs = -abs
			}
			denom := dnum.NewFromInt(abs).Mul(lot.Instrument.QuantityStep).Mul(lot.Instrument.ContractSize)
			if denom.IsPositive() {
				lotFillPrices[sharedPendingKey{lot.Strategy, lot.ID}] = lot.CostBasis.Div(denom).InexactFloat64()
			}
		}
		for _, od := range state.Orders {
			if od.SID != evt.Sid {
				continue
			}
			// Rearm next ladder rung once prior partial TP reduction has settled.
			if _, open := od.activeRung(); open && od.ProtectionDone["take_profit"] {
				var held int64
				for _, lot := range snapshot.Lots {
					if lot.Strategy == od.Strategy && lot.ID == od.Lot {
						held = lot.SignedSteps
					}
				}
				if held != 0 && held == od.Desired {
					od.Exit = nil
					delete(od.Protections, "take_profit")
					delete(od.ProtectionLevels, "take_profit")
					delete(od.ProtectionDone, "take_profit")
				}
			}
			instrument, ok := m.config.Instruments[od.Symbol]
			if !ok {
				return fmt.Errorf("biz: pending order instrument %s is not configured", od.Symbol)
			}
			q, err := m.quote(s, instrument.ID, now)
			if err != nil {
				return err
			}
			now = s.SendTime(now)
			quotes[instrument.ID] = q
			fillPrice := lotFillPrices[sharedPendingKey{od.Strategy, od.Lot}]
			requests = append(requests, execution.PendingProtectionRequest{Order: &od.PendingOrder, Instrument: instrument, Specs: sharedProtectionSpecsForOrder(od, fillPrice), Policy: m.config.OrderPolicy})
		}
		triggered, err := s.AdvancePendingProtections(m.account.Context(), requests, quotes, now)
		if err != nil {
			return err
		}
		for _, trigger := range triggered {
			for _, od := range state.Orders {
				if od.Strategy != trigger.Strategy || od.Lot != trigger.Lot {
					continue
				}
				od.SourceExit = nil
				od.ExitTag = string(trigger.Kind)
				if trigger.Kind == execution.StopLossProtection && od.Request.StopLossTag != "" {
					od.ExitTag = od.Request.StopLossTag
				}
				if trigger.Kind == execution.TakeProfitProtection {
					if rung, open := od.activeRung(); open {
						if rung.Tag != "" {
							od.ExitTag = rung.Tag
						} else {
							od.ExitTag = core.ExitTagTakeProfit
						}
						if rung.MoveSLToBreakeven {
							entryRef := lotFillPrices[sharedPendingKey{od.Strategy, od.Lot}]
							if entryRef > 0 {
								if od.Request.Short {
									if od.Request.StopLoss <= 0 || entryRef < od.Request.StopLoss {
										od.Request.StopLoss = entryRef
									}
								} else if entryRef > od.Request.StopLoss {
									od.Request.StopLoss = entryRef
								}
								od.Request.StopLossVal = 0
								delete(od.Protections, "stop_loss")
								delete(od.ProtectionLevels, "stop_loss")
								delete(od.ProtectionDone, "stop_loss")
							}
						}
						ladder := od.ensureLadder()
						ladder.Remaining = max(0, ladder.Remaining-rung.ExitRate)
						ladder.Index++
						if od.Desired != 0 {
							// Partial TP rung: keep lot active for remaining rungs/protections.
							od.ExitTag = ""
						}
					} else if od.Request.TakeProfitTag != "" {
						od.ExitTag = od.Request.TakeProfitTag
					}
				}
			}
		}
		return nil
	})
	return sharedBridgeError(errors.Join(err, m.project(false)))
}

func (m *SharedOrderMgr) dispatchOrderEvent(od *ormo.InOutOrder, kind int, eventID string) {
	m.deps.Trading.dashboardStreamFor(m.deps.DefaultAccount).order(od, kind, eventID, false)
	m.mu.Lock()
	job := m.jobs[sharedJobIdentity{od.Strategy, od.Symbol, od.Timeframe}]
	m.mu.Unlock()
	dispatch := func() {
		m.deps.Strategies.FireOdChange(m.deps.DefaultAccount, od, kind)
		if job != nil {
			applyHedgeOff(job, od, kind)
			if job.Strat.OnOrderChange != nil {
				job.Strat.OnOrderChange(job, od, kind)
			}
		}
	}
	if job != nil {
		engine.Of(job).WithOrderEvent(eventID, dispatch)
		// Flush requests queued by the callback now; their command IDs derive
		// from eventID, so replay before AdvanceProjection stays idempotent.
		flushCallbackOrders(m.deps, job, m.ProcessOrders)
	} else {
		dispatch()
	}
}

func (m *SharedOrderMgr) ProcessOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	if job == nil || !engine.Of(job).BeginOrderProcessing() {
		return nil, nil, nil
	}
	finished := false
	defer func() {
		if !finished {
			engine.Of(job).EndOrderProcessing()
		}
	}()
	if job.Strat != nil && job.Ins != nil {
		m.mu.Lock()
		m.jobs[sharedJobIdentity{job.Strat.Name, job.Ins.Symbol, job.TimeFrame}] = job
		m.mu.Unlock()
	}
	var entries, exits []*ormo.InOutOrder
	for {
		entReqs, exitReqs := engine.Of(job).DrainOrderRequests()
		if len(entReqs) == 0 && len(exitReqs) == 0 {
			if engine.Of(job).FinishOrderProcessing() {
				finished = true
				break
			}
			continue
		}
		for _, req := range entReqs {
			copy := *req
			if copy.StratName == "" && job.Strat != nil {
				copy.StratName = job.Strat.Name
			}
			od, err := m.EnterOrder(job.Ins, job.TimeFrame, &copy)
			if err != nil {
				return entries, exits, err
			}
			if od != nil {
				entries = append(entries, od)
			}
		}
		for _, req := range exitReqs {
			copy := *req
			if copy.StratName == "" && job.Strat != nil {
				copy.StratName = job.Strat.Name
			}
			ods, err := m.exitOpenOrders(job.Ins.Symbol, &copy, job.TimeFrame)
			if err != nil {
				return entries, exits, err
			}
			exits = append(exits, ods...)
		}
	}
	return entries, exits, nil
}

func (m *SharedOrderMgr) coordinate(s *execution.SharedAccount, state *sharedTSCheckpoint, snapshot execution.AccountSnapshot, now int64) (execution.CombinedRebalance, error) {
	var result execution.CombinedRebalance
	requests := map[string]*execution.InstrumentRebalance{}
	marks := map[string]dnum.Dec{}
	for _, instrument := range m.config.Instruments {
		q, err := m.quote(s, instrument.ID, now)
		if err != nil {
			return result, err
		}
		now = s.SendTime(now)
		marks[instrument.ID] = q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2))
		requests[instrument.ID] = &execution.InstrumentRebalance{Instrument: instrument, Quote: q}
	}
	for _, request := range requests {
		if request.Quote.ValidUntilMS <= now {
			return result, errors.New("biz: legacy quote expired during collection")
		}
	}
	quotes := make(map[string]execution.VisibleQuote, len(requests))
	for id, request := range requests {
		quotes[id] = request.Quote
	}
	if err := m.cancelFilledOCOSiblings(s, state, snapshot); err != nil {
		return result, err
	}
	if err := m.cancelSimultaneousOCOSiblings(s, state, snapshot, quotes, now); err != nil {
		return result, err
	}
	snapshot, err := s.Store().Snapshot(context.Background())
	if err != nil {
		return result, err
	}
	definitions, err := m.pendingDefinitions(state)
	if err != nil {
		return result, err
	}
	records := make(map[sharedPendingKey]*sharedTSOrder, len(state.Orders))
	for _, od := range state.Orders {
		records[sharedPendingKey{od.Strategy, od.Lot}] = od
	}
	list, err := s.CoordinatePending(m.account.Context(), definitions, quotes, now)
	if err != nil {
		return result, err
	}
	for _, definition := range definitions {
		key := sharedPendingKey{definition.Order.Strategy, definition.Order.Lot}
		if record := records[key]; record != nil {
			record.PendingOrder = definition.Order
		} else {
			state.carriedPending[key] = definition
		}
	}

	body, _ := json.Marshal(state)
	hash := sha256.Sum256(body)
	risk := m.config.Risk
	risk.Marks = marks
	return execution.CombinedRebalance{PlanID: "legacy-" + hex.EncodeToString(hash[:16]), DecisionMS: now, ExpiresMS: math.MaxInt64, Requests: list, Risk: risk}, nil
}

func (m *SharedOrderMgr) pendingDefinitions(state *sharedTSCheckpoint) ([]execution.PendingDefinition, error) {
	// The account book can contain adopted lots before BindJobs creates their
	// facade metadata. Retain their coordinated state across this mutation.
	if state.carriedPending == nil {
		state.carriedPending = make(map[sharedPendingKey]execution.PendingDefinition)
		if state.store != nil {
			definitions, err := state.store.LoadPendingBook(state.ctx)
			if err != nil {
				return nil, err
			}
			snapshot, err := state.store.Snapshot(state.ctx)
			if err != nil {
				return nil, err
			}
			live := make(map[sharedPendingKey]bool)
			for _, lot := range snapshot.Lots {
				if lot.SignedSteps != 0 {
					live[sharedPendingKey{lot.Strategy, lot.ID}] = true
				}
			}
			for _, order := range snapshot.Orders {
				if order.State == execution.OrderFilled || order.State == execution.OrderCanceled || order.State == execution.OrderRejected {
					continue
				}
				for _, allocation := range order.Intent.Allocations {
					live[sharedPendingKey{allocation.Strategy, allocation.Lot}] = true
				}
			}
			for _, definition := range definitions {
				order := definition.Order
				key := sharedPendingKey{order.Strategy, order.Lot}
				entryActive := !order.Canceled && order.Entry.State != execution.Filled && order.Entry.State != execution.Canceled && order.Entry.State != execution.Expired
				if order.Desired != 0 || order.ResumeEntrySteps != 0 || entryActive || live[key] {
					state.carriedPending[key] = definition
				}
			}
		}
	}
	var definitions []execution.PendingDefinition
	for _, order := range state.Orders {
		delete(state.carriedPending, sharedPendingKey{order.Strategy, order.Lot})
		if sharedEmptyCanceledEntry(order) {
			continue
		}
		instrument, ok := m.config.Instruments[order.Symbol]
		if !ok {
			return nil, fmt.Errorf("biz: pending instrument %s is not configured", order.Symbol)
		}
		definitions = append(definitions, execution.PendingDefinition{Order: order.PendingOrder, Instrument: instrument, Specs: sharedProtectionSpecsForOrder(order, 0), Policy: m.config.OrderPolicy})
	}
	for _, definition := range state.carriedPending {
		definitions = append(definitions, definition)
	}
	return definitions, nil
}

func (m *SharedOrderMgr) cancelFilledOCOSiblings(s *execution.SharedAccount, state *sharedTSCheckpoint, snapshot execution.AccountSnapshot) error {
	if state == nil || len(state.Orders) == 0 {
		return nil
	}
	lotSteps := make(map[sharedPendingKey]int64, len(snapshot.Lots))
	for _, lot := range snapshot.Lots {
		if lot.SignedSteps != 0 {
			lotSteps[sharedPendingKey{lot.Strategy, lot.ID}] = lot.SignedSteps
		}
	}
	type ocoKey struct{ strategy, symbol, group string }
	filledGroups := make(map[ocoKey]int64)
	for _, od := range state.Orders {
		if od == nil || od.Request.OCOGroup == "" {
			continue
		}
		if lotSteps[sharedPendingKey{od.Strategy, od.Lot}] != 0 || od.Entry.FilledSteps > 0 {
			k := ocoKey{od.StrategyName, od.Symbol, od.Request.OCOGroup}
			if cur, exists := filledGroups[k]; !exists || od.ID < cur {
				filledGroups[k] = od.ID
			}
		}
	}
	if len(filledGroups) == 0 {
		return nil
	}
	for _, sib := range state.Orders {
		if sib == nil || sib.Canceled || sib.Request.OCOGroup == "" {
			continue
		}
		winnerID, ok := filledGroups[ocoKey{sib.StrategyName, sib.Symbol, sib.Request.OCOGroup}]
		if !ok || sib.ID == winnerID {
			continue
		}
		if lotSteps[sharedPendingKey{sib.Strategy, sib.Lot}] != 0 || sib.Entry.FilledSteps > 0 {
			continue
		}
		if err := m.cancelPending(s, snapshot, sib); err != nil {
			return err
		}
		refreshed, err := s.Store().Snapshot(context.Background())
		if err != nil {
			return err
		}
		snapshot = refreshed
		var filled int64
		for _, lot := range refreshed.Lots {
			if lot.Strategy == sib.Strategy && lot.ID == sib.Lot {
				filled = lot.SignedSteps
			}
		}
		if filled == 0 {
			sib.Canceled = true
			sib.Entry.State = execution.Canceled
			sib.Desired = 0
			sib.ExitTag = ExitTagOCOCancel
		}
	}
	return nil
}

func (m *SharedOrderMgr) cancelSimultaneousOCOSiblings(s *execution.SharedAccount, state *sharedTSCheckpoint, snapshot execution.AccountSnapshot, quotes map[string]execution.VisibleQuote, now int64) error {
	if state == nil || len(state.Orders) == 0 {
		return nil
	}
	type ocoKey struct{ strategy, symbol, group string }
	groups := make(map[ocoKey][]*sharedTSOrder)
	for _, od := range state.Orders {
		if od == nil || od.Canceled || od.Request.OCOGroup == "" || od.Entry.State == execution.Filled || od.Entry.State == execution.Canceled || od.Entry.State == execution.Expired {
			continue
		}
		groups[ocoKey{od.StrategyName, od.Symbol, od.Request.OCOGroup}] = append(groups[ocoKey{od.StrategyName, od.Symbol, od.Request.OCOGroup}], od)
	}
	for _, list := range groups {
		if len(list) < 2 {
			continue
		}
		sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
		var winner *sharedTSOrder
		for _, od := range list {
			instrument, ok := m.config.Instruments[od.Symbol]
			if !ok {
				continue
			}
			q, ok := quotes[instrument.ID]
			if !ok {
				continue
			}
			mid := q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2))
			preview := od.Entry
			avail, err := preview.Evaluate(mid, now, q.Bar)
			if err == nil && avail > 0 {
				winner = od
				break
			}
		}
		if winner == nil {
			continue
		}
		for _, sib := range list {
			if sib.ID == winner.ID {
				continue
			}
			if err := m.cancelPending(s, snapshot, sib); err != nil {
				return err
			}
			sib.Canceled = true
			sib.Entry.State = execution.Canceled
			sib.Desired = 0
			sib.ExitTag = ExitTagOCOCancel
		}
	}
	return nil
}

// Older facade checkpoints could retain a zero-sized source after an entirely
// unfilled cancellation. Keep its history, but never admit it as an intent.
func sharedEmptyCanceledEntry(order *sharedTSOrder) bool {
	return order.Canceled && order.Entry.State == execution.Canceled && order.Entry.QuantitySteps == 0 &&
		order.Entry.FilledSteps == 0 && order.Entry.ReservedSteps == 0 && order.Desired == 0 &&
		order.ResumeEntrySteps == 0 && order.Exit == nil && len(order.NativeExitOrders) == 0
}

// observeLedgerBar feeds a closed bar to the account's settlement host: the same execution.SettleEmitter as
// the back-test drives day rolls (instrument calendar), futures marks (stored settle price, else close),
// funding and corporate-action cash from the bar rows of the live data stream. Instruments without rules are
// not tracked, so a crypto-only account does nothing here.
func (m *SharedOrderMgr) observeLedgerBar(evt *orm.DataSeries) error {
	if evt == nil || !evt.Closed || evt.IsWarmUp {
		return nil
	}
	m.ensureSettleHost()
	if m.settle == nil {
		return nil
	}
	exs := orm.ResolveSeriesExSymbolWithSymbolState(m.deps.Symbols, evt)
	if exs == nil || exs.Symbol == "" {
		return nil
	}
	return m.settle.ObserveBar(exs.Symbol, evt.EndMS, evt.Values)
}

// ensureSettleHost builds the account's settlement host once; nil when the account tracks no rule-bound
// instrument.
func (m *SharedOrderMgr) ensureSettleHost() {
	m.settleOnce.Do(func() {
		units := make([]execution.BanexgInstrument, 0, len(m.config.Instruments))
		cals := map[string]*calendar.Calendar{}
		delists := map[string]int64{} // venue symbol -> delisting time
		for symbol, inst := range m.config.Instruments {
			units = append(units, execution.BanexgInstrument{Symbol: symbol, Instrument: inst})
			if ins, err := m.deps.Symbols.Resolve(symbol); err == nil {
				if inst.Calendar != "" {
					cals[inst.Calendar] = m.deps.Symbols.Calendar(ins)
				}
				if ins != nil && ins.DelistMs > 0 {
					delists[symbol] = ins.DelistMs
				}
			}
		}
		host := execution.NewSettleHost(units, func(id string) (*calendar.Calendar, bool) {
			cal, ok := cals[id]
			return cal, ok
		}, nil, func(event execution.BookEvent) error {
			return m.account.WithState(func(s *execution.SharedAccount) error {
				_, err := s.Store().ApplyBookEvent(m.account.Context(), event)
				return err
			})
		})
		for symbol, at := range delists {
			host.SetDelist(symbol, at)
		}
		host.SetSource(execution.StoreSettleSource(m.account.Context(), func(fn func(*execution.Store) error) error {
			return m.account.WithState(func(s *execution.SharedAccount) error { return fn(s.Store()) })
		}))
		if host.Tracked() > 0 {
			m.settle = host
		}
	})
}

// observeAdjEvent is the live and dry-run end of the data layer's ex-date events: the same translation as the
// back-test ledger (CorpActionsOf) schedules the dividend, its payment and the split of the account's holding at
// the ex time; the settlement host applies them with the next closed bar or tick.
func (m *SharedOrderMgr) observeAdjEvent(evt *orm.AdjEvent) {
	if evt != nil && evt.Kind == orm.AdjEventRoll {
		m.mu.Lock()
		mine := make(map[*strat.StratJob]bool, len(m.jobs))
		for _, j := range m.jobs {
			mine[j] = true
		}
		m.mu.Unlock()
		rollPositions(m.deps.Strategies, func(j *strat.StratJob) bool { return mine[j] }, m, evt, zap.L())
		return
	}
	if evt == nil || evt.Kind != orm.AdjEventCorpAction || m.deps.Symbols == nil {
		return
	}
	ins := m.deps.Symbols.BySID(evt.Sid)
	if ins == nil {
		return
	}
	m.ensureSettleHost()
	if m.settle == nil {
		return
	}
	m.settle.ScheduleCorpActions(ins.Symbol, func(id string, last float64) []execution.CorpAction {
		return CorpActionsOf(id, evt, last)
	})
}

// rollBook is the account's roll state machine, built on first use. Its records are kept in memory: the shared
// account has no durable home for them, so a restart re-derives an interrupted roll from the open orders on old
// contracts (reconcileRolls) instead of resuming it.
func (m *SharedOrderMgr) rollBook() *rollBook {
	m.rollOnce.Do(func() {
		env := rollEnv{deps: m.deps, account: m.deps.DefaultAccount, mgr: func() IOrderMgr { return m }, clock: m.deps.Clock.TimeMS,
			owns: func(j *strat.StratJob) bool {
				m.mu.Lock()
				defer m.mu.Unlock()
				for _, mine := range m.jobs {
					if mine == j {
						return true
					}
				}
				return false
			}}
		m.rolls = newRollBook(env, &memRollStore{}, &liveRoll{
			mgr: func() IOrderMgr { return m },
			instrument: func(symbol string) (execution.Instrument, bool) {
				inst, ok := m.config.Instruments[symbol]
				return inst, ok
			},
		})
	})
	return m.rolls
}
