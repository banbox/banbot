package runner

import (
	"context"
	"errors"
	"fmt"

	"maps"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/execution/ledger"
	faccount "github.com/banbox/banbot/factor/account"
	"github.com/banbox/banbot/factor/backtest"
	fcore "github.com/banbox/banbot/factor/core"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/internal/goroutine"
)

// Live consumes provider records and flushes completed decision barriers using
// a real decision-completion clock. It never replays archives into a venue.
// At most one newest row per declared stream and one pending target is kept.
type Live struct {
	mu                      sync.Mutex
	workMu                  sync.Mutex
	work                    sync.WaitGroup
	joinOnce                sync.Once
	joined                  chan struct{}
	ctx                     context.Context
	cancel                  context.CancelFunc
	funding                 []fstore.VersionRecord
	quoteUpdates            map[int32]backtest.Quote
	c                       Config
	sink                    Sink
	out                     Output
	clock                   func() int64
	engine                  *decisionEngine
	policy                  *policyRun
	policyPending           *pendingProposal
	policyScope             atomic.Pointer[[]int32]
	barrier                 fcore.RoundBarrier
	k                       roundStep // the round-step kernel shared with replay
	rows                    map[fcore.StreamKey]fstore.VersionRecord
	quotes                  map[int32]backtest.Quote
	pending, previous       *fportfolio.TargetPortfolio
	sequence                uint64
	generation              uint64
	lastDecision, lastClock int64
	stopped                 bool
	dashboardBuilderBusy    bool // guarded by mu, including the interval after a failed build
	warmRows                map[fcore.StreamKey][]fstore.VersionRecord
	lastWarmGrid            int64
	warmGridCount           int
	liveStarted             bool
	grid                    fcore.GridClock // the decision grid: where a bar of the decision timeframe closes
}

func NewLive(ctx context.Context, c Config, sink Sink, clock func() int64, out Output) (*Live, error) {
	var err error
	c, err = CloneConfig(c)
	if err != nil {
		return nil, err
	}
	c.Snapshot = fcore.CloneSnapshotSpec(c.Snapshot)
	c.Snapshot.TrackedQuotesOnly = true
	// Live lineage is supplied by the provider context, never archival paths.
	c.Chunks = nil
	if sink == nil || clock == nil || c.DecisionInterval <= 0 || c.LatencyMS <= 0 || c.ExpiryMS <= c.LatencyMS {
		return nil, errors.New("runner: live requires account sink, real clock and execution window")
	}
	if _, ok := sink.(BudgetSource); !ok {
		return nil, errors.New("runner: live requires reconciled strategy NAV")
	}
	plan, combo, err := compileLiveDecision(c)
	if err != nil {
		return nil, err
	}
	c.Manifest.ExecutionMode = "trade"
	c.Manifest.LatencyAssumption = fmt.Sprintf("live completion clock; observable event after decision+%dms", c.LatencyMS)
	if c.Observers == nil {
		c.Observers = &RunObservers{}
	}
	if c.Fin, err = resolveFinSource(ctx, c.InputConfig, plan, true); err != nil {
		return nil, err
	}
	engine, err := newDecisionEngine(c, plan, combo)
	if err != nil {
		return nil, err
	}
	policy, err := newPolicyRun(c, combo.Columns...)
	if err != nil {
		engine.close()
		return nil, err
	}
	if policy == nil {
		if d := c.Manifest.Portfolio.EffectiveDriftThreshold(); d > 0 {
			if account, ok := sink.(*faccount.AccountSink); ok {
				account.DriftThreshold = d
			}
		}
	}
	if policy != nil {
		if _, ok := sink.(PolicySink); !ok {
			engine.close()
			return nil, errors.New("runner: live policy requires allocation-capable account sink")
		}
	}
	life, cancel := context.WithCancel(ctx)
	l := &Live{grid: c.GridClock(), c: c, sink: sink, out: out, clock: clock, engine: engine, policy: policy, rows: map[fcore.StreamKey]fstore.VersionRecord{}, quotes: map[int32]backtest.Quote{}, ctx: life, cancel: cancel, joined: make(chan struct{})}
	l.bindStep()
	return l, nil
}

// bindStep wires the shared round-step kernel to this Live's configuration,
// sink, output and decision engine.
func (l *Live) bindStep() {
	l.k = roundStep{c: &l.c, sink: l.sink, out: l.out, engine: l.engine, policy: l.policy, live: true}
}
func (l *Live) Inputs() []fcore.InputSpec             { return l.engine.plan.Inputs() }
func (l *Live) ScopedInputs() []fcore.ScopedInputSpec { return l.engine.plan.ScopedInputs() }

// ExecutionOwnsFunding separates account settlement from model inputs. A hub
// strategy may still explicitly subscribe to funding data in its factor DAG.
func (l *Live) ExecutionOwnsFunding() bool {
	account, ok := l.sink.(*faccount.AccountSink)
	if !ok {
		return false
	}
	owner, ok := account.Application.(interface{ ExecutionOwnsFunding() bool })
	return ok && owner.ExecutionOwnsFunding()
}

// SharesComputation reports actual mutable session aliasing, rather than
// rejecting unrelated sessions that happen to use the same group container.
func (l *Live) SharesComputation(other *Live) bool {
	return l != nil && other != nil && l.engine.session == other.engine.session
}

// ValidateWarmup proves that startup history advanced complete decision
// snapshots through the plan's lookback and startup boundary. Successful
// individual Warmup calls may only have buffered an incomplete snapshot.
func (l *Live) ValidateWarmup(anchorMS int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped || l.liveStarted {
		return errors.New("runner: warmup readiness must precede live intake")
	}
	needed := l.engine.plan.WarmupLength()
	if needed == 0 {
		return nil
	}
	if anchorMS < l.c.DecisionDelayMS {
		return errors.New("runner: startup history has no eligible decision boundary")
	}
	through, ok := l.grid.Floor(anchorMS - l.c.DecisionDelayMS)
	if !ok {
		return errors.New("runner: startup time lies outside the decision calendar")
	}
	if l.warmGridCount < needed || l.lastWarmGrid != through {
		return fmt.Errorf("runner: startup history incomplete: completed %d decision grids (need %d), through %d (need %d)", l.warmGridCount, needed, l.lastWarmGrid, through)
	}
	return nil
}

// InheritAdmission carries monotonic target identity to a freshly warmed
// successor. The subscription owner must hold the old generation's callback
// boundary; the old engine remains usable if candidate preparation fails.
func (l *Live) InheritAdmission(previous *Live) error {
	if previous == nil || previous == l {
		return errors.New("runner: distinct live successor required")
	}
	previous.mu.Lock()
	defer previous.mu.Unlock()
	l.mu.Lock()
	defer l.mu.Unlock()
	if previous.stopped || l.stopped || l.liveStarted || l.sequence != 0 || l.c.StrategyID != previous.c.StrategyID || l.c.AccountID != previous.c.AccountID {
		return errors.New("runner: incompatible or already admitted live successor")
	}
	l.sequence = previous.sequence
	l.lastDecision = previous.lastDecision
	if previous.policy != nil {
		if l.policy == nil || l.engine.manifest.StrategyHash() != previous.engine.manifest.StrategyHash() {
			return errors.New("runner: live policy upgrade requires explicit checkpoint migration")
		}
		l.policy.state = append([]byte(nil), previous.policy.state...)
		l.policy.version = previous.policy.version
		l.policy.previous = previous.policy.previous
		l.policy.sequence = previous.policy.sequence
		l.policy.riskTracker = previous.policy.riskTracker.clone()
		l.policy.lastBeta = maps.Clone(previous.policy.lastBeta)
		l.policy.lastBarGrid = previous.policy.lastBarGrid
		l.policy.lastBarClose = maps.Clone(previous.policy.lastBarClose)
		l.policy.lastBarHigh = maps.Clone(previous.policy.lastBarHigh)
		l.policy.lastBarLow = maps.Clone(previous.policy.lastBarLow)
	}
	if previous.previous != nil {
		targets := previous.previous.Targets()
		retained := l.ExecutionSIDs()
		removed := false
		for sid := range targets {
			if !slices.Contains(retained, sid) {
				delete(targets, sid)
				removed = true
			}
		}
		inherited, err := fportfolio.NewTargetPortfolio(previous.previous.Spec(), targets)
		if err != nil {
			return err
		}
		if nextAccount, ok := l.sink.(*faccount.AccountSink); ok {
			if previousAccount, wasAccount := previous.sink.(*faccount.AccountSink); wasAccount && previousAccount == nextAccount {
				if removed {
					return errors.New("runner: execution scope removal requires a fresh AccountSink wrapper")
				}
			} else {
				nextAccount.InheritPrevious(inherited)
			}
		}
		l.previous = inherited
	}
	return nil
}
func (l *Live) HasSID(sid int32) bool { return l.c.Snapshot.SIDMap[sid] != "" }
func (l *Live) FundingSIDs() []int32 {
	seen := map[int32]bool{}
	for _, sid := range l.ExecutionSIDs() {
		seen[sid] = true
	}
	if account, ok := l.sink.(*faccount.AccountSink); ok {
		for sid := range account.FundingInstruments {
			seen[sid] = true
		}
	}
	sids := make([]int32, 0, len(seen))
	for sid := range seen {
		sids = append(sids, sid)
	}
	slices.Sort(sids)
	return sids
}
func (l *Live) HasFundingSID(sid int32) bool { return slices.Contains(l.FundingSIDs(), sid) }

// InstrumentForSID resolves the actual execution identity, which may differ
// from the market-data symbol. Account-level funding SIDs use their own map.
func (l *Live) InstrumentForSID(sid int32) (ledger.Instrument, bool) {
	if account, ok := l.sink.(*faccount.AccountSink); ok {
		if instrument, exists := account.FundingInstruments[sid]; exists {
			return instrument, true
		}
		if instrument, exists := account.Instruments[sid]; exists {
			return instrument, true
		}
	}
	instrument, exists := l.c.Execution.Instruments[sid]
	return instrument, exists
}

// DataSIDs returns the inference inputs consumed by live. Evaluation-only
// members belong to the replay research consumer, which live does not run;
// subscribing them as required would make absent labels block real trading.
func (l *Live) DataSIDs() []int32 {
	u := l.c.Snapshot.Universe
	ids := append(append([]int32{}, u.Investable...), u.Reference...)
	for _, sym := range l.engine.plan.ReferenceSymbols() {
		if sid, ok := l.c.Snapshot.ResolveSymbolSID(sym); ok {
			ids = append(ids, sid)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return slices.Compact(ids)
}

func (l *Live) ExecutionSIDs() []int32 {
	u := l.c.Snapshot.Universe
	ids := append([]int32{}, u.Tracked...)
	if scope := l.policyScope.Load(); scope != nil {
		ids = append(ids, (*scope)...)
	}
	for _, sid := range u.Investable {
		if slices.Contains(u.Tradable, sid) {
			ids = append(ids, sid)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return slices.Compact(ids)
}

// Warmup ingests provider history without quoting, posting funding, budgeting,
// or admitting targets. SID-major startup history is buffered per declared
// stream, bounded by its DAG warmup length, then advanced at complete grids.
func (l *Live) Warmup(ctx context.Context, r fstore.VersionRecord) error {
	l.workMu.Lock()
	defer l.workMu.Unlock()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped || l.liveStarted {
		return errors.New("runner: historical warmup cannot follow live decisions")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	now := l.clock()
	if now < l.lastClock {
		return errors.New("runner: live clock moved backwards during warmup")
	}
	l.lastClock = now
	if r.IngestedAt > now || r.AvailableAt > now || r.EventTime > now || l.c.Snapshot.SIDMap[r.Series.Sid] == "" {
		return errors.New("runner: unavailable/undeclared warmup observation")
	}
	input := l.warmupInput(r)
	if input == nil {
		return nil
	}
	if input.AsOfLatest && input.TimeFrame != "event" && !r.Series.Closed {
		return nil
	}
	r, err := fstore.CloneVersionRecord(r)
	if err != nil {
		return err
	}
	if err := l.bufferWarmRecord(r, input); err != nil {
		return err
	}
	if err := l.advanceWarmGrids(now); err != nil {
		return err
	}
	l.pruneWarmRows()
	return nil
}

// warmupInput returns a copy of the plan input the record belongs to, or nil.
func (l *Live) warmupInput(r fstore.VersionRecord) *fcore.InputSpec {
	for _, in := range l.engine.plan.Inputs() {
		if in.Source == r.Series.Source && in.TimeFrame == r.Series.TimeFrame {
			copy := in
			return &copy
		}
	}
	return nil
}

// bufferWarmRecord appends r to its stream buffer, rejecting duplicate
// revisions and overflow of the declared warmup bound. Requires l.mu.
func (l *Live) bufferWarmRecord(r fstore.VersionRecord, input *fcore.InputSpec) error {
	if l.warmRows == nil {
		l.warmRows = make(map[fcore.StreamKey][]fstore.VersionRecord)
	}
	key := fcore.StreamKey{SID: r.Series.Sid, Source: r.Series.Source, TimeFrame: r.Series.TimeFrame}
	for _, old := range l.warmRows[key] {
		if old.EventTime == r.EventTime && old.Revision == r.Revision {
			return errors.New("runner: duplicate warmup revision requires explicit reconciliation")
		}
	}
	if len(l.warmRows[key]) >= max(1, input.WarmupLength)+1 {
		return errors.New("runner: declared warmup history bound exceeded")
	}
	l.warmRows[key] = append(l.warmRows[key], r)
	return nil
}

// advanceWarmGrids warms the session on every newly complete decision grid in
// order. Requires l.mu held; it is released around the session call.
func (l *Live) advanceWarmGrids(now int64) error {
	grids := make(map[int64]bool)
	all := make([]fstore.VersionRecord, 0)
	for _, records := range l.warmRows {
		for _, row := range records {
			all = append(all, row)
			if row.Series.Closed && row.EventTime > l.lastWarmGrid && l.grid.IsGrid(row.EventTime) {
				grids[row.EventTime] = true
			}
		}
	}
	ordered := make([]int64, 0, len(grids))
	for grid := range grids {
		ordered = append(ordered, grid)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	for _, grid := range ordered {
		spec := l.c.Snapshot
		spec.GridTime = grid
		spec.DecisionTime = now
		spec.ReplayTime = now
		reqs, err := requirements(l.engine.plan, spec, grid)
		if err != nil {
			return err
		}
		snapshot, err := fcore.Freeze(spec, all, reqs)
		if err != nil {
			return err
		}
		if !snapshot.Status().Ready {
			break
		}
		l.mu.Unlock()
		if l.engine.shared != nil {
			l.engine.shared.mu.Lock()
		}
		err = l.engine.session.Warmup(snapshot)
		if l.engine.shared != nil {
			l.engine.shared.mu.Unlock()
		}
		l.mu.Lock()
		if l.stopped {
			return fcore.ErrRoundStale
		}
		if l.liveStarted {
			return errors.New("runner: live intake started during historical warmup")
		}
		if err != nil {
			return err
		}
		if l.policy != nil {
			l.policy.observeSnapshot(l.c, l.engine.plan, snapshot, nil, nil, grid, now)
		}
		l.lastWarmGrid = grid
		l.warmGridCount++
	}
	return nil
}

// pruneWarmRows drops buffered rows at or before the last warmed grid, keeping
// the newest of them per stream as the live row.
func (l *Live) pruneWarmRows() {
	for key, records := range l.warmRows {
		var keep []fstore.VersionRecord
		var latest *fstore.VersionRecord
		for _, row := range records {
			if row.EventTime > l.lastWarmGrid {
				keep = append(keep, row)
			} else if latest == nil || row.EventTime > latest.EventTime || row.EventTime == latest.EventTime && row.Revision > latest.Revision {
				copy := row
				latest = &copy
			}
		}
		if latest != nil {
			keep = append(keep, *latest)
			l.rows[key] = *latest
		}
		l.warmRows[key] = keep
	}
}
func (l *Live) Observe(ctx context.Context, r fstore.VersionRecord) error {
	l.mu.Lock()
	if l.stopped {
		l.mu.Unlock()
		return errors.New("runner: live stopped")
	}
	now := l.clock()
	if now < l.lastClock {
		l.mu.Unlock()
		return errors.New("runner: live clock moved backwards")
	}
	if err := ctx.Err(); err != nil {
		l.mu.Unlock()
		return err
	}
	if r.AvailableAt > now || r.IngestedAt > now || r.EventTime > now {
		l.mu.Unlock()
		return errors.New("runner: live record not observable")
	}
	isFunding := !l.ExecutionOwnsFunding() && r.Series.Source == l.c.FundingSource && l.c.Manifest.Costs.FundingPolicy == "required-stream" && l.HasFundingSID(r.Series.Sid)
	if !l.HasSID(r.Series.Sid) && !isFunding {
		l.mu.Unlock()
		return errors.New("runner: undeclared live SID")
	}
	copy, err := fstore.CloneVersionRecord(r)
	if err != nil {
		l.mu.Unlock()
		return err
	}
	if isFunding {
		if len(l.funding) >= max(1, l.c.MaxPending) {
			l.mu.Unlock()
			return errors.New("runner: pending funding bound exceeded")
		}
		l.funding = append(l.funding, copy)
	}
	l.lastClock = now
	l.liveStarted = true
	l.warmRows = nil
	u := l.c.Snapshot.Universe
	executionSID := slices.Contains(u.Tracked, r.Series.Sid) || slices.Contains(u.Investable, r.Series.Sid) && slices.Contains(u.Tradable, r.Series.Sid)
	if l.policy != nil {
		executionSID = slices.Contains(l.ExecutionSIDs(), r.Series.Sid)
	}
	if r.Series.Source == l.c.Prices.Source && r.Series.TimeFrame == l.c.Prices.TimeFrame && executionSID {
		n := fcore.Number(r.Series.Values, l.c.Prices.Field)
		if n.Validity == fcore.Valid && n.Value > 0 {
			q := withSpread(backtest.Quote{AtMS: r.EventTime, AvailableAt: max(r.AvailableAt, r.IngestedAt), Price: n.Value}, r.Series.Values)
			if old, ok := l.quotes[r.Series.Sid]; !ok || old.AtMS <= q.AtMS {
				l.quotes[r.Series.Sid] = q
				if l.quoteUpdates == nil {
					l.quoteUpdates = map[int32]backtest.Quote{}
				}
				l.quoteUpdates[r.Series.Sid] = q
			}
		}
	}
	for _, in := range l.engine.plan.Inputs() {
		if l.HasSID(r.Series.Sid) && r.Series.Source == in.Source && r.Series.TimeFrame == in.TimeFrame {
			if in.AsOfLatest && in.TimeFrame != "event" && !r.Series.Closed {
				continue
			}
			key := fcore.StreamKey{SID: r.Series.Sid, Source: r.Series.Source, TimeFrame: r.Series.TimeFrame}
			old, ok := l.rows[key]
			if !ok || r.EventTime > old.EventTime || r.EventTime == old.EventTime && r.Revision > old.Revision {
				l.rows[key] = copy
			}
		}
	}
	// Intake finishes even while computation/output/account I/O is occupied.
	if !l.workMu.TryLock() {
		l.mu.Unlock()
		return nil
	}
	l.work.Add(1)
	l.mu.Unlock()
	defer l.workMu.Unlock()
	defer l.work.Done()
	ctx, cancel := l.workContext(ctx)
	defer cancel()
	return l.process(ctx)
}
func (l *Live) workContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(l.ctx, cancel)
	return ctx, func() { stop(); cancel() }
}
func (l *Live) process(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	quotes := copyQuotes(l.quoteUpdates)
	funding := append([]fstore.VersionRecord(nil), l.funding...)
	now := l.clock()
	l.mu.Unlock()
	if observer, ok := l.sink.(QuoteObserver); ok {
		for sid, q := range quotes {
			if err := observer.ObserveQuote(ctx, sid, q, now); err != nil {
				return err
			}
			l.mu.Lock()
			if l.quoteUpdates[sid] == q {
				delete(l.quoteUpdates, sid)
			}
			l.mu.Unlock()
		}
	}
	for _, r := range funding {
		handled := false
		if observer, ok := l.sink.(interface {
			ObserveFundingRecord(context.Context, fstore.VersionRecord, int64) error
		}); ok {
			if account, ok := l.sink.(*faccount.AccountSink); !ok || account.AuthoritativeFunding {
				if err := observer.ObserveFundingRecord(ctx, r, now); err != nil {
					return err
				}
				handled = true
			}
		}
		if !handled {
			observer, ok := l.sink.(FundingObserver)
			if !ok {
				return errors.New("runner: live sink cannot reconcile funding")
			}
			n := fcore.Number(r.Series.Values, "rate")
			if n.Validity != fcore.Valid {
				return errors.New("runner: invalid live funding rate")
			}
			if err := observer.ObserveFunding(ctx, backtest.Funding{ID: fmt.Sprintf("%s:%d:%d", r.Series.Source, r.Series.Sid, r.EventTime), SID: r.Series.Sid, AtMS: r.EventTime, AvailableAt: r.AvailableAt, Rate: n.Value}, now); err != nil {
				return err
			}
		}
		l.mu.Lock()
		l.funding = l.funding[1:]
		l.mu.Unlock()
	}
	return l.settle(ctx, l.clock())
}

// settle executes the pending target or policy proposal against the quotes
// visible now: the live counterpart of replayRun.settle, with state transitions
// under mu and a stale check after the account was touched.
func (l *Live) settle(ctx context.Context, now int64) error {
	if l.policy != nil {
		return l.settlePolicy(ctx, now)
	}
	l.mu.Lock()
	if l.stopped {
		l.mu.Unlock()
		return fcore.ErrRoundStale
	}
	p := l.pending
	if p == nil {
		l.mu.Unlock()
		return nil
	}
	sp := p.Spec()
	if now >= sp.ExpireAt {
		l.pending = nil
		l.mu.Unlock()
		return nil
	}
	if now < sp.ExecutableAt {
		l.mu.Unlock()
		return nil
	}
	previous := l.previous
	quotes := copyQuotes(l.quotes)
	l.mu.Unlock()
	effective, ready, err := l.k.targetsReady(ctx, p, previous, quotes, now)
	if err != nil || !ready {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	executed, err := l.k.commitTargets(ctx, p, effective, quotes, now)
	if err != nil {
		return err
	}
	l.mu.Lock()
	l.previous = executed
	if l.pending == p {
		l.pending = nil
	}
	stopped := l.stopped
	l.mu.Unlock()
	if stopped {
		return fcore.ErrRoundStale
	}
	return l.k.targetAccepted(ctx, p, now)
}

// Flush is called after the provider drains the timestamp. An incomplete
// barrier preserves the prior position and accepts a later flush of that round.
func (l *Live) prepareRound(decision, cutoff int64) (fcore.SnapshotSpec, fcore.RoundToken, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var token fcore.RoundToken
	spec := l.c.Snapshot
	if l.stopped {
		return spec, token, fcore.ErrRoundStale
	}
	now := l.clock()
	if now < l.lastClock {
		return spec, token, errors.New("runner: live clock moved backwards")
	}
	l.lastClock = now
	if decision <= l.lastDecision {
		return spec, token, nil
	}
	if decision > now || now >= decision+l.c.ExpiryMS {
		return spec, token, fcore.ErrRoundExpired
	}
	if cutoff == 0 {
		cutoff = now
	}
	if cutoff < decision || cutoff > now {
		return spec, token, errors.New("runner: invalid live publication cutoff")
	}
	spec.GridTime = decision
	spec.DecisionTime = cutoff
	spec.ReplayTime = cutoff
	needs, err := requirements(l.engine.plan, spec, decision)
	if err != nil {
		return spec, token, err
	}
	token, err = l.barrier.Begin(l.ctx, l.engine.plan.Hash(), spec, needs, decision+l.c.ExpiryMS)
	if err != nil {
		return spec, token, err
	}
	l.generation = token.Generation
	for _, need := range needs {
		if r, ok := l.rows[fcore.StreamKey{SID: need.SID, Source: need.Source, TimeFrame: need.TimeFrame}]; ok {
			if err = l.barrier.Observe(token, r, now); err != nil {
				return spec, token, err
			}
		}
	}
	return spec, token, nil
}
func (l *Live) Flush(ctx context.Context, decision int64) error {
	return l.FlushAt(ctx, decision, 0)
}

// FlushAt fixes one provider batch's publication cutoff across compatible
// consumers. The real clock still controls deadline and stale-work checks.
func (l *Live) FlushAt(ctx context.Context, decision, cutoff int64) error {
	l.mu.Lock()
	if l.stopped {
		l.mu.Unlock()
		return fcore.ErrRoundStale
	}
	l.work.Add(1)
	l.mu.Unlock()
	defer l.work.Done()
	spec, token, err := l.prepareRound(decision, cutoff)
	if err != nil {
		return err
	}
	if token.Generation == 0 {
		return nil
	}
	l.workMu.Lock()
	defer l.workMu.Unlock()
	ctx, cancel := l.workContext(ctx)
	defer cancel()
	if err := l.process(ctx); err != nil {
		return err
	}
	if l.engine.shared != nil {
		l.engine.shared.mu.Lock()
	}
	frame, err := l.barrier.Compute(token, l.engine.session, l.clock)
	if l.engine.shared != nil {
		l.engine.shared.mu.Unlock()
	}
	if errors.Is(err, fcore.ErrSnapshotIncomplete) {
		if l.policy != nil {
			return l.monitorPolicy(ctx, spec.Universe, decision, token)
		}
		return nil
	}
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	frame, diag, err := l.engine.combine(frame, spec.Universe, nil)
	if err != nil {
		return err
	}
	completed := l.clock()
	if completed >= decision+l.c.ExpiryMS {
		return fcore.ErrRoundExpired
	}
	nav, err := l.sink.(BudgetSource).StrategyNAV(ctx, completed)
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	l.sequence++
	sequence := l.sequence
	l.dashboardBuilderBusy = true
	l.mu.Unlock()
	pl, err := l.k.plan(ctx, frame, spec.Universe, sequence, nav, completed, decision+l.c.ExpiryMS)
	if err != nil {
		return err
	}
	if l.policy != nil {
		return l.proposePolicyRound(ctx, frame, spec.Universe, pl, completed, decision, token, diag)
	}
	p := pl.ideal
	diag = append(diag, pl.diags...)
	if l.clock() >= decision+l.c.ExpiryMS {
		return fcore.ErrRoundExpired
	}
	if l.out != nil {
		if err = l.out.Decision(fcore.CloneFrame(frame), p, diag); err != nil {
			return err
		}
	}
	if _, err = l.barrier.Context(token); err != nil {
		return err
	}
	l.mu.Lock()
	if l.stopped || l.generation != token.Generation {
		l.mu.Unlock()
		return fcore.ErrRoundStale
	}
	if l.clock() >= decision+l.c.ExpiryMS {
		l.mu.Unlock()
		return fcore.ErrRoundExpired
	}
	l.lastDecision = decision
	l.dashboardBuilderBusy = false
	if p != nil {
		l.pending = p
	}
	l.mu.Unlock()
	return l.process(ctx)
}

// Stop closes intake and cancels account I/O without waiting on callbacks.
func (l *Live) Stop() {
	l.mu.Lock()
	l.stopped = true
	l.pending = nil
	l.policyPending = nil
	l.cancel()
	l.barrier.Stop()
	l.mu.Unlock()
}

// Join follows Stop; callbacks that ignore cancellation may outlive its deadline.
func (l *Live) Join(ctx context.Context) error {
	l.mu.Lock()
	stopped := l.stopped
	l.mu.Unlock()
	if !stopped {
		return errors.New("runner: Join requires stopped intake")
	}
	l.joinOnce.Do(func() {
		goroutine.Go(ctx, "runner.Live.Join", func() {
			l.work.Wait()
			l.workMu.Lock()
			l.workMu.Unlock()
			l.barrier.Join()
			l.engine.close()
			close(l.joined)
		})
	})
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-l.joined:
		return nil
	}
}
