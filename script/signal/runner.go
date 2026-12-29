package signal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"hash/fnv"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/pkg/sched"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg/log"
	"github.com/banbox/banexg/utils"
	"github.com/banbox/cron/v3"
	"go.uber.org/zap"
)

// Options configure a Runner. Zero values select the defaults noted.
type Options struct {
	Env Env
	// EnvFor, when set, resolves the environment per activation (account); it
	// replaces Env.
	EnvFor func(Activation) Env
	Clock  func() int64 // ms; required
	Reader BarReader    // closed-bar source for bar triggers
	// History reads a past window at once (no settling delay), for the downtime report of a rule host; nil: Reader.
	History BarReader
	Data    script.DataReader
	// NewData, when set, builds a fresh reader per call (row budgets are per
	// reader) and takes precedence over Data.
	NewData func() script.DataReader
	Query   script.Querier
	// QueryFor, when set, builds ctx.query for an activation (bound to its account) and takes precedence over Query.
	QueryFor func(Activation) script.Querier
	// Indicators, when set, builds ctx.ta over the closed bars of a call (stratjs.BarsTA in live wiring).
	Indicators func(symbol, tf string, bars []map[string]any) any
	// KV persists ctx.kv; nil keeps it in memory.
	KV     KVStore
	Notify NotifySink
	// Intents receives authorized trade intents. Nil drops them (counted as blocked).
	Intents  IntentSink
	Failures FailureReporter
	// Unavailable, when set, reports that a service the rules' account needs is known to be away.
	Unavailable func() bool
	State       StateStore
	// Scheduler runs cron triggers. Its callbacks only enqueue a job; the
	// script itself runs on the entry worker, never inside the cron goroutine.
	Scheduler sched.Scheduler
	// Confirm is script.Confirm in live wiring. Nil means "confirmation required".
	Confirm func(script.Operation) script.ConfirmDecision
	// PreAuth reports whether a valid, human-created pre-authorization rule
	// covers spec on its real account (with a summary for the preview). Nil
	// keeps real accounts blocked. Per-intent limits are enforced by the sink.
	PreAuth func(spec Spec) (ok bool, summary string)
	// Paused returns a non-empty reason while every trade intent must be held
	// back (kill switch). Refusals never count as script failures.
	Paused func() string
	// OnRollback runs (in its own goroutine) after the failure reporter rolled
	// a script back, so the owner can re-read the enabled set and call Sync.
	OnRollback func()
	// Market serves ctx.data.ticker/funding and the stop guard's breach check.
	Market script.MarketReader
	// Journal, when set, records every firing, intent outcome and state change.
	Journal EventJournal
	// Ledger persists de-duplication keys, firing limits and pending stop guards (default in memory).
	Ledger LedgerStore
	// AccountLimits, when set, caps the entries of all scripts of this runner per account and day.
	AccountLimits *AccountLimits
	// Managed runs site-managed rules: testnet counts as no real money and entries carry max_leverage.
	Managed bool
	// CatchUp, when true for a newly applied spec, makes its bar trigger also evaluate the bar that closed last,
	// which was missed while the process was down.
	CatchUp func(Spec) bool
	// OnTick runs after every trigger check.
	OnTick func(nowMS int64)
	// OnRun, when set, receives the report of every executed trigger (not of jobs dropped by a full queue or
	// cancelled with their script). It runs on the script's worker and must not block.
	OnRun func(RunReport)

	MaxConcurrent    int           // scripts running at the same time (4)
	RunTimeout       time.Duration // budget of one script call (5s)
	DataWait         time.Duration // how long a trigger waits for its closed bar (20s)
	DataRetry        time.Duration // poll interval while waiting (500ms)
	TickInterval     time.Duration // trigger check interval (500ms); <0 disables the driver
	NotifyInterval   time.Duration // min gap between notices of one script+symbol (60s)
	MaxIntentsPerRun int           // intents accepted per call (3)
	QueueSize        int           // pending triggers per script (64)
	DelayMS          int64         // bar close grace, default core.DelayBatchMS
	// StopWait is how long Remove and Stop wait for a running call to unwind (10s); after it the call is abandoned:
	// it keeps its goroutine but its effects are dropped.
	StopWait time.Duration
}

func (o *Options) defaults() {
	if o.MaxConcurrent <= 0 {
		o.MaxConcurrent = 4
	}
	if o.RunTimeout <= 0 {
		o.RunTimeout = 5 * time.Second
	}
	if o.DataWait <= 0 {
		o.DataWait = 20 * time.Second
	}
	if o.DataRetry <= 0 {
		o.DataRetry = 500 * time.Millisecond
	}
	if o.TickInterval == 0 {
		o.TickInterval = 500 * time.Millisecond
	}
	if o.NotifyInterval == 0 {
		o.NotifyInterval = time.Minute
	}
	if o.MaxIntentsPerRun <= 0 {
		o.MaxIntentsPerRun = 3
	}
	if o.QueueSize <= 0 {
		o.QueueSize = 64
	}
	if o.StopWait <= 0 {
		o.StopWait = 10 * time.Second
	}
	if o.DelayMS <= 0 {
		o.DelayMS = core.DelayBatchMS
	}
	if o.State == nil {
		o.State = NewMemStateStore()
	}
	if o.KV == nil {
		o.KV = NewFileKVStore("")
	}
	if o.Ledger == nil {
		o.Ledger = &MemLedger{}
	}
}

type triggerKind = TriggerKind

const (
	triggerBar  = TriggerBar
	triggerCron = TriggerCron
)

type job struct {
	kind      triggerKind
	pair, tf  string
	open, end int64
	order     *OrderEvent // order trigger only
	skipCall  bool        // only record the outcome of an entry this script submitted
}

type entry struct {
	id     string
	spec   atomic.Pointer[Spec]
	jobs   chan job
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	mu       sync.Mutex // tfs, pairs, lastEnd, cron
	tfs      []string
	pairs    []string
	nextTick int64
	queued   map[string]bool // symbols with a tick job waiting: ticks never pile up
	seen     map[string]bool // order events already queued
	expired  bool            // the expiry was recorded
	barRows  map[string]barCache
	lastEnd  map[string]int64
	cronSpec string
	cronID   cron.EntryID
	hasCron  bool
	cronOn   atomic.Bool  // cron callback liveness flag
	cronBusy atomic.Bool  // a cron job is queued or running (runGate semantics)
	cronLeft atomic.Int32 // cron jobs of the current fan-out not finished yet

	runs, failures, skipped, dropped atomic.Int64
	notices, suppressed              atomic.Int64
	starved                          atomic.Int64 // calls in a row the host had no time for
	exempt                           exemption    // bounds the calls not counted against the script; guarded by statMu
	intents, blocked                 atomic.Int64
	statMu                           sync.Mutex
	lastRunMS                        int64
	lastOK                           bool
	lastErr                          string
	lastDur                          time.Duration
}

// Runner runs enabled signal scripts. Each script is serial (one worker); different scripts run
// concurrently up to MaxConcurrent. A failing or slow script never blocks others.
type Runner struct {
	opt    Options
	ctx    context.Context
	cancel context.CancelFunc
	sem    chan struct{}
	thr    *throttle
	wg     sync.WaitGroup
	// completed counts the calls of all rules that ran to the end
	completed atomic.Int64

	mu      sync.Mutex
	entries map[string]*entry
	closed  bool

	onWould func(script.Intent) // replay: sees every dry-run intent
	// onRefused sees every intent policy did not let through (replay)
	onRefused func(script.Intent, string)

	lmu       sync.Mutex       // account ledger, stop guards, limits and recent event keys
	recent    map[string]int64 // event de-duplication
	guardBusy atomic.Bool
	nextGuard atomic.Int64
}

type barCache struct {
	open int64
	rows []map[string]any
}

// New creates a Runner and starts its trigger driver.
func New(opt Options) (*Runner, error) {
	if opt.Clock == nil {
		return nil, errors.New("scriptsignal: Clock is required")
	}
	opt.defaults()
	ctx, cancel := context.WithCancel(context.Background())
	r := &Runner{
		opt: opt, ctx: ctx, cancel: cancel, sem: make(chan struct{}, opt.MaxConcurrent),
		thr: newThrottle(opt.NotifyInterval.Milliseconds()), entries: map[string]*entry{}, recent: map[string]int64{},
	}
	if opt.TickInterval > 0 {
		r.wg.Add(1)
		goroutine.Detached("signal.New", func() { r.drive() })
	}
	return r, nil
}

func (r *Runner) drive() {
	defer r.wg.Done()
	t := time.NewTicker(r.opt.TickInterval)
	defer t.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-t.C:
			r.tick(r.opt.Clock())
		}
	}
}

// Stop cancels every running script, removes cron entries and waits for all
// goroutines. It is idempotent.
func (r *Runner) Stop() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		r.waitAll(time.After(r.opt.StopWait))
		return
	}
	r.closed = true
	list := make([]*entry, 0, len(r.entries))
	for _, e := range r.entries {
		list = append(list, e)
	}
	r.entries = map[string]*entry{}
	r.mu.Unlock()
	r.cancel()
	deadline := time.After(r.opt.StopWait)
	for _, e := range list {
		r.retire(e, deadline)
	}
	r.waitAll(deadline)
}

// waitAll waits for the runner's goroutines until deadline fires.
func (r *Runner) waitAll(deadline <-chan time.Time) {
	done := make(chan struct{})
	goroutine.Detached("signal.Runner.waitAll", func() {
		r.wg.Wait()
		close(done)
	})
	select {
	case <-done:
	case <-deadline:
		log.Error("script signal: a call did not stop in time, abandoned")
	}
}

func (r *Runner) spawn(fn func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	r.wg.Add(1)
	goroutine.Detached("signal.Runner.spawn", func() {
		defer r.wg.Done()
		fn()
	})
}

type entryProgram interface{ HasEntry(name string) bool }

// hasEntry reports whether the program defines name; unknown programs (test fakes) define all of them.
func hasEntry(spec Spec, name string) (defined, known bool) {
	if p, ok := spec.Prog.(entryProgram); ok {
		return p.HasEntry(name), true
	}
	return true, false
}

// resolveTriggers derives the bar timeframes and pairs of a spec and refuses every activation value the runner
// could not honour.
func resolveTriggers(spec Spec) (tfs, pairs []string, err error) {
	act := spec.Act
	tfs = slices.Clone(act.TimeFrames)
	pairs = slices.Clone(act.Pairs)
	if len(tfs) == 0 {
		tfs = slices.Clone(spec.Meta.TimeFrames)
	}
	for _, sub := range spec.Meta.Subs {
		if len(act.TimeFrames) == 0 && len(spec.Meta.TimeFrames) == 0 && sub.TimeFrame != "" {
			tfs = append(tfs, sub.TimeFrame)
		}
		if len(act.Pairs) == 0 && sub.Pair != "" {
			pairs = append(pairs, sub.Pair)
		}
	}
	tfs = dedup(tfs)
	pairs = dedup(pairs)
	for _, tf := range tfs {
		if _, err := TFMillis(tf); err != nil {
			return nil, nil, err
		}
	}
	if err := checkActivation(spec, pairs); err != nil {
		return nil, nil, err
	}
	onBar, known := hasEntry(spec, script.EntryOnBar)
	bar := onBar && len(tfs) > 0 && len(pairs) > 0
	if known {
		onTick, _ := hasEntry(spec, script.EntryOnTick)
		onOrder, _ := hasEntry(spec, script.EntryOnOrder)
		switch {
		case onBar && !bar && act.Cron == "":
			return nil, nil, errors.New("script has no trigger for onBar: set pairs and timeframes (or a cron schedule)")
		case !onBar && act.Cron != "":
			return nil, nil, errors.New("a cron schedule needs onBar")
		case onTick != (act.TickMS > 0):
			return nil, nil, errors.New("onTick and tick_ms go together")
		case onOrder != (len(act.OrderEvents) > 0):
			return nil, nil, errors.New("onOrder and order_events go together")
		}
	}
	if !bar && act.Cron == "" && act.TickMS == 0 && len(act.OrderEvents) == 0 {
		return nil, nil, errors.New("script has no trigger: set pairs and timeframes (or a cron schedule)")
	}
	return tfs, pairs, nil
}

// minTickMS is the fastest onTick interval.
const minTickMS = 1000

func checkActivation(spec Spec, pairs []string) error {
	act, lim := spec.Act, spec.Act.Limits
	if contains(pairs, PairsPositions) && len(pairs) != 1 {
		return errors.New(PairsPositions + " cannot be combined with other symbols")
	}
	if act.TickMS != 0 && (act.TickMS < minTickMS || len(pairs) == 0) {
		return fmt.Errorf("tick_ms needs symbols and an interval of at least %d", minTickMS)
	}
	for _, ev := range act.OrderEvents {
		if ev != OrderEnterFill && ev != OrderExitFill && ev != OrderEnterRejected {
			return fmt.Errorf("unknown order event %q (enter_fill, exit_fill, enter_rejected)", ev)
		}
	}
	if f := act.OrderFilter; f != nil && f.Side != "" && f.Side != "long" && f.Side != "short" {
		return fmt.Errorf("order_filter.side must be long or short, got %q", f.Side)
	}
	if lim.MaxLeverage < 0 || lim.MaxFires < 0 || lim.FireWindowSec < 0 || lim.CooldownSec < 0 || act.ExpiresMS < 0 || act.MaxCost < 0 {
		return errors.New("limits, max_cost and expires_ms cannot be negative")
	}
	if lim.MaxFires > 0 && lim.FireWindowSec <= 0 {
		return errors.New("max_fires needs fire_window_sec")
	}
	for name := range act.Params {
		if _, ok := spec.Meta.Params[name]; !ok {
			return fmt.Errorf("unknown param %q: not declared in meta.params", name)
		}
	}
	return nil
}

// TFMillis converts a timeframe to milliseconds; utils.TFToSecs panics on
// malformed input, which must never take the bot down when it comes from a
// remote command.
func TFMillis(tf string) (ms int64, err error) {
	defer func() {
		if p := recover(); p != nil {
			ms, err = 0, fmt.Errorf("invalid timeframe %q", tf)
		}
	}()
	secs := utils.TFToSecs(tf)
	if secs <= 0 {
		return 0, fmt.Errorf("invalid timeframe %q", tf)
	}
	return int64(secs) * 1000, nil
}

// alignTf is utils.AlignTfMSecs without its panic on implausible clocks.
func alignTf(ms, tfMS int64) int64 {
	if ms < 100000000000 || tfMS < 1000 {
		if tfMS <= 0 {
			return ms
		}
		return ms - ms%tfMS
	}
	return utils.AlignTfMSecs(ms, tfMS)
}

func dedup(in []string) []string {
	out := make([]string, 0, len(in))
	seen := map[string]bool{}
	for _, s := range in {
		if s != "" && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// Validate checks that spec has usable triggers without registering it.
func Validate(spec Spec) error {
	_, _, err := resolveTriggers(spec)
	return err
}

// running is the spec of a script the runner runs.
func (r *Runner) running(id string) (*Spec, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e := r.entries[id]; e != nil {
		return e.spec.Load(), true
	}
	return nil, false
}

// Apply adds or hot-updates one script without restarting anything. A running
// call keeps the version it started with; the next trigger uses the new one.
func (r *Runner) Apply(spec Spec) error {
	if spec.ID == "" || spec.Prog == nil {
		return errors.New("scriptsignal: spec needs an id and a program")
	}
	if spec.Act.TickMS > 0 && r.opt.TickInterval > 0 && time.Duration(spec.Act.TickMS)*time.Millisecond < r.opt.TickInterval {
		return fmt.Errorf("scriptsignal: tick_ms %d is below the runner resolution %s", spec.Act.TickMS, r.opt.TickInterval)
	}
	if len(spec.Act.OrderEvents) > 0 && r.querier(spec.Act) == nil {
		return errors.Join(ErrNotSupported, errors.New("order events need an account"))
	}
	tfs, pairs, err := resolveTriggers(spec)
	if err != nil {
		return err
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return errors.New("scriptsignal: runner stopped")
	}
	e := r.entries[spec.ID]
	isNew := e == nil
	if isNew {
		e = &entry{id: spec.ID, jobs: make(chan job, r.opt.QueueSize), done: make(chan struct{}), lastEnd: map[string]int64{},
			queued: map[string]bool{}, seen: map[string]bool{}, barRows: map[string]barCache{}}
		e.ctx, e.cancel = context.WithCancel(r.ctx)
		r.entries[spec.ID] = e
	}
	r.mu.Unlock()

	now := r.opt.Clock()
	cronErr := func() error {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.expired = false
		return r.reconfigure(e, tfs, pairs, spec, now, isNew && r.opt.CatchUp != nil && r.opt.CatchUp(spec))
	}()
	cp := spec
	e.spec.Store(&cp)
	if isNew {
		r.wg.Add(1)
		goroutine.Detached("signal.Runner.Apply", func() { r.work(e) })
	}
	return cronErr
}

func (r *Runner) reconfigure(e *entry, tfs, pairs []string, spec Spec, now int64, catchUp bool) error {
	for _, tf := range tfs {
		if _, ok := e.lastEnd[tf]; !ok {
			// never fire for bars that closed before activation
			tfMS := int64(utils.TFToSecs(tf)) * 1000
			e.lastEnd[tf] = alignTf(now-r.opt.DelayMS, tfMS)
			if catchUp {
				e.lastEnd[tf] -= tfMS
			}
		}
	}
	for tf := range e.lastEnd {
		if !slices.Contains(tfs, tf) {
			delete(e.lastEnd, tf)
		}
	}
	e.tfs, e.pairs = tfs, pairs
	return r.setCronLocked(e, spec.Act.Cron)
}

func (r *Runner) setCronLocked(e *entry, spec string) error {
	if spec == e.cronSpec {
		return nil
	}
	r.dropCronLocked(e)
	e.cronSpec = ""
	if spec == "" {
		return nil
	}
	if r.opt.Scheduler == nil {
		return errors.New("scriptsignal: no scheduler available for cron trigger")
	}
	e.cronOn.Store(true)
	live := &e.cronOn
	id, err := r.opt.Scheduler.AddFunc(spec, func() {
		if live.Load() {
			r.fireCron(e)
		}
	})
	if err != nil {
		e.cronOn.Store(false)
		return fmt.Errorf("invalid cron %q: %w", spec, err)
	}
	e.cronSpec, e.cronID, e.hasCron = spec, id, true
	return nil
}

func (r *Runner) dropCronLocked(e *entry) {
	// The scheduler interface cannot remove entries; the liveness flag turns a
	// removed entry's callback into a no-op, and a scheduler that supports
	// Remove releases it for real.
	if e.hasCron {
		e.cronOn.Store(false)
		if rm, ok := r.opt.Scheduler.(interface{ Remove(cron.EntryID) }); ok {
			rm.Remove(e.cronID)
		}
	}
	e.hasCron = false
}

// Remove stops one script and waits for its in-flight call to unwind.
func (r *Runner) Remove(id string) {
	r.mu.Lock()
	e := r.entries[id]
	delete(r.entries, id)
	r.mu.Unlock()
	if e != nil {
		r.retire(e, time.After(r.opt.StopWait))
	}
	r.thr.forget(id + "|")
}

// Purge forgets the persisted ctx.state and ctx.kv of a script that is gone for good.
func (r *Runner) Purge(id string) {
	_ = r.opt.State.Delete(id)
	_ = r.opt.KV.Delete(id)
}

func (r *Runner) retire(e *entry, deadline <-chan time.Time) {
	e.mu.Lock()
	r.dropCronLocked(e)
	e.mu.Unlock()
	e.cancel()
	select {
	case <-e.done:
	case <-deadline:
		log.Error("script signal: a removed script did not stop in time, abandoned", zap.String("script", e.id))
	}
}

// Sync makes the running set equal to specs (add, hot-update, remove).
func (r *Runner) Sync(specs []Spec) []error {
	want := map[string]bool{}
	var errs []error
	for _, s := range specs {
		want[s.ID] = true
		if err := r.Apply(s); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", s.ID, err))
		}
	}
	r.mu.Lock()
	var gone []string
	for id := range r.entries {
		if !want[id] {
			gone = append(gone, id)
		}
	}
	r.mu.Unlock()
	for _, id := range gone {
		r.Remove(id)
	}
	return errs
}

// Status returns the last-run snapshot of every script, sorted by id.
func (r *Runner) Status() []Status {
	r.mu.Lock()
	list := make([]*entry, 0, len(r.entries))
	for _, e := range r.entries {
		list = append(list, e)
	}
	r.mu.Unlock()
	out := make([]Status, 0, len(list))
	for _, e := range list {
		out = append(out, r.statusOf(e))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (r *Runner) statusOf(e *entry) Status {
	spec := e.spec.Load()
	e.mu.Lock()
	tfs, pairs, cron := slices.Clone(e.tfs), slices.Clone(e.pairs), e.cronSpec
	e.mu.Unlock()
	can, note := r.tradeAllowed(*spec)
	e.statMu.Lock()
	defer e.statMu.Unlock()
	return Status{
		ID: e.id, Hash: spec.Hash, Version: spec.Meta.Version, Pairs: pairs, TimeFrames: tfs, Cron: cron,
		CanTrade: can, TradeNote: note, Runs: e.runs.Load(), Failures: e.failures.Load(), Skipped: e.skipped.Load(),
		Dropped: e.dropped.Load(), Notices: e.notices.Load(), Suppressed: e.suppressed.Load(),
		Intents: e.intents.Load(), Blocked: e.blocked.Load(), LastRunMS: e.lastRunMS, LastOK: e.lastOK,
		LastErr: e.lastErr, LastDur: e.lastDur,
	}
}

// tick enqueues the jobs of every bar that closed (plus the grace delay) since the previous tick and of every
// interval trigger that is due, and checks the stop guards. It is called by the driver and directly by tests.
func (r *Runner) tick(nowMS int64) {
	for _, e := range r.list() {
		spec := e.spec.Load()
		if spec == nil || r.expire(e, spec, nowMS) {
			continue
		}
		type barFire struct {
			tf       string
			open, to int64
		}
		var bars []barFire
		due := false
		onBar, _ := hasEntry(*spec, script.EntryOnBar)
		e.mu.Lock()
		for _, tf := range e.tfs {
			tfMS := int64(utils.TFToSecs(tf)) * 1000
			end := alignTf(nowMS-r.opt.DelayMS, tfMS)
			if end <= e.lastEnd[tf] {
				continue
			}
			e.lastEnd[tf] = end
			if onBar {
				bars = append(bars, barFire{tf, end - tfMS, end})
			}
		}
		if spec.Act.TickMS > 0 && nowMS >= e.nextTick {
			e.nextTick, due = nowMS+spec.Act.TickMS, true
		}
		pairs, tfs := slices.Clone(e.pairs), slices.Clone(e.tfs)
		e.mu.Unlock()
		if len(bars) == 0 && !due {
			continue
		}
		pairs = r.symbols(spec, pairs)
		for _, b := range bars {
			for _, pair := range pairs {
				r.enqueue(e, job{kind: triggerBar, pair: pair, tf: b.tf, open: b.open, end: b.to})
			}
		}
		if !due {
			continue
		}
		tf := ""
		if len(tfs) > 0 {
			tf = tfs[0]
		}
		for _, pair := range pairs {
			e.mu.Lock()
			waiting := e.queued[pair]
			e.queued[pair] = true
			e.mu.Unlock()
			if !waiting && !r.enqueue(e, job{kind: TriggerTick, pair: pair, tf: tf, end: nowMS}) {
				e.mu.Lock()
				delete(e.queued, pair)
				e.mu.Unlock()
			}
		}
	}
	r.checkGuardsAsync(nowMS)
	if r.opt.OnTick != nil {
		r.opt.OnTick(nowMS)
	}
}

func (r *Runner) list() []*entry {
	r.mu.Lock()
	defer r.mu.Unlock()
	list := make([]*entry, 0, len(r.entries))
	for _, e := range r.entries {
		list = append(list, e)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].id < list[j].id })
	return list
}

func expired(spec *Spec, now int64) bool { return spec.Act.ExpiresMS > 0 && now >= spec.Act.ExpiresMS }

// expire records once that the activation ran out; an expired script is never triggered again.
func (r *Runner) expire(e *entry, spec *Spec, now int64) bool {
	if !expired(spec, now) {
		return false
	}
	e.mu.Lock()
	logged := e.expired
	e.expired = true
	e.mu.Unlock()
	if !logged {
		r.record(spec, Event{Kind: EventState, Level: "warn", Message: "expired", Detail: map[string]any{"state": "expired"}})
	}
	return true
}

// symbols resolves the $positions scope to the symbols with open orders the script can see.
func (r *Runner) symbols(spec *Spec, pairs []string) []string {
	if len(pairs) != 1 || pairs[0] != PairsPositions {
		return pairs
	}
	list, err := r.positions(r.ctx, spec)
	if err != nil {
		if r.stopping(err) {
			return nil
		}
		r.recordOnce("positions|"+spec.ID, spec, Event{Kind: EventFailed, Level: "error", Message: "cannot read positions: " + err.Error(),
			Detail: failureDetail("positions_unreadable", err)})
		return nil
	}
	out := make([]string, 0, len(list))
	for _, p := range list {
		out = append(out, p.Symbol)
	}
	out = dedup(out)
	sort.Strings(out)
	return out
}

// OnOrder offers one order change to the scripts triggered by it. It never blocks. A rejected entry also reaches
// every script of the account, so that the one that submitted it records the outcome.
func (r *Runner) OnOrder(ev OrderEvent) {
	r.nextGuard.Store(0)
	now := r.opt.Clock()
	if ev.Change == OrderExitFill && r.opt.Managed {
		// whatever rule caused it may be gone by now; not on the order manager's goroutine
		r.spawn(func() { r.noteClosed(ev) })
	}
	rejected := ev.Change == OrderEnterRejected
	for _, e := range r.list() {
		spec := e.spec.Load()
		if spec == nil || spec.Act.Account != ev.Account || r.expire(e, spec, now) {
			continue
		}
		e.mu.Lock()
		call := contains(spec.Act.OrderEvents, ev.Change) && spec.Act.OrderFilter.Match(ev.Order.Strategy, ev.Order.Short) &&
			(len(e.pairs) == 0 || e.pairs[0] == PairsPositions || contains(e.pairs, ev.Order.Symbol))
		key := fmt.Sprintf("%s|%d|%d|%g", ev.Change, ev.Order.ID, ev.Order.EnterAt, ev.Order.Amount)
		skip := e.seen[key] || !call && !rejected
		if !skip {
			if len(e.seen) > 1000 {
				clear(e.seen)
			}
			e.seen[key] = true
		}
		tf := ""
		if len(e.tfs) > 0 {
			tf = e.tfs[0]
		}
		e.mu.Unlock()
		if !skip {
			r.enqueue(e, job{kind: TriggerOrder, pair: ev.Order.Symbol, tf: tf, end: now, order: &ev, skipCall: !call})
		}
	}
}

// noteRejected records that an entry this script submitted ended without a fill. It runs on the script's worker,
// after the call that submitted the entry has saved its ledger.
func (r *Runner) noteRejected(e *entry, spec *Spec, j job) {
	od := j.order.Order
	var rl ruleLedger
	if err := r.opt.Ledger.Load(spec.ID, &rl); err != nil || rl.Opened[orderKey(od.ID)] == 0 {
		return
	}
	delete(rl.Opened, orderKey(od.ID))
	if err := r.opt.Ledger.Save(spec.ID, &rl); err != nil {
		log.Warn("script signal: save ledger fail", zap.String("script", spec.ID), zap.Error(err))
	}
	text := "entry rejected after submission: " + od.Reason
	r.record(spec, Event{Kind: EventFailed, Level: "error", Symbol: od.Symbol, OrderID: od.ID, SharedLot: od.SharedLot, Message: text,
		Detail: map[string]any{"code": "order_rejected", "action": script.ActionEnter, "rejected": true, "reason": od.Reason}})
	r.sendSystem(e, spec, j, "warn", text, "rejected")
}

func (r *Runner) fireCron(e *entry) {
	if !e.cronBusy.CompareAndSwap(false, true) {
		e.skipped.Add(1) // previous cron run still queued or running
		return
	}
	e.mu.Lock()
	pairs := slices.Clone(e.pairs)
	tf := ""
	if len(e.tfs) > 0 {
		tf = e.tfs[0]
	}
	e.mu.Unlock()
	if spec := e.spec.Load(); spec != nil {
		if r.expire(e, spec, r.opt.Clock()) {
			e.cronBusy.Store(false)
			return
		}
		pairs = r.symbols(spec, pairs)
	}
	if len(pairs) == 0 {
		if len(e.pairs) > 0 {
			e.cronBusy.Store(false) // $positions with nothing open
			return
		}
		pairs = []string{""}
	}
	// one gate slot covers the whole fan-out: release when the last job ends
	e.cronLeft.Store(int32(len(pairs)))
	now := r.opt.Clock()
	for _, p := range pairs {
		j := job{kind: triggerCron, pair: p, tf: tf, end: now}
		if !r.enqueue(e, j) && e.cronLeft.Add(-1) <= 0 {
			e.cronBusy.Store(false)
		}
	}
}

func (r *Runner) enqueue(e *entry, j job) bool {
	select {
	case e.jobs <- j:
		return true
	default:
		e.dropped.Add(1)
		return false
	}
}

func (r *Runner) work(e *entry) {
	defer r.wg.Done()
	defer close(e.done)
	for {
		select {
		case <-e.ctx.Done():
			return
		case j := <-e.jobs:
			r.exec(e, j)
		}
	}
}

func (r *Runner) exec(e *entry, j job) {
	if j.kind == triggerCron {
		defer func() {
			if e.cronLeft.Add(-1) <= 0 {
				e.cronBusy.Store(false)
			}
		}()
	}
	spec := e.spec.Load()
	if j.kind == TriggerTick {
		e.mu.Lock()
		delete(e.queued, j.pair)
		e.mu.Unlock()
	}
	if expired(spec, r.opt.Clock()) {
		return
	}
	if j.order != nil && j.order.Change == OrderEnterRejected {
		r.noteRejected(e, spec, j)
		if j.skipCall {
			return
		}
	}
	start := time.Now()
	res, err := r.run(e, spec, j)
	dur := time.Since(start)
	at := r.opt.Clock()
	if r.opt.OnRun != nil && (err == nil || e.ctx.Err() == nil) {
		r.opt.OnRun(RunReport{Name: spec.ID, Hash: spec.Hash, TimeMS: at, Duration: dur, Result: res, Err: err})
	}
	e.statMu.Lock()
	e.lastRunMS, e.lastDur = at, dur
	e.lastOK, e.lastErr = err == nil, ""
	if err != nil {
		e.lastErr = err.Error()
	}
	e.statMu.Unlock()
	if err != nil {
		r.handleFailure(e, spec, j, err)
	} else {
		r.succeeded(e, spec)
	}
}

func (r *Runner) succeeded(e *entry, spec *Spec) {
	r.completed.Add(1)
	e.starved.Store(0)
	e.statMu.Lock()
	e.exempt = exemption{}
	e.statMu.Unlock()
	e.runs.Add(1)
	if r.opt.Failures != nil {
		r.opt.Failures.ReportSuccess(spec.ID, spec.Hash)
	}
}

func (r *Runner) run(e *entry, spec *Spec, j job) (res *script.Result, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = &script.ScriptError{Kind: "runtime", Message: fmt.Sprintf("runner panic: %v", p)}
		}
	}()
	ctx := e.ctx
	input := map[string]any{
		"trigger": string(j.kind),
		"symbol":  j.pair, "tf": j.tf, "account": spec.Act.Account,
	}
	fn := script.EntryOnBar
	switch j.kind {
	case TriggerTick:
		fn = script.EntryOnTick
	case TriggerOrder:
		fn = script.EntryOnOrder
		input["change"], input["order"] = j.order.Change, j.order.Order.Map()
	}
	asOf := j.end
	if j.kind == triggerBar {
		n := max(spec.Meta.Warmup, 1)
		n = min(n, 1000)
		rows, rerr := r.loadBars(ctx, j, n)
		if rerr != nil {
			var se *script.ScriptError
			if ctx.Err() == nil && !errors.As(rerr, &se) {
				// a reader/storage failure is infrastructure, not the script's fault
				log.Warn("script signal: read closed bars fail", zap.String("script", spec.ID),
					zap.String("pair", j.pair), zap.String("tf", j.tf), zap.Error(rerr))
				return nil, &script.ScriptError{Kind: "data_missing", Message: rerr.Error(), Retry: true}
			}
			return nil, rerr
		}
		r.bindBars(input, j, rows)
		input["barTime"], input["barEnd"] = j.open, j.end
	} else {
		if j.tf != "" && r.opt.Reader != nil && j.pair != "" {
			// best effort preload of the latest closed bar
			tfMS := int64(utils.TFToSecs(j.tf)) * 1000
			open := alignTf(j.end-r.opt.DelayMS, tfMS) - tfMS
			if rows := r.latestBars(ctx, e, j, open, max(spec.Meta.Warmup, 1)); len(rows) > 0 {
				r.bindBars(input, j, rows)
			}
		}
		input["fireTime"] = j.end
	}
	// rules keep one state per symbol, whatever triggered them; scripts keep the bar state per timeframe
	stateKey := j.pair
	if !r.opt.Managed {
		stateKey += "|" + j.tf
	}
	state := cloneMap(r.opt.State.Load(spec.ID, stateKey, spec.Meta.StateVersion))
	before := marshalState(state)

	select {
	case r.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-r.sem }()
	h := fnv.New64a()
	fmt.Fprintf(h, "%s|%d", spec.ID, asOf)
	data := r.opt.Data
	if r.opt.NewData != nil {
		data = r.opt.NewData()
	}
	in := script.CallInput{
		Slot: script.SlotSignal, Entry: fn, Input: input, State: state, Params: spec.Act.Params, AsOfMS: asOf,
		Seed: int64(h.Sum64() >> 1), Timeout: r.opt.RunTimeout, Granted: spec.Act.Capabilities,
		Providers: script.Providers{Data: data, Query: r.querier(spec.Act), KV: kvView{r.opt.KV, spec.ID}, Market: r.opt.Market},
	}
	callCtx, cancel := context.WithTimeout(ctx, r.opt.RunTimeout+time.Second)
	defer cancel()
	res, cerr := spec.Prog.Call(callCtx, in, true)
	if cerr != nil {
		return nil, cerr
	}
	if ctx.Err() != nil {
		return nil, ctx.Err() // removed or stopped while it ran: nothing it produced happens
	}
	after := marshalState(state)
	if r.opt.Managed && len(after) > script.MaxStateBytes {
		return res, &script.ScriptError{Kind: "limit", Message: fmt.Sprintf("ctx.state too large (%d bytes, max %d)", len(after), script.MaxStateBytes)}
	}
	// state and kv are kept only when nothing they may record as done failed
	if !r.applyEffects(e, spec, j, res) {
		return res, nil
	}
	if after != before {
		if serr := r.opt.State.Save(spec.ID, stateKey, spec.Hash, spec.Meta.StateVersion, state); serr != nil {
			log.Warn("script signal: save state fail", zap.String("script", spec.ID), zap.Error(serr))
		}
	}
	if len(res.KV) > 0 {
		if err := r.opt.KV.Apply(spec.ID, res.KV); err != nil {
			return res, err
		}
	}
	return res, nil
}

func (r *Runner) bindBars(input map[string]any, j job, rows []map[string]any) {
	bars := make([]any, len(rows))
	for i, row := range rows {
		bars[i] = row
	}
	input["bars"], input["bar"] = bars, rows[len(rows)-1]
	r.bindTA(input, j, rows)
}

// latestBars reads the closed bars of a non-bar trigger once per bar.
func (r *Runner) latestBars(ctx context.Context, e *entry, j job, open int64, n int) []map[string]any {
	key := j.pair + "|" + j.tf
	e.mu.Lock()
	c, ok := e.barRows[key]
	e.mu.Unlock()
	if ok && c.open == open {
		return c.rows
	}
	rows, err := r.opt.Reader.ClosedBars(ctx, j.pair, j.tf, open, min(n, 1000))
	if err != nil || len(rows) == 0 {
		return nil
	}
	e.mu.Lock()
	e.barRows[key] = barCache{open, rows}
	e.mu.Unlock()
	return rows
}

func (r *Runner) querier(act Activation) script.Querier {
	q := r.opt.Query
	if r.opt.QueryFor != nil {
		q = r.opt.QueryFor(act)
	}
	if q == nil || act.OrderFilter == nil {
		return q
	}
	return filteredQuerier{q, act.OrderFilter}
}

func (r *Runner) bindTA(input map[string]any, j job, rows []map[string]any) {
	if r.opt.Indicators != nil {
		input["ta"] = r.opt.Indicators(j.pair, j.tf, rows)
	}
}

func (r *Runner) loadBars(ctx context.Context, j job, n int) ([]map[string]any, error) {
	if r.opt.Reader == nil {
		return nil, script.DataMissing(j.pair, j.tf, j.open, j.end)
	}
	deadline := time.Now().Add(r.opt.DataWait)
	for {
		rows, err := r.opt.Reader.ClosedBars(ctx, j.pair, j.tf, j.open, n)
		if err == nil && len(rows) > 0 {
			return rows, nil
		}
		if err != nil && !errors.Is(err, ErrDataNotReady) {
			return nil, err
		}
		if time.Now().Add(r.opt.DataRetry).After(deadline) {
			return nil, script.DataMissing(j.pair, j.tf, j.open, j.end)
		}
		select {
		case <-time.After(r.opt.DataRetry):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// suspender is the part of a FailureReporter that keeps failures of an outage from counting.
type suspender interface {
	Suspend(id, hash string, cause error) bool
}

func (r *Runner) handleFailure(e *entry, spec *Spec, j job, err error) {
	var se *script.ScriptError
	if errors.As(err, &se) && se.Kind == "data_missing" {
		e.skipped.Add(1) // missing data is not the script's fault
		r.recordOnce("data|"+spec.ID+"|"+j.pair, spec, Event{Kind: EventFailed, Level: "warn", Symbol: j.pair,
			Message: "skipped: " + se.Message, Detail: map[string]any{"code": "data_missing", "error": se.Message}})
		return
	}
	if e.ctx.Err() != nil {
		return // removed or stopping
	}
	if se != nil && se.Starved && !r.runaway(e, se) {
		r.noteStarved(e, spec, j, se)
		return
	}
	if s, ok := r.opt.Failures.(suspender); ok && s.Suspend(spec.ID, spec.Hash, err) {
		e.skipped.Add(1) // a service is away: not the script's fault
		return
	}
	e.failures.Add(1)
	log.Warn("script signal run fail", zap.String("script", spec.ID), zap.String("hash", spec.Hash),
		zap.String("pair", j.pair), zap.String("tf", j.tf), zap.Error(err))
	rolled := false
	if r.opt.Failures != nil {
		rolled = r.opt.Failures.ReportFailure(spec.ID, spec.Hash, err)
	}
	r.recordOnce("fail|"+spec.ID+"|"+spec.Hash+"|"+err.Error(), spec,
		Event{Kind: EventFailed, Level: "error", Symbol: j.pair, Message: "script failed: " + err.Error(),
			Detail: failureDetail("script_failed", err)})
	text := "script failed: " + err.Error()
	if rolled {
		text += " (rolled back to the previous version)"
	}
	r.sendSystem(e, spec, j, "error", text, "sys")
	if rolled && r.opt.OnRollback != nil {
		r.spawn(r.opt.OnRollback)
	}
}

// failureDetail is the structured part of a failed event whose message is a sentence around err.
func failureDetail(code string, err error) map[string]any {
	return map[string]any{"code": code, "error": err.Error()}
}

// starvedLimit is how many calls in a row may be skipped before a protecting rule says that it is not watching.
const starvedLimit = 5

// The bounds of the starvation exemption. A script is slow after all when, since its last completed call within
// starvedWindow, its skipped calls used starvedCPUBudgets times one call's budget on the CPU (on a starved host a
// script gets next to none), or it was skipped more than starvedPeerLimit times while the other scripts of this
// runner completed at least that many calls (a call that waits for ever holds the host, not the other way round).
const (
	starvedWindow     = time.Hour
	starvedCPUBudgets = 3
	starvedPeerLimit  = 10
)

type exemption struct {
	since, peers int64 // clock ms of the first skipped call; calls the runner had completed then
	count        int
	cpu          time.Duration
}

// runaway books a skipped call and reports whether the script has used up its exemption. It stays used up until a
// call completes or the window passes.
func (r *Runner) runaway(e *entry, se *script.ScriptError) bool {
	now, completed := r.opt.Clock(), r.completed.Load()
	e.statMu.Lock()
	defer e.statMu.Unlock()
	x := &e.exempt
	if x.count == 0 || now-x.since > starvedWindow.Milliseconds() {
		*x = exemption{since: now, peers: completed}
	}
	x.count++
	x.cpu += se.CPU
	return se.Budget > 0 && x.cpu >= starvedCPUBudgets*se.Budget || x.count > starvedPeerLimit && completed-x.peers >= starvedPeerLimit
}

// noteStarved records a call that ran out of time without using it: the host, not the script. It never counts
// toward auto-disable; a protecting rule that keeps being skipped tells its owner, once per episode.
func (r *Runner) noteStarved(e *entry, spec *Spec, j job, se *script.ScriptError) {
	e.skipped.Add(1)
	r.recordOnce("slow|"+spec.ID+"|"+j.pair, spec, Event{Kind: EventFailed, Level: "warn", Symbol: j.pair,
		Message: "skipped: the robot was too busy or a data read too slow (" + se.Message + ")",
		Detail:  map[string]any{"code": "host_too_slow", "error": se.Message}})
	if e.starved.Add(1) != starvedLimit || !protects(spec) {
		return
	}
	text := "the rule is not being evaluated: the robot is too busy or its data too slow. Its positions are not watched by it until this ends."
	r.record(spec, Event{Kind: EventProtectionLost, Level: "error", Symbol: j.pair, Message: text,
		Detail: map[string]any{"reason": "starved", "exits_only": false, "code": "host_too_slow", "error": se.Message}})
	r.deliver(Message{Account: spec.Act.Account, Script: spec.ID, Hash: spec.Hash, Version: spec.Meta.Version,
		Symbol: j.pair, Level: "error", Text: text, TimeMS: r.opt.Clock()})
}

// stopping reports an error that only says the robot is going down.
func (r *Runner) stopping(err error) bool {
	return r.ctx.Err() != nil || errors.Is(err, context.Canceled) || strings.Contains(err.Error(), context.Canceled.Error())
}

func cloneMap(m map[string]any) map[string]any {
	raw, err := json.Marshal(m)
	out := map[string]any{}
	if err == nil {
		_ = json.Unmarshal(raw, &out)
	}
	if out == nil {
		out = map[string]any{}
	}
	return out
}

func marshalState(m map[string]any) string {
	raw, err := json.Marshal(m)
	if err != nil {
		return fmt.Sprint(m)
	}
	return string(raw)
}
