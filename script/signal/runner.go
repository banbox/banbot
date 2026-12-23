package signal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"hash/fnv"
	"slices"
	"sort"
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
	Data   script.DataReader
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
	State    StateStore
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

	MaxConcurrent    int           // scripts running at the same time (4)
	RunTimeout       time.Duration // budget of one script call (5s)
	DataWait         time.Duration // how long a trigger waits for its closed bar (20s)
	DataRetry        time.Duration // poll interval while waiting (500ms)
	TickInterval     time.Duration // trigger check interval (500ms); <0 disables the driver
	NotifyInterval   time.Duration // min gap between notices of one script+symbol (60s)
	MaxIntentsPerRun int           // intents accepted per call (3)
	QueueSize        int           // pending triggers per script (64)
	DelayMS          int64         // bar close grace, default core.DelayBatchMS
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
	if o.DelayMS <= 0 {
		o.DelayMS = core.DelayBatchMS
	}
	if o.State == nil {
		o.State = NewMemStateStore()
	}
	if o.KV == nil {
		o.KV = NewFileKVStore("")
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
	lastEnd  map[string]int64
	cronSpec string
	cronID   cron.EntryID
	hasCron  bool
	cronOn   atomic.Bool  // cron callback liveness flag
	cronBusy atomic.Bool  // a cron job is queued or running (runGate semantics)
	cronLeft atomic.Int32 // cron jobs of the current fan-out not finished yet

	runs, failures, skipped, dropped atomic.Int64
	notices, suppressed              atomic.Int64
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

	mu      sync.Mutex
	entries map[string]*entry
	closed  bool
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
		thr: newThrottle(opt.NotifyInterval.Milliseconds()), entries: map[string]*entry{},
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
		r.wg.Wait()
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
	for _, e := range list {
		r.retire(e)
	}
	r.wg.Wait()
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

// resolveTriggers derives the bar timeframes and pairs of a spec.
func resolveTriggers(spec Spec) (tfs, pairs []string, err error) {
	tfs = slices.Clone(spec.Act.TimeFrames)
	pairs = slices.Clone(spec.Act.Pairs)
	if len(tfs) == 0 {
		tfs = slices.Clone(spec.Meta.TimeFrames)
	}
	for _, sub := range spec.Meta.Subs {
		if len(spec.Act.TimeFrames) == 0 && len(spec.Meta.TimeFrames) == 0 && sub.TimeFrame != "" {
			tfs = append(tfs, sub.TimeFrame)
		}
		if len(spec.Act.Pairs) == 0 && sub.Pair != "" {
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
	if spec.Act.Cron == "" && (len(tfs) == 0 || len(pairs) == 0) {
		return nil, nil, errors.New("script has no trigger: set pairs and timeframes (or a cron schedule)")
	}
	return tfs, pairs, nil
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

// Apply adds or hot-updates one script without restarting anything. A running
// call keeps the version it started with; the next trigger uses the new one.
func (r *Runner) Apply(spec Spec) error {
	if spec.ID == "" || spec.Prog == nil {
		return errors.New("scriptsignal: spec needs an id and a program")
	}
	if err := spec.Act.Unsupported(); err != nil {
		return err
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
		e = &entry{id: spec.ID, jobs: make(chan job, r.opt.QueueSize), done: make(chan struct{}), lastEnd: map[string]int64{}}
		e.ctx, e.cancel = context.WithCancel(r.ctx)
		r.entries[spec.ID] = e
	}
	r.mu.Unlock()

	now := r.opt.Clock()
	cronErr := func() error {
		e.mu.Lock()
		defer e.mu.Unlock()
		return r.reconfigure(e, tfs, pairs, spec, now)
	}()
	cp := spec
	e.spec.Store(&cp)
	if isNew {
		r.wg.Add(1)
		goroutine.Detached("signal.Runner.Apply", func() { r.work(e) })
	}
	return cronErr
}

func (r *Runner) reconfigure(e *entry, tfs, pairs []string, spec Spec, now int64) error {
	for _, tf := range tfs {
		if _, ok := e.lastEnd[tf]; !ok {
			// never fire for bars that closed before activation
			e.lastEnd[tf] = alignTf(now-r.opt.DelayMS, int64(utils.TFToSecs(tf))*1000)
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
		r.retire(e)
	}
	r.thr.forget(id + "|")
}

// Purge forgets the persisted ctx.state and ctx.kv of a script that is gone for good.
func (r *Runner) Purge(id string) {
	_ = r.opt.State.Delete(id)
	_ = r.opt.KV.Delete(id)
}

func (r *Runner) retire(e *entry) {
	e.mu.Lock()
	r.dropCronLocked(e)
	e.mu.Unlock()
	e.cancel()
	<-e.done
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

// tick enqueues the jobs of every bar that closed (plus the grace delay) since
// the previous tick. It is called by the driver and directly by tests.
func (r *Runner) tick(nowMS int64) {
	r.mu.Lock()
	list := make([]*entry, 0, len(r.entries))
	for _, e := range r.entries {
		list = append(list, e)
	}
	r.mu.Unlock()
	for _, e := range list {
		var jobs []job
		e.mu.Lock()
		for _, tf := range e.tfs {
			tfMS := int64(utils.TFToSecs(tf)) * 1000
			end := alignTf(nowMS-r.opt.DelayMS, tfMS)
			if end <= e.lastEnd[tf] {
				continue
			}
			e.lastEnd[tf] = end
			for _, pair := range e.pairs {
				jobs = append(jobs, job{kind: triggerBar, pair: pair, tf: tf, open: end - tfMS, end: end})
			}
		}
		e.mu.Unlock()
		for _, j := range jobs {
			r.enqueue(e, j)
		}
	}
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
	if len(pairs) == 0 {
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
	start := time.Now()
	err := r.run(e, spec, j)
	dur := time.Since(start)
	e.statMu.Lock()
	e.lastRunMS, e.lastDur = r.opt.Clock(), dur
	e.lastOK, e.lastErr = err == nil, ""
	if err != nil {
		e.lastErr = err.Error()
	}
	e.statMu.Unlock()
	if err != nil {
		r.handleFailure(e, spec, j, err)
	} else {
		e.runs.Add(1)
		if r.opt.Failures != nil {
			r.opt.Failures.ReportSuccess(spec.ID, spec.Hash)
		}
	}
}

func (r *Runner) run(e *entry, spec *Spec, j job) (err error) {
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
				return &script.ScriptError{Kind: "data_missing", Message: rerr.Error(), Retry: true}
			}
			return rerr
		}
		bars := make([]any, len(rows))
		for i, row := range rows {
			bars[i] = row
		}
		input["bars"], input["bar"] = bars, rows[len(rows)-1]
		r.bindTA(input, j, rows)
		input["barTime"], input["barEnd"] = j.open, j.end
	} else {
		if j.tf != "" && r.opt.Reader != nil && j.pair != "" {
			// best effort preload of the latest closed bar for cron scripts
			tfMS := int64(utils.TFToSecs(j.tf)) * 1000
			open := alignTf(j.end-r.opt.DelayMS, tfMS) - tfMS
			if rows, rerr := r.opt.Reader.ClosedBars(ctx, j.pair, j.tf, open, max(spec.Meta.Warmup, 1)); rerr == nil && len(rows) > 0 {
				bars := make([]any, len(rows))
				for i, row := range rows {
					bars[i] = row
				}
				input["bars"], input["bar"] = bars, rows[len(rows)-1]
				r.bindTA(input, j, rows)
			}
		}
		input["fireTime"] = j.end
	}
	stateKey := j.pair + "|" + j.tf
	state := cloneMap(r.opt.State.Load(spec.ID, stateKey, spec.Meta.StateVersion))
	before := marshalState(state)

	select {
	case r.sem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-r.sem }()
	h := fnv.New64a()
	fmt.Fprintf(h, "%s|%d", spec.ID, asOf)
	data := r.opt.Data
	if r.opt.NewData != nil {
		data = r.opt.NewData()
	}
	in := script.CallInput{
		Slot: script.SlotSignal, Input: input, State: state, AsOfMS: asOf, Seed: int64(h.Sum64() >> 1),
		Timeout: r.opt.RunTimeout, Granted: spec.Act.Capabilities,
		Providers: script.Providers{Data: data, Query: r.querier(spec.Act), KV: kvView{r.opt.KV, spec.ID}},
	}
	callCtx, cancel := context.WithTimeout(ctx, r.opt.RunTimeout+time.Second)
	defer cancel()
	res, cerr := spec.Prog.Call(callCtx, in, true)
	if cerr != nil {
		return cerr
	}
	if after := marshalState(state); after != before {
		if serr := r.opt.State.Save(spec.ID, stateKey, spec.Hash, spec.Meta.StateVersion, state); serr != nil {
			log.Warn("script signal: save state fail", zap.String("script", spec.ID), zap.Error(serr))
		}
	}
	if len(res.KV) > 0 {
		if err := r.opt.KV.Apply(spec.ID, res.KV); err != nil {
			return err
		}
	}
	r.applyEffects(e, spec, j, res)
	return nil
}

func (r *Runner) querier(act Activation) script.Querier {
	if r.opt.QueryFor != nil {
		return r.opt.QueryFor(act)
	}
	return r.opt.Query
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

func (r *Runner) handleFailure(e *entry, spec *Spec, j job, err error) {
	var se *script.ScriptError
	if errors.As(err, &se) && se.Kind == "data_missing" {
		e.skipped.Add(1) // missing data is not the script's fault
		return
	}
	if e.ctx.Err() != nil {
		return // removed or stopping
	}
	e.failures.Add(1)
	log.Warn("script signal run fail", zap.String("script", spec.ID), zap.String("hash", spec.Hash),
		zap.String("pair", j.pair), zap.String("tf", j.tf), zap.Error(err))
	rolled := false
	if r.opt.Failures != nil {
		rolled = r.opt.Failures.ReportFailure(spec.ID, spec.Hash, err)
	}
	text := "script failed: " + err.Error()
	if rolled {
		text += " (rolled back to the previous version)"
	}
	r.sendSystem(e, spec, j, "error", text, "sys")
	if rolled && r.opt.OnRollback != nil {
		r.spawn(r.opt.OnRollback)
	}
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
