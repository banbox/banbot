package runtime

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/llm"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/pkg/sched"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// AdviceService is the ai_advice of one dry_run account: it asks the model for a market posture on a timer, or takes
// pushed ones, and answers the entry gate of the strategies. It is safe for concurrent use.
type AdviceService interface {
	// Status is the current state. It reads the day's usage from the store, waiting at most a moment for it.
	Status() AdviceStatus
	// Store holds the decisions of every account that uses the same data directory.
	Store() advice.Store
	// PushPosture validates, records and publishes a posture computed outside. Only posture.source push takes one.
	// An answer that breaks a rule is returned as its stored record, with status invalid, together with the error.
	PushPosture(p advice.PushedPosture) (advice.Record, error)
}

// AdviceStatus is what AdviceService.Status reports. Reason texts come from a model and are untrusted: show them as
// plain text only.
type AdviceStatus struct {
	Mode     string          `json:"mode"`   // shadow | paper
	Source   string          `json:"source"` // builtin | push
	Account  string          `json:"account"`
	Model    string          `json:"model"` // llm_models entry, "" with source push
	EveryMS  int64           `json:"every_ms"`
	TTLMS    int64           `json:"ttl_ms"`
	Postures []AdvicePosture `json:"postures"`

	Usage      advice.Usage `json:"usage"` // of this account in the current UTC day
	UsageKnown bool         `json:"usage_known"`
	Limits     AdviceLimits `json:"limits"` // shared by all accounts of the store: Breaker tells when they used it up

	Breaker        string `json:"breaker"` // why the model is not asked at the moment, "" when it is
	BreakerUntilMS int64  `json:"breaker_until_ms"`

	Ticks        int64  `json:"ticks"`         // rounds started
	SkippedTicks int64  `json:"skipped_ticks"` // rounds not started because the one before was still running
	Running      bool   `json:"running"`
	LastTickMS   int64  `json:"last_tick_ms"`
	Failures     int    `json:"failures"`   // questions without a posture since the last one that brought one
	LastError    string `json:"last_error"` // code of the last failed question

	Entries      AdviceEntryCounts `json:"entries"`       // since the start of the run
	DroppedNotes int64             `json:"dropped_notes"` // records of what the gate did that were lost to a full queue
}

// AdviceLimits is the daily budget; USDPerDay 0 is no limit.
type AdviceLimits struct {
	CallsPerDay  int     `json:"calls_per_day"`
	TokensPerDay int64   `json:"tokens_per_day"`
	USDPerDay    float64 `json:"usd_per_day"`
}

// AdvicePosture is the posture of a policy as the gate sees it now, or would see it in mode shadow.
type AdvicePosture struct {
	Policy     string  `json:"policy"`
	Instrument string  `json:"instrument"` // <market>@<symbol>, * for all
	State      string  `json:"state"`      // none | active | expired | not_yet_visible
	Applied    bool    `json:"applied"`    // entries are decided by it; false in mode shadow
	RecordID   string  `json:"record_id"`  // the fields from here on are set in state active
	AllowLong  bool    `json:"allow_long"`
	AllowShort bool    `json:"allow_short"`
	Ratio      float64 `json:"ratio"`
	Confidence float64 `json:"confidence"`
	Reason     string  `json:"reason"` // untrusted
	Model      string  `json:"model"`
	VisibleMS  int64   `json:"visible_ms"`
	ExpiresMS  int64   `json:"expires_ms"`
}

// AdviceEntryCounts counts what the gate answered to new entries; in mode shadow, what it would have answered.
type AdviceEntryCounts struct {
	Passed   int64            `json:"passed"`
	Scaled   int64            `json:"scaled"`
	Blocked  int64            `json:"blocked"`
	ByReason map[string]int64 `json:"by_reason"`
}

type adviceServiceKey struct{}

// Advice is the ai_advice service of the runtime, nil when it is not enabled.
func (r *Runtime) Advice() AdviceService {
	if r == nil {
		return nil
	}
	return adviceOfState(r.Strategies)
}

// AdviceOf is Runtime.Advice for code that holds the dependencies of a runtime.
func AdviceOf(deps *biz.RuntimeDeps) AdviceService {
	if deps == nil {
		return nil
	}
	return adviceOfState(deps.Strategies)
}

func adviceOfState(s *engine.State) AdviceService {
	if s == nil {
		return nil
	}
	service, _ := s.Ext(adviceServiceKey{}).(AdviceService)
	return service
}

const (
	adviceWorkers    = 4               // policies asked about at the same time
	adviceAskWait    = 2 * time.Minute // longest wait for an answer
	adviceStoreWait  = time.Second     // a status or note does not wait longer for the store
	adviceSetupWait  = 10 * time.Second
	adviceDayMS      = 24 * 60 * 60 * 1000
	adviceDayCalls   = 200 // defaults of ai_advice.budget
	adviceDayTokens  = 300_000
	adviceSchemaName = "market_posture"
)

// Codes of a failed question that did not get a record; the others are the status of the record.
const (
	adviceErrNoData = "no_data"
	adviceErrPanic  = "panic"
)

// adviceSetup is what a test replaces: a nil backend is the configured model, a nil clock the one of the runtime.
type adviceSetup struct {
	backend advice.Backend
	clock   func() int64
}

// adviceSupervisor implements AdviceService. Rounds and notes run on goroutines of their own; what they fail at,
// panics included, never stops the run: without a new posture the last one runs out and new entries are refused.
type adviceSupervisor struct {
	account, mode, source, model string
	every, ttl, keep             time.Duration // keep is how long outcomes are
	budget                       advice.Budget
	policies                     []string
	clock                        func() int64

	store     advice.Store
	engine    *advice.Engine
	prompt    advice.Prompt
	gate      *adviceGate
	snapshots *adviceSnapshots

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	once   sync.Once // start

	mu           sync.Mutex // guards the fields below and wg.Add against join
	closed       bool
	running      bool
	ticks        int64
	skipped      int64
	lastTick     int64
	breaker      string
	breakerUntil int64
	failures     int
	lastError    string
}

// bindAdviceService gives a dry_run trading runtime with ai_advice its service, and the strategies the gate that
// asks it, before the first bar. An error stops the start-up. In every other run it creates nothing. That includes a
// real or testnet account, whatever its configuration says: start-up refuses such a configuration, and should one get
// here, an unbound gate refuses new entries in mode paper while tools that close positions keep working.
func bindAdviceService(rt *Runtime, setup adviceSetup) error {
	cfg := rt.Config.View()
	mode := cfg.AdviceMode()
	if mode == config.AdviceOff || !rt.Core.IsLive() {
		return nil
	}
	if rt.Core.IsReal() || core.RealEnv(cfg.Env) {
		log.Error("ai_advice is never used on a real or testnet account, it stays off", zap.String("mode", mode))
		return nil
	}
	if mode != config.AdviceShadow && mode != config.AdvicePaper {
		return fmt.Errorf("ai_advice: mode %q does not belong to a trading run", mode)
	}
	s, err := newAdviceSupervisor(rt, cfg, setup)
	if err != nil {
		return err
	}
	if err := rt.Strategies.BindAdvice(mode, s.gate); err != nil {
		return err
	}
	rt.Strategies.SetExt(adviceServiceKey{}, s)
	return nil
}

func newAdviceSupervisor(rt *Runtime, cfg *config.Config, setup adviceSetup) (*adviceSupervisor, error) {
	a := cfg.AIAdvice
	every, ttl, err := a.PostureTimes()
	if err != nil {
		return nil, err
	}
	s := &adviceSupervisor{account: rt.defaultAccount, mode: cfg.AdviceMode(), source: a.PostureSource(), every: every, ttl: ttl, keep: a.OutcomeKeep(),
		budget: advice.Budget{CallsPerDay: cmp.Or(a.Budget.CallsPerDay, adviceDayCalls), TokensPerDay: cmp.Or(a.Budget.TokensPerDay, adviceDayTokens), USDPerDay: a.Budget.USDPerDay},
		clock:  setup.clock, gate: newAdviceGate(a, cfg.AdviceMode() == config.AdviceShadow)}
	if s.clock == nil {
		s.clock = rt.Clock.TimeMS
	}
	var covered []*config.RunPolicyConfig
	for _, p := range cfg.TimeSeriesPolicies() {
		if a.AppliesTo(p.ID()) {
			covered = append(covered, p)
			s.policies = append(s.policies, p.ID())
		}
	}
	s.snapshots = newAdviceSnapshots(rt, a, covered, every, ttl)
	options, err := s.engineOptions(cfg, setup.backend)
	if err != nil {
		return nil, err
	}
	if rt.Config.DataDir() == "" {
		return nil, errors.New("ai_advice: a data directory is required")
	}
	s.ctx, s.cancel = context.WithCancel(rt.Context())
	if s.store, err = advice.OpenStore(s.ctx, filepath.Join(rt.Config.DataDir(), "advice", "advice.sqlite")); err != nil {
		s.cancel()
		return nil, fmt.Errorf("ai_advice: %w", err)
	}
	rt.OnClose(s.stop)
	rt.OnCloseWait(s.join)
	options.Store = s.store
	if s.engine, err = advice.NewEngine(s.ctx, options); err != nil {
		return nil, fmt.Errorf("ai_advice: %w", err)
	}
	if err = s.restore(); err != nil {
		return nil, fmt.Errorf("ai_advice: read the current postures: %w", err)
	}
	s.spawn("runtime.advice notes", func() { s.gate.work(s.ctx, s.store) })
	s.spawn("runtime.advice prune", s.keepBounded)
	return s, nil
}

// engineOptions are the options of the decision engine without its store.
func (s *adviceSupervisor) engineOptions(cfg *config.Config, backend advice.Backend) (advice.Options, error) {
	o := advice.Options{Mode: advice.ModePaper, Budget: s.budget, PostureTTL: s.ttl,
		Clock: func() time.Time { return time.UnixMilli(s.clock()) }}
	if s.mode == config.AdviceShadow {
		o.Mode = advice.ModeShadow
	}
	switch s.source {
	case config.PosturePush:
		if s.mode == config.AdvicePaper {
			o.Mode = advice.ModePush
		}
		o.Budget = advice.Budget{}
		return o, nil
	case config.PostureBuiltin:
	default:
		return o, fmt.Errorf("ai_advice: posture.source %q leaves nothing to decide", s.source)
	}
	var known bool
	if s.prompt, known = advice.PromptFor(advice.KindPosture); !known {
		return o, errors.New("ai_advice: the posture prompt is missing")
	}
	s.model = cfg.AIAdvice.Model
	model, err := cfg.GetLLMModel(s.model)
	if err != nil {
		return o, fmt.Errorf("ai_advice.model: %w", err)
	}
	if backend == nil {
		caller, err := llm.NewStructuredCaller(model)
		if err != nil {
			return o, fmt.Errorf("ai_advice.model: %w", err)
		}
		backend = adviceModel{caller, model}
	}
	o.Backend, o.ModelEntry, o.Secrets = backend, s.model, []string{model.APIKey}
	if model.PriceIn != nil && model.PriceOut != nil {
		o.PriceInUSD, o.PriceOutUSD = *model.PriceIn, *model.PriceOut
	}
	return o, nil
}

// adviceModel is the advice.Backend of an llm_models entry.
type adviceModel struct {
	caller llm.StructuredCaller
	cfg    *config.LLMModelConfig
}

func (m adviceModel) Call(ctx context.Context, system, user string, schema json.RawMessage, maxTokens int) (advice.Reply, error) {
	r, err := m.caller.CallStructured(ctx, llm.StructuredRequest{System: system, User: user, SchemaName: adviceSchemaName, Schema: schema, MaxTokens: maxTokens})
	reply := advice.Reply{Text: r.Text, Model: r.Model, StopReason: r.StopReason, InTokens: r.InTokens, OutTokens: r.OutTokens, UsageKnown: r.UsageKnown}
	if usd, known := llm.CostUSD(m.cfg, r); known {
		reply.CostUSD = &usd
	}
	return reply, err
}

// restore publishes the postures an earlier process left in force, those of the configured source that do not last
// longer than the configuration now allows.
func (s *adviceSupervisor) restore() error {
	ctx, cancel := context.WithTimeout(s.ctx, adviceSetupWait)
	defer cancel()
	now := s.clock()
	recs, err := s.store.List(ctx, advice.Query{Kind: advice.KindPosture, Account: s.account, Status: advice.StatusOK, FromMS: max(1, now-advice.MaxPostureTTL.Milliseconds()-adviceAskWait.Milliseconds())})
	if err != nil {
		return err
	}
	for _, rec := range recs {
		pushed := rec.PromptID == ""
		if pushed != (s.source == config.PosturePush) || rec.ExpiresAtMS-rec.VisibleAtMS > s.ttl.Milliseconds() || (rec.Mode == advice.ModeShadow) != s.gate.shadow {
			continue
		}
		s.gate.put(rec)
	}
	return nil
}

// spawn runs fn on a goroutine that join waits for; false when the service is closed. A panic is logged there and
// goes no further, because the runtime stops at one that reaches it.
func (s *adviceSupervisor) spawn(name string, fn func()) bool {
	if !s.enter() {
		return false
	}
	goroutine.Detached(name, func() {
		defer s.wg.Done()
		fn()
	})
	return true
}

func (s *adviceSupervisor) enter() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.wg.Add(1)
	return true
}

// stop cancels questions in flight and does not wait.
func (s *adviceSupervisor) stop() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.cancel()
}

func (s *adviceSupervisor) join() {
	s.stop()
	s.wg.Wait()
	if err := s.store.Close(); err != nil {
		log.Warn("ai_advice: close the store", zap.Error(err))
	}
}

// prune deletes the outcomes of the account that are older than configured.
func (s *adviceSupervisor) prune() {
	ctx, cancel := context.WithTimeout(s.ctx, adviceSetupWait)
	defer cancel()
	if _, err := s.store.PruneOutcomes(ctx, s.account, s.clock()-s.keep.Milliseconds()); err != nil && s.ctx.Err() == nil {
		log.Warn("ai_advice: cannot delete old outcomes, trying again tomorrow", zap.Error(err))
	}
}

// keepBounded prunes at the start and then once a day.
func (s *adviceSupervisor) keepBounded() {
	day := time.NewTicker(24 * time.Hour)
	defer day.Stop()
	for {
		s.prune()
		select {
		case <-s.ctx.Done():
			return
		case <-day.C:
		}
	}
}

// startAdvice puts the rounds of the ai_advice service on the scheduler of the runtime, if it has one.
func startAdvice(scheduler sched.Scheduler, deps *biz.RuntimeDeps) {
	if s, ok := AdviceOf(deps).(*adviceSupervisor); ok {
		s.start(scheduler)
	}
}

func (s *adviceSupervisor) start(scheduler sched.Scheduler) {
	if s.source != config.PostureBuiltin {
		return
	}
	s.once.Do(func() {
		if _, err := scheduler.AddFunc("@every "+s.every.String(), s.trigger); err != nil {
			log.Error("ai_advice: cannot schedule the questions, no posture will come", zap.Error(err))
		}
		// a posture of the run before is used up first if it lasts until the next round is answered
		until := s.clock() + (s.every + adviceAskWait).Milliseconds()
		if !slices.ContainsFunc(s.policies, func(p string) bool {
			_, _, state := s.gate.posture(p, advice.AllInstruments, until)
			return state != advice.PostureActive
		}) {
			return
		}
		s.trigger()
	})
}

// trigger starts a round and returns. It does nothing while the budget of the day is used up, and counts the round
// as skipped while the one before is running.
func (s *adviceSupervisor) trigger() {
	now := s.clock()
	s.mu.Lock()
	switch {
	case s.closed || now < s.breakerUntil:
		s.mu.Unlock()
		return
	case s.running:
		s.skipped++
		s.mu.Unlock()
		return
	}
	s.running, s.breaker, s.breakerUntil = true, "", 0
	s.ticks++
	s.lastTick = now
	s.wg.Add(1)
	s.mu.Unlock()
	goroutine.Detached("runtime.advice round", func() {
		defer s.wg.Done()
		defer func() {
			s.mu.Lock()
			s.running = false
			s.mu.Unlock()
		}()
		s.round(now)
	})
}

// round asks once about every policy.
func (s *adviceSupervisor) round(nowMS int64) {
	queue := make(chan string, len(s.policies))
	for _, p := range s.policies {
		queue <- p
	}
	close(queue)
	var workers sync.WaitGroup
	for range min(adviceWorkers, len(s.policies)) {
		workers.Add(1)
		goroutine.Detached("runtime.advice worker", func() {
			defer workers.Done()
			for policy := range queue {
				s.ask(policy, nowMS)
			}
		})
	}
	workers.Wait()
}

// ask asks about one policy. A posture counts from its answer; a failure leaves the one before to run out.
func (s *adviceSupervisor) ask(policy string, nowMS int64) {
	defer func() {
		if cause := recover(); cause != nil {
			_ = goroutine.Panicked("runtime.advice ask", cause)
			s.failed(policy, adviceErrPanic)
		}
	}()
	s.mu.Lock()
	idle := s.breakerUntil != 0 || s.closed
	s.mu.Unlock()
	if idle {
		return
	}
	snapshot, err := s.snapshots.build(s.ctx, policy, nowMS)
	if err != nil {
		s.failed(policy, adviceErrNoData)
		return
	}
	point := advice.Point{Kind: advice.KindPosture, Policy: policy, Account: s.account, Instrument: advice.AllInstruments, BarEndMS: nowMS}
	deadline := time.UnixMilli(s.clock()).Add(adviceAskWait)
	rec, _ := s.engine.Ask(s.ctx, point, s.prompt, snapshot, advice.Bounds{}, deadline)
	switch rec.Status {
	case advice.StatusOK:
		s.gate.publish(rec)
		s.mu.Lock()
		s.failures, s.lastError = 0, ""
		s.mu.Unlock()
	case advice.StatusOverBudget:
		s.trip(rec.Error)
	default:
		s.failed(policy, string(rec.Status))
	}
}

func (s *adviceSupervisor) failed(policy, code string) {
	if s.ctx.Err() != nil {
		return
	}
	s.mu.Lock()
	s.failures++
	s.lastError = code
	n := s.failures
	s.mu.Unlock()
	log.Warn("ai_advice: no new posture, the last one runs out", zap.String("policy", policy), zap.String("cause", code), zap.Int("failures", n))
}

// trip stops asking until the next UTC day.
func (s *adviceSupervisor) trip(reason string) {
	now := s.clock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.breakerUntil == 0 {
		s.breaker, s.breakerUntil = reason, now-now%adviceDayMS+adviceDayMS
		log.Warn("ai_advice: not asking again today", zap.String("cause", reason))
	}
}

// Status implements AdviceService.
func (s *adviceSupervisor) Status() AdviceStatus {
	now := s.clock()
	out := AdviceStatus{Mode: s.mode, Source: s.source, Account: s.account, Model: s.model, EveryMS: s.every.Milliseconds(), TTLMS: s.ttl.Milliseconds(),
		Postures: s.gate.postures(s.policies, now), Entries: s.gate.counts(), DroppedNotes: s.gate.dropped.Load(),
		Limits: AdviceLimits{CallsPerDay: s.budget.CallsPerDay, TokensPerDay: s.budget.TokensPerDay, USDPerDay: s.budget.USDPerDay}}
	ctx, cancel := context.WithTimeout(s.ctx, adviceStoreWait)
	defer cancel()
	usage, err := s.store.AccountUsage(ctx, s.account, now-now%adviceDayMS)
	out.Usage, out.UsageKnown = usage, err == nil
	s.mu.Lock()
	defer s.mu.Unlock()
	if now < s.breakerUntil {
		out.Breaker, out.BreakerUntilMS = s.breaker, s.breakerUntil
	}
	out.Ticks, out.SkippedTicks, out.Running, out.LastTickMS = s.ticks, s.skipped, s.running, s.lastTick
	out.Failures, out.LastError = s.failures, s.lastError
	return out
}

// Store implements AdviceService.
func (s *adviceSupervisor) Store() advice.Store { return s.store }

// PushPosture implements AdviceService.
func (s *adviceSupervisor) PushPosture(p advice.PushedPosture) (advice.Record, error) {
	if s.source != config.PosturePush {
		return advice.Record{}, errors.New("ai_advice: pushed postures need posture.source: push")
	}
	if p.Account == "" {
		p.Account = s.account
	}
	if p.Account != s.account {
		return advice.Record{}, fmt.Errorf("ai_advice: this run trades account %q", s.account)
	}
	if !slices.Contains(s.policies, p.Policy) {
		return advice.Record{}, fmt.Errorf("ai_advice: %q is no policy that takes advice in this run", p.Policy)
	}
	if p.Instrument != advice.AllInstruments && !slices.ContainsFunc(s.snapshots.targets(p.Policy, nil), func(t adviceTarget) bool { return t.label == p.Instrument }) {
		return advice.Record{}, fmt.Errorf("ai_advice: policy %q does not trade %q, name <market>@<symbol> or %s", p.Policy, p.Instrument, advice.AllInstruments)
	}
	if !s.enter() {
		return advice.Record{}, errors.New("ai_advice: the run is stopping")
	}
	defer s.wg.Done()
	rec, _, err := s.engine.Push(s.ctx, p)
	if err != nil {
		return rec, err
	}
	s.gate.publish(rec)
	return rec, nil
}
