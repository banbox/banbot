package runtime

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/aientry"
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
	// Identity marks the decisions of this bot and account in the store.
	Identity() string
	// Store holds the decisions of every bot and account that uses the same data directory: read them by Identity. It is
	// nil for a service that could not start.
	Store() advice.Store
	// PushPosture validates, records and publishes a posture computed outside. Only posture.source push takes one.
	// The posture replaces the one pushed before for the same policy and instrument, also when it allows more. An answer
	// that breaks a rule is returned as its stored record, with status invalid, together with the error.
	PushPosture(p advice.PushedPosture) (advice.Pushed, error)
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

	// Failed is why the service of mode shadow could not start, "" when it runs. Such a run trades without it.
	Failed string `json:"failed"`

	Usage       advice.Usage `json:"usage"`        // of this bot and account in the current UTC day
	SharedUsage advice.Usage `json:"shared_usage"` // of everyone who uses the store, which the limits are for
	UsageKnown  bool         `json:"usage_known"`
	Limits      AdviceLimits `json:"limits"` // shared by all bots and accounts of the store

	// ClockLeadMS is how far stored decisions of this run are ahead of the clock, 0 when they are not: the clock was
	// wrong then or is now.
	ClockLeadMS int64 `json:"clock_lead_ms"`

	Breaker        string `json:"breaker"` // why the model is not asked at the moment, "" when it is
	BreakerUntilMS int64  `json:"breaker_until_ms"`

	Ticks        int64  `json:"ticks"`         // rounds started, early retries included
	SkippedTicks int64  `json:"skipped_ticks"` // rounds not started because the one before was still running
	Running      bool   `json:"running"`
	LastTickMS   int64  `json:"last_tick_ms"`
	Failures     int    `json:"failures"`   // questions without a posture since the last one that brought one
	LastError    string `json:"last_error"` // of the last failed question, "<code>: <text>" with a stable code

	Entries      AdviceEntryCounts `json:"entries"`       // since the start of the run
	DroppedNotes int64             `json:"dropped_notes"` // records of what the gate did that were lost to a full queue

	Review  *AdviceReviewStatus `json:"review,omitempty"`  // of single orders, absent when ai_advice.review is off
	Propose *aientry.Status     `json:"propose,omitempty"` // entries asked for by strategies, absent when propose is off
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
	Instrument string  `json:"instrument"`  // <market>@<symbol>, * for all
	Bars       int     `json:"bars"`        // fewest closed bars any instrument had in the last question; 0 before the first one and for a single instrument
	BarsWanted int     `json:"bars_wanted"` // what a question shows once that many were collected
	State      string  `json:"state"`       // none | active | expired | not_yet_visible
	Applied    bool    `json:"applied"`     // entries are decided by it; false in mode shadow
	RecordID   string  `json:"record_id"`   // the fields from here on are set in state active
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
	adviceSchemaName = "market_posture"
)

// adviceRetries are the waits before asking again about the policies whose question failed: with a long posture.every one
// failure would otherwise keep entries refused until the next round, be it only when the posture in force has run out.
var adviceRetries = []time.Duration{30 * time.Second, 2 * time.Minute, 8 * time.Minute}

// Codes of a failed question that did not get a record. The others are the code of the failed call or stand for the
// status of the record, see questionError.
const (
	adviceErrNoData = "no_data"
	adviceErrPanic  = "panic"
)

var adviceStatusCodes = map[advice.Status]string{advice.StatusInvalid: "invalid_answer"} // others are codes themselves

// questionError is the code of a question that brought no posture, and a text for its user: what the provider said, without
// keys and URLs.
func (s *adviceSupervisor) questionError(rec advice.Record) (code, text string) {
	if rec.ErrorCode == "" {
		return cmp.Or(adviceStatusCodes[rec.Status], string(rec.Status)), strings.TrimPrefix(rec.Error, "advice: ")
	}
	text = strings.TrimPrefix(strings.TrimPrefix(rec.Error, rec.ErrorCode+": "), "llm: ")
	return rec.ErrorCode, "llm_models entry " + s.model + ": " + text
}

// adviceSetup is what a test replaces: a nil backend is the configured model, a nil clock the one of the runtime, nil
// retries are adviceRetries, a nil review or propose backend is backend.
type adviceSetup struct {
	backend advice.Backend
	review  advice.Backend
	propose advice.Backend
	clock   func() int64
	retries []time.Duration
	after   func(time.Duration) <-chan time.Time // nil = time.After
}

// adviceSupervisor implements AdviceService. Rounds and notes run on goroutines of their own; what they fail at,
// panics included, never stops the run: without a new posture the last one runs out and new entries are refused.
type adviceSupervisor struct {
	account, mode, source, model string
	identity                     string
	every, ttl, keep             time.Duration // keep is how long outcomes are
	retries                      []time.Duration
	after                        func(time.Duration) <-chan time.Time
	questions                    int // of a day, of all accounts of the configuration
	budget                       advice.Budget
	policies                     []string
	clock                        func() int64

	store     advice.Store
	engine    *advice.Engine
	prompt    advice.Prompt
	gate      *adviceGate
	snapshots *adviceSnapshots
	rt        *Runtime
	reviewer  *adviceReviewer   // nil when ai_advice.review is off or could not be built
	reviewErr string            // why it could not be built
	proposer  *aientry.Proposer // nil unless ai_advice.propose.enabled

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	once   sync.Once  // start
	push   sync.Mutex // one pushed posture at a time, so that each knows the one it replaces
	tokens sync.Once  // warning about the token budget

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
	failing      map[string]bool // policies whose last question failed
	quotaUntil   int64           // the provider refused a call for its rate or quota
}

// bindAdviceService gives a dry_run trading runtime with ai_advice its service, and the strategies the gate that
// asks it, before the first bar. An error stops the start-up in mode paper; mode shadow must not get in the way of
// trading, so the run goes on with nothing bound and its status says why. In every other run it creates nothing. That includes a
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
	if err == nil {
		var port engine.AdvicePort = s.gate
		if s.proposer != nil {
			port = proposingGate{s.gate, s.proposer}
		}
		if err = rt.Strategies.BindAdvice(mode, port); err == nil && s.reviewer != nil && s.reviewer.apply != "" {
			err = rt.Strategies.BindReview(mode, s.reviewer)
		}
		if err != nil {
			s.join()
		}
	}
	switch {
	case err == nil:
		rt.Strategies.SetExt(adviceServiceKey{}, s)
	case mode == config.AdviceShadow:
		log.Error("ai_advice: mode shadow could not start, this run records no advice and trades as usual", zap.Error(err))
		rt.Strategies.SetExt(adviceServiceKey{}, failedAdvice{AdviceStatus{Mode: mode, Source: cfg.AIAdvice.PostureSource(), Account: rt.defaultAccount,
			Failed: err.Error(), Postures: []AdvicePosture{}, Entries: AdviceEntryCounts{ByReason: map[string]int64{}}}, adviceIdentity(cfg, rt.defaultAccount)})
	default:
		return err
	}
	return nil
}

// failedAdvice is the AdviceService of a run in mode shadow whose service could not start.
type failedAdvice struct {
	status   AdviceStatus
	identity string
}

func (f failedAdvice) Status() AdviceStatus { return f.status }
func (f failedAdvice) Identity() string     { return f.identity }
func (failedAdvice) Store() advice.Store    { return nil }
func (failedAdvice) PushPosture(advice.PushedPosture) (advice.Pushed, error) {
	return advice.Pushed{}, errors.New("ai_advice: the service could not start")
}

// adviceIdentity tells the decisions of a bot and account from those of others in the same data directory.
func adviceIdentity(cfg *config.Config, account string) string {
	id, _ := json.Marshal([]string{cfg.Name, account}) // strings always marshal
	return string(id)
}

func newAdviceSupervisor(rt *Runtime, cfg *config.Config, setup adviceSetup) (_ *adviceSupervisor, err error) {
	a := cfg.AIAdvice
	limits := a.Limits()
	every, ttl, err := a.PostureTimes()
	if err != nil {
		return nil, err
	}
	s := &adviceSupervisor{account: rt.defaultAccount, mode: cfg.AdviceMode(), source: a.PostureSource(), every: every, ttl: ttl, keep: a.OutcomeKeep(),
		identity: adviceIdentity(cfg, rt.defaultAccount), retries: setup.retries, after: setup.after, rt: rt,
		budget: advice.Budget{CallsPerDay: limits.CallsPerDay, TokensPerDay: limits.TokensPerDay, USDPerDay: limits.USDPerDay},
		clock:  setup.clock, gate: newAdviceGate(a, cfg.AdviceMode() == config.AdviceShadow)}
	if s.clock == nil {
		s.clock = rt.Clock.TimeMS
	}
	if s.after == nil {
		s.after = time.After
	}
	if s.retries == nil {
		s.retries = adviceRetries
	}
	if s.questions, err = cfg.AdviceQuestions(); err != nil {
		return nil, err
	}
	var covered []*config.RunPolicyConfig
	for _, p := range cfg.TimeSeriesPolicies() {
		if a.AppliesTo(p.ID()) {
			covered = append(covered, p)
			s.policies = append(s.policies, p.ID())
		}
	}
	s.failing = map[string]bool{}
	s.snapshots = newAdviceSnapshots(rt, a, covered, every, ttl)
	options, err := s.engineOptions(cfg, setup.backend)
	if err != nil {
		return nil, err
	}
	if rt.Config.DataDir() == "" {
		return nil, errors.New("ai_advice: a data directory is required")
	}
	if shortage, _ := cfg.AdviceBudgetShortage(); shortage != "" { // start-up refuses it in mode paper
		log.Warn("ai_advice.budget.calls_per_day is too low, asking may stop before the end of the day", zap.String("cause", shortage))
	}
	if short := a.ShortPosture(); short != "" {
		log.Warn("ai_advice: a failed question can leave the run without a posture", zap.String("cause", short))
	}
	if cfg.Unnamed() { // likewise
		log.Warn("ai_advice: the bot has no name, its decisions are mixed with those of every other bot without one that uses the same data directory and account name; set name")
	}
	s.ctx, s.cancel = context.WithCancel(rt.Context())
	if s.store, err = advice.OpenStore(s.ctx, filepath.Join(rt.Config.DataDir(), "advice", "advice.sqlite")); err != nil {
		s.cancel()
		return nil, fmt.Errorf("ai_advice: %w", err)
	}
	defer func() {
		if err != nil {
			s.join()
		}
	}()
	rt.OnClose(s.stop)
	rt.OnCloseWait(s.join)
	options.Store = s.store
	if s.engine, err = advice.NewEngine(s.ctx, options); err != nil {
		return nil, fmt.Errorf("ai_advice: %w", err)
	}
	if err = s.restore(); err != nil {
		return nil, fmt.Errorf("ai_advice: read the current postures: %w", err)
	}
	reviewBackend := setup.review
	if reviewBackend == nil {
		reviewBackend = setup.backend
	}
	// reviews are an extra: whatever is wrong with them, the postures run
	if reviewer, reviewErr := newAdviceReviewer(s, rt, cfg, reviewBackend); reviewErr != nil {
		log.Error("ai_advice.review could not start, nothing is reviewed", zap.Error(reviewErr))
		s.reviewErr = reviewErr.Error()
	} else {
		s.reviewer = reviewer
	}
	s.gate.review = s.reviewer
	if a.Propose.Enabled {
		proposeBackend := setup.propose
		if proposeBackend == nil {
			proposeBackend = setup.backend
		}
		// the strategies that opted in have nothing to trade without it
		if s.proposer, err = newAdviceProposer(s, rt, cfg, proposeBackend); err != nil {
			return nil, fmt.Errorf("ai_advice.propose: %w", err)
		}
		s.gate.proposer = s.proposer
	}
	s.spawn("runtime.advice notes", func() { s.gate.work(s.ctx, s.store) })
	s.spawn("runtime.advice prune", s.keepBounded)
	return s, nil
}

// engineOptions are the options of the decision engine without its store.
func (s *adviceSupervisor) engineOptions(cfg *config.Config, backend advice.Backend) (advice.Options, error) {
	o := advice.Options{Mode: advice.ModePaper, Identity: s.identity, Budget: s.budget, PostureTTL: s.ttl,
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
	case config.PostureOff: // only proposals or applied reviews, this engine never asks
		if !cfg.AIAdvice.ActsOnEntries() {
			return o, fmt.Errorf("ai_advice: posture.source %q leaves nothing to decide", s.source)
		}
		o.Mode, o.Budget = advice.ModePush, advice.Budget{}
		s.gate.noPosture = true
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
		backend = adviceModel{caller, model, adviceSchemaName}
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
	schema string // name the provider is given for the answer
}

func (m adviceModel) Call(ctx context.Context, system, user string, schema json.RawMessage, maxTokens int) (advice.Reply, error) {
	r, err := m.caller.CallStructured(ctx, llm.StructuredRequest{System: system, User: user, SchemaName: m.schema, Schema: schema, MaxTokens: maxTokens})
	reply := advice.Reply{Text: r.Text, Model: r.Model, StopReason: r.StopReason, InTokens: r.InTokens, OutTokens: r.OutTokens, UsageKnown: r.UsageKnown}
	if usd, known := llm.CostUSD(m.cfg, r); known {
		reply.CostUSD = &usd
	}
	if failed := (*llm.CallError)(nil); errors.As(err, &failed) {
		err = &advice.CallError{Code: failed.Code, Free: failed.Unprocessed, Err: err}
	}
	return reply, err
}

// restore publishes the postures an earlier process of this bot and account left in force, those of the configured
// source and model that do not last longer than the configuration now allows. One from the future was stored under a
// wrong clock: it would make every new answer look older than itself.
func (s *adviceSupervisor) restore() error {
	if s.source == config.PostureOff {
		return nil
	}
	ctx, cancel := context.WithTimeout(s.ctx, adviceSetupWait)
	defer cancel()
	now := s.clock()
	recs, err := s.store.List(ctx, advice.Query{Kind: advice.KindPosture, Account: s.account, Identity: s.identity, Status: advice.StatusOK, FromMS: max(1, now-advice.MaxPostureTTL.Milliseconds()-adviceAskWait.Milliseconds())})
	if err != nil {
		return err
	}
	for _, rec := range recs {
		pushed := rec.PromptID == ""
		if rec.Identity != s.identity || rec.Account != s.account || rec.ModelEntry != s.model || rec.VisibleAtMS > now+advice.MaxClockLeadMS {
			continue
		}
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

// prune deletes the outcomes of the run that are older than configured.
func (s *adviceSupervisor) prune() {
	ctx, cancel := context.WithTimeout(s.ctx, adviceSetupWait)
	defer cancel()
	if _, err := s.store.PruneOutcomes(ctx, s.identity, s.account, s.clock()-s.keep.Milliseconds()); err != nil && s.ctx.Err() == nil {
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
	s.once.Do(func() {
		if r := s.reviewer; r != nil && r.exitsEvery > 0 {
			if _, err := scheduler.AddFunc("@every 1m", r.poke); err != nil {
				log.Error("ai_advice: cannot schedule the reviews of positions", zap.Error(err))
			}
		}
		if s.source != config.PostureBuiltin {
			return
		}
		if _, err := scheduler.AddFunc("@every "+s.every.String(), s.trigger); err != nil {
			log.Error("ai_advice: cannot schedule the questions, no posture will come", zap.Error(err))
		}
		// a posture of the run before is used up first if it lasts until the next round is answered
		if len(s.uncovered(s.clock()+(s.every+adviceAskWait).Milliseconds())) > 0 {
			s.trigger()
		}
	})
}

// uncovered are the policies without a posture in force at a time, as far as it is known now.
func (s *adviceSupervisor) uncovered(atMS int64) []string {
	return slices.DeleteFunc(slices.Clone(s.policies), func(p string) bool {
		_, _, state := s.gate.posture(p, advice.AllInstruments, "", atMS)
		return state == advice.PostureActive
	})
}

// trigger starts the round of the timer and returns. It does nothing while the budget of the day is used up, and counts
// the round as skipped while the one before is running.
func (s *adviceSupervisor) trigger() { s.begin(s.policies, 0) }

// begin starts a round about some policies; retry 0 is the one of the timer.
func (s *adviceSupervisor) begin(policies []string, retry int) {
	now := s.clock()
	s.gate.forgetFuture(now)
	s.mu.Lock()
	switch {
	case s.closed || s.resting(now):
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
	tick := s.ticks
	s.wg.Add(1)
	s.mu.Unlock()
	goroutine.Detached("runtime.advice round", func() {
		defer s.wg.Done()
		defer func() {
			s.mu.Lock()
			s.running = false
			s.mu.Unlock()
			s.askAgain(tick, retry)
		}()
		s.round(policies, now)
	})
}

// lacking are the policies whose last question failed.
func (s *adviceSupervisor) lacking() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(s.policies), func(p string) bool { return !s.failing[p] })
}

// nextRetry is when to ask again about policies whose question failed, and the number of that retry; false leaves it to
// the next round. After the waits of adviceRetries nothing is asked until shortly before a posture in force runs out, so
// that an answer can still come in time, and when it does run out; the waits start over then. None is longer than until
// the posture runs out, or until the next round.
func (s *adviceSupervisor) nextRetry(policies []string, retry int) (wait time.Duration, next int, ok bool) {
	now := s.clock()
	var left time.Duration // of the posture that runs out first
	for _, p := range policies {
		if view, _, state := s.gate.posture(p, advice.AllInstruments, "", now); state == advice.PostureActive {
			if d := time.Duration(view.ExpiresMS-now) * time.Millisecond; left == 0 || d < left {
				left = d
			}
		}
	}
	switch {
	case retry < len(s.retries) && s.retries[retry] < s.every:
		wait, next = s.retries[retry], retry+1
		if left > 0 {
			wait = min(wait, left)
		}
	case left > adviceAskWait:
		wait = left - adviceAskWait
	default:
		wait = left
	}
	return wait, next, wait > 0 && wait < s.every
}

// askAgain prepares the next early retry after a round in which a question failed, whether or not a posture is still in
// force. The wait ends with the run and comes to nothing when another round has started in the meantime.
func (s *adviceSupervisor) askAgain(tick int64, retry int) {
	failing := s.lacking()
	if len(failing) == 0 {
		return
	}
	wait, next, ok := s.nextRetry(failing, retry)
	if !ok {
		return
	}
	due := s.after(wait)
	s.spawn("runtime.advice retry", func() {
		select {
		case <-s.ctx.Done():
			return
		case <-due:
		}
		s.mu.Lock()
		current := s.ticks == tick
		s.mu.Unlock()
		policies := s.lacking()
		if !current || len(policies) == 0 {
			return
		}
		if !s.spare(len(policies)) {
			log.Info("ai_advice: not asking again early, the calls left today are kept for the regular questions")
			return
		}
		s.begin(policies, next)
	})
}

// spare reports whether n more calls leave enough of the budget for the regular questions of the rest of the day.
func (s *adviceSupervisor) spare(n int) bool {
	ctx, cancel := context.WithTimeout(s.ctx, adviceStoreWait)
	defer cancel()
	now := s.clock()
	used, err := s.store.ClassUsage(ctx, advice.BudgetPosture, "", now-now%adviceDayMS)
	if err != nil {
		return false
	}
	every := s.every.Milliseconds()
	perRound := int64(s.questions) / ((adviceDayMS + every - 1) / every)
	regular := (adviceDayMS - now%adviceDayMS) / every * perRound
	return int64(used.Calls)+int64(n)+regular <= int64(s.budget.CallsPerDay)
}

// round asks once about each of the policies.
func (s *adviceSupervisor) round(policies []string, nowMS int64) {
	queue := make(chan string, len(policies))
	for _, p := range policies {
		queue <- p
	}
	close(queue)
	var workers sync.WaitGroup
	for range min(adviceWorkers, len(policies)) {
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
			s.failed(policy, adviceErrPanic, "see the log")
		}
	}()
	s.mu.Lock()
	idle := s.resting(s.clock()) || s.closed
	s.mu.Unlock()
	if idle {
		return
	}
	snapshot, err := s.snapshots.build(s.ctx, policy, nowMS)
	if err != nil {
		s.failed(policy, adviceErrNoData, "no instrument has enough recent closed bars in the database")
		return
	}
	point := advice.Point{Kind: advice.KindPosture, Policy: policy, Account: s.account, Instrument: advice.AllInstruments, BarEndMS: nowMS}
	deadline := time.UnixMilli(s.clock()).Add(adviceAskWait)
	ctx, cancel := context.WithTimeout(s.ctx, adviceAskWait+adviceStoreWait) // holds also when the clock is changed meanwhile
	defer cancel()
	rec, _ := s.engine.Ask(ctx, point, s.prompt, snapshot, advice.Bounds{}, deadline)
	s.watchTokens(rec)
	s.noteQuota(rec)
	switch rec.Status {
	case advice.StatusOK:
		s.gate.publish(rec)
		s.mu.Lock()
		s.failures, s.lastError = 0, ""
		delete(s.failing, policy)
		s.mu.Unlock()
	case advice.StatusOverBudget:
		if !s.trip(rec) {
			s.failedAs(policy, rec)
		}
	default:
		s.failedAs(policy, rec)
	}
}

func (s *adviceSupervisor) failedAs(policy string, rec advice.Record) {
	code, text := s.questionError(rec)
	s.failed(policy, code, text)
}

func (s *adviceSupervisor) failed(policy, code, text string) {
	if s.ctx.Err() != nil {
		return
	}
	s.mu.Lock()
	s.failures++
	s.lastError = code + ": " + text
	s.failing[policy] = true
	n := s.failures
	s.mu.Unlock()
	log.Warn("ai_advice: no new posture, the last one runs out", zap.String("policy", policy), zap.String("cause", code), zap.String("error", text), zap.Int("failures", n))
}

// resting reports whether the budget of the day is used up. A breaker that lasts beyond the day was set under a clock
// that ran ahead. s.mu is held.
func (s *adviceSupervisor) resting(nowMS int64) bool {
	if s.breakerUntil-nowMS > adviceDayMS {
		s.breaker, s.breakerUntil = "", 0
	}
	return nowMS < s.breakerUntil
}

// trip stops asking until the end of the UTC day a question was too much for. It reports false when that day is over.
func (s *adviceSupervisor) trip(rec advice.Record) bool {
	until := rec.AskedMS - rec.AskedMS%adviceDayMS + adviceDayMS
	if until <= s.clock() {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if until > s.breakerUntil {
		s.breaker, s.breakerUntil = rec.Error, until
		log.Warn("ai_advice: not asking again today", zap.String("cause", rec.Error))
	}
	return true
}

// watchTokens warns once when a day of questions like this one takes more tokens than the budget has. A provider that
// does not report its use is charged with the most a question can take.
func (s *adviceSupervisor) watchTokens(rec advice.Record) {
	if day := rec.Charge.Tokens * int64(s.questions); day > s.budget.TokensPerDay {
		s.tokens.Do(func() {
			log.Warn("ai_advice.budget.tokens_per_day is too low, asking stops before the end of the day", zap.Int64("tokens_of_a_question", rec.Charge.Tokens),
				zap.Int("questions_a_day", s.questions), zap.Int64("tokens_per_day", s.budget.TokensPerDay), zap.Bool("usage_reported", rec.InTokens != nil))
		})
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
	usage, err := s.store.ClassUsage(ctx, advice.BudgetPosture, s.identity, now-now%adviceDayMS)
	shared, sharedErr := s.store.ClassUsage(ctx, advice.BudgetPosture, "", now-now%adviceDayMS)
	out.Usage, out.SharedUsage, out.UsageKnown = usage, shared, err == nil && sharedErr == nil
	out.ClockLeadMS = s.engine.ClockLeadMS()
	if s.source == config.PostureBuiltin {
		for i := range out.Postures {
			if p := &out.Postures[i]; p.Instrument == advice.AllInstruments {
				p.Bars, p.BarsWanted = s.snapshots.barsSeen(p.Policy), adviceBars
			}
		}
	}
	if s.reviewer != nil {
		out.Review = s.reviewer.status(ctx, now)
	} else if s.reviewErr != "" {
		out.Review = &AdviceReviewStatus{Unavailable: s.reviewErr, Skipped: map[string]int64{}}
	}
	if s.proposer != nil {
		propose := s.proposer.Status()
		out.Propose = &propose
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.resting(now) {
		out.Breaker, out.BreakerUntilMS = s.breaker, s.breakerUntil
	}
	out.Ticks, out.SkippedTicks, out.Running, out.LastTickMS = s.ticks, s.skipped, s.running, s.lastTick
	out.Failures, out.LastError = s.failures, s.lastError
	return out
}

// Identity implements AdviceService.
func (s *adviceSupervisor) Identity() string { return s.identity }

// Store implements AdviceService.
func (s *adviceSupervisor) Store() advice.Store { return s.store }

// PushPosture implements AdviceService.
func (s *adviceSupervisor) PushPosture(p advice.PushedPosture) (advice.Pushed, error) {
	if s.source != config.PosturePush {
		return advice.Pushed{}, errors.New("ai_advice: pushed postures need posture.source: push")
	}
	if p.Account == "" {
		p.Account = s.account
	}
	if p.Account != s.account {
		return advice.Pushed{}, fmt.Errorf("ai_advice: this run trades account %q", s.account)
	}
	if !slices.Contains(s.policies, p.Policy) {
		return advice.Pushed{}, fmt.Errorf("ai_advice: %q is no policy that takes advice in this run", p.Policy)
	}
	if p.Instrument != advice.AllInstruments && !slices.ContainsFunc(s.snapshots.targets(p.Policy, nil), func(t adviceTarget) bool { return t.label == p.Instrument }) {
		return advice.Pushed{}, fmt.Errorf("ai_advice: policy %q does not trade %q, name <market>@<symbol> or %s", p.Policy, p.Instrument, advice.AllInstruments)
	}
	if !s.enter() {
		return advice.Pushed{}, errors.New("ai_advice: the run is stopping")
	}
	defer s.wg.Done()
	s.push.Lock()
	defer s.push.Unlock()
	rec, _, err := s.engine.Push(s.ctx, p)
	out := advice.Pushed{Record: rec}
	if err != nil {
		return out, err
	}
	if old, ok := s.gate.line.Replaced(rec); ok {
		out.ReplacedID, out.Looser = old.ID, rec.Verdict.Looser(old.Verdict)
	}
	s.gate.publish(rec)
	return out, nil
}
