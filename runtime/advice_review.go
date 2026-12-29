package runtime

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/llm"
	"github.com/banbox/banbot/llm/advice"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// The reviewer asks a model what it would do with single orders of a dry_run: a new entry that has become an order,
// and open positions from time to time. It holds no way to change an order and returns nothing to the gate. Unless
// ai_advice.review.apply is on (advice_apply.go), every record and outcome it stores is hypothetical whatever the mode
// of the postures. It has a budget, a breaker and an engine of its own. The trading goroutine only leaves a copy of an entry and queues it; model calls,
// snapshots and store writes happen on the goroutines of the reviewer.

const (
	reviewWorkers    = 2
	reviewQueue      = 64
	reviewNamed      = 256 // entries the gate has named that have not become an order yet
	reviewNamedKeep  = time.Minute
	reviewMinTF      = engine.ReviewMinTF
	reviewEntryGap   = 15 * time.Minute // between two questions about entries of a policy, instrument and side
	reviewLotGap     = 15 * time.Minute // between two questions about a position
	reviewLotPerDay  = 12
	reviewFailures   = 5 // failed questions in a row that open the breaker
	reviewRestMin    = 10 * time.Minute
	reviewRestMax    = 2 * time.Hour
	reviewSeqKeys    = 4096
	reviewSchemaName = "risk_review"
	// reviewPositionShare is the part of the budget position questions may take, the rest is left to entries.
	reviewPositionShare = 0.6
	// reviewPaceFloor is the part of the budget usable at the start of the UTC day; the rest opens evenly over it.
	reviewPaceFloor = 0.15
)

// Why an eligible order was not reviewed; the keys of AdviceReviewStatus.Skipped.
const (
	reviewSkipBlocked  = "posture_blocked"
	reviewSkipTF       = "ineligible_tf"
	reviewSkipAux      = "aux_tf"
	reviewSkipRate     = "rate"
	reviewSkipQueue    = "queue_full"
	reviewSkipBudget   = "budget"
	reviewSkipBreaker  = "breaker"
	reviewSkipDeadline = "deadline"
	reviewSkipData     = "no_data"
	reviewSkipStore    = "store"
	reviewSkipNoOrder  = "no_order"
	reviewSkipHeld     = "positions_unreadable"
	reviewSkipPanic    = "panic"
)

// Triggers of a review.
const (
	reviewTriggerEntry   = "entry"
	reviewTriggerCadence = "cadence"
	reviewTriggerAdverse = "adverse"
)

// AdviceReviewStatus is what the reviewer of single orders reports since the start of the run. What it records is
// hypothetical, except what Applied counts in mode paper.
type AdviceReviewStatus struct {
	// Unavailable is why the reviewer could not be built, "" when it runs. The postures run without it.
	Unavailable string `json:"unavailable,omitempty"`

	Entries   bool `json:"entries"`
	Positions bool `json:"positions"`

	Usage       advice.Usage `json:"usage"`        // of this bot and account in the current UTC day
	SharedUsage advice.Usage `json:"shared_usage"` // of everyone who uses the store, which the limits are for
	UsageKnown  bool         `json:"usage_known"`
	Limits      AdviceLimits `json:"limits"`

	Breaker        string `json:"breaker"` // why the model is not asked at the moment, "" when it is
	BreakerUntilMS int64  `json:"breaker_until_ms"`

	// Eligible counts the entries that became orders and the positions that were due and could be reviewed; OK of them
	// have a review. Asked and Failed count the calls.
	Eligible int64 `json:"eligible"`
	Asked    int64 `json:"asked"`
	OK       int64 `json:"ok"`
	Failed   int64 `json:"failed"`
	// Skipped counts what was not reviewed by reason, SkippedByKind the same per kind of review.
	Skipped       map[string]int64            `json:"skipped"`
	SkippedByKind map[string]map[string]int64 `json:"skipped_by_kind,omitempty"`
	LastError     string                      `json:"last_error"`

	// Apply is "" unless ai_advice.review.apply is on: paper when the counts below changed orders, shadow when they are
	// what would have been done. Applied counts actions: veto, close, shrink, reduce and stop. Dropped counts answers
	// that did nothing, by reason.
	Apply   string           `json:"apply,omitempty"`
	Applied map[string]int64 `json:"applied,omitempty"`
	Dropped map[string]int64 `json:"dropped,omitempty"`
}

// reviewEntry is what the gate keeps of a new entry until it has an order: values only.
type reviewEntry struct {
	policy, instrument, timeframe, tag string
	barMS, atMS                        int64
	short                              bool
	price, stop                        float64
	hasStop                            bool
	orderType                          int
	limit, trigger, takeProfit         float64
	callback, amount, legalCost        float64
	ratio                              float64  // the fraction of the size the real order has
	hypothetical                       *float64 // what a shadow posture would have left of it
	noPosture                          bool
	seq                                int
	skip                               string // why it is not asked about, "" when it is
}

// reviewItem is one question to ask.
type reviewItem struct {
	trigger  string
	entry    reviewEntry
	position orders.AdvicePosition
	policy   string
	ins      string // <market>@<symbol> of a position
	barMS    int64  // of a position
	seq      int    // of a position
	sameSide int    // positions of the policy on the instrument
	entrySeq int    // of a position among those entered in the same bar with its side and tag
	order    advice.OrderRef
	deadline int64
}

type reviewSeqKey struct {
	kind                          advice.Kind
	policy, instrument, timeframe string
	barMS                         int64
	tag, side                     string
}

type reviewRateKey struct{ policy, instrument, side string }

// reviewLot is what the reviewer remembers about an open position.
type reviewLot struct {
	slot    int64 // cadence slot that was asked about or passed over
	adverse bool  // asked about its adverse move
	lastMS  int64
	day     int64
	today   int
}

type adviceReviewer struct {
	s          *adviceSupervisor
	cfg        config.AIAdviceReview
	applies    func(policy string) bool
	engine     *advice.Engine
	prompts    map[advice.Kind]advice.Prompt
	deadline   time.Duration
	exitsEvery time.Duration
	budget     advice.Budget
	started    int64 // and after a correction of the clock, the time of it
	lastTick   int64 // the tick goroutine only

	apply   string // "" = only recorded, else paper or shadow
	writes  chan applyWrite
	waiting map[applyKey][]applyAnswer // guarded by mu
	taken   map[string]applyAnswer     // by record ID, until ReviewDone; guarded by mu
	applied map[string]int64           // guarded by mu
	dropped map[string]int64           // guarded by mu

	queue chan reviewItem
	ticks chan struct{}
	lots  map[string]*reviewLot // by history key; the tick goroutine only

	mu          sync.Mutex // map and counter access only, never held across input or output
	named       map[string]reviewEntry
	seqs        map[reviewSeqKey]int
	rates       map[reviewRateKey]int64
	eligible    int64
	asked       int64
	ok          int64
	failed      int64
	skipped     map[advice.Kind]map[string]int64
	lastError   string
	failures    int
	rest        time.Duration
	restUntil   int64
	budgetUntil int64
}

// newAdviceReviewer builds the reviewer of a supervisor whose store is open, nil when review is off. Its goroutines are
// those of the supervisor and end with it.
func newAdviceReviewer(s *adviceSupervisor, rt *Runtime, cfg *config.Config, backend advice.Backend) (*adviceReviewer, error) {
	review := cfg.AIAdvice.Review
	if !review.Enabled() {
		return nil, nil
	}
	if rt.Core.IsReal() || core.RealEnv(cfg.Env) {
		return nil, errors.New("ai_advice.review is never used on a real or testnet account")
	}
	deadline, exitsEvery, err := review.Times()
	if err != nil {
		return nil, err
	}
	limits := review.Limits()
	entry := cfg.AIAdvice.ReviewModel()
	model, err := cfg.GetLLMModel(entry)
	if err != nil {
		return nil, fmt.Errorf("ai_advice.review.model: %w", err)
	}
	priced := model.PriceIn != nil && model.PriceOut != nil
	usd := limits.USD
	if !priced && usd > 0 {
		log.Warn("ai_advice.review: the model has no price_in and price_out, the reviews have no USD limit", zap.String("model", entry))
		usd = 0
	}
	if s.mode == config.AdvicePaper && s.source == config.PostureBuiltin && entry == cfg.AIAdvice.Model {
		log.Warn("ai_advice.review uses the model entry of the postures: they share the provider's rate limit and quota, and a posture that "+
			"cannot be had stops new entries. Reviews stand down when postures are in trouble, but they can use the quota up first; set ai_advice.review.model",
			zap.String("model", entry))
	}
	r := &adviceReviewer{s: s, cfg: review, applies: cfg.AIAdvice.AppliesTo, deadline: deadline, exitsEvery: exitsEvery, started: s.clock(),
		budget: advice.Budget{CallsPerDay: limits.CallsPerDay, TokensPerDay: limits.TokensPerDay, USDPerDay: usd},
		queue:  make(chan reviewItem, reviewQueue), ticks: make(chan struct{}, 1), lots: map[string]*reviewLot{},
		named: map[string]reviewEntry{}, seqs: map[reviewSeqKey]int{}, rates: map[reviewRateKey]int64{}, skipped: map[advice.Kind]map[string]int64{},
		prompts: map[advice.Kind]advice.Prompt{}}
	for _, kind := range []advice.Kind{advice.KindEntry, advice.KindExit} {
		prompt, ok := advice.PromptFor(kind)
		if !ok {
			return nil, fmt.Errorf("ai_advice: the %s prompt is missing", kind)
		}
		r.prompts[kind] = prompt
	}
	if backend == nil {
		caller, err := llm.NewStructuredCaller(model)
		if err != nil {
			return nil, fmt.Errorf("ai_advice.review.model: %w", err)
		}
		backend = adviceModel{caller, model, reviewSchemaName}
	}
	// an engine of its own, in shadow mode unless a paper run applies what it records
	mode := advice.ModeShadow
	if review.Apply && s.mode == config.AdvicePaper {
		mode = advice.ModePaper
	}
	o := advice.Options{Backend: backend, Store: s.store, Mode: mode, Identity: s.identity, ModelEntry: entry,
		Budget: r.budget, PostureTTL: s.ttl, Secrets: []string{model.APIKey}, Clock: func() time.Time { return time.UnixMilli(s.clock()) }}
	if priced {
		o.PriceInUSD, o.PriceOutUSD = *model.PriceIn, *model.PriceOut
	}
	if r.engine, err = advice.NewEngine(s.ctx, o); err != nil {
		return nil, fmt.Errorf("ai_advice.review: %w", err)
	}
	if review.Apply {
		r.startApply(s.mode)
	}
	for range reviewWorkers {
		s.spawn("runtime.advice review", r.work)
	}
	if r.exitsEvery > 0 {
		s.spawn("runtime.advice review positions", r.watch)
	}
	return r, nil
}

func (r *adviceReviewer) skip(kind advice.Kind, reason string) {
	r.mu.Lock()
	r.count(kind, reason)
	r.mu.Unlock()
}

// count notes what was left out. r.mu is held.
func (r *adviceReviewer) count(kind advice.Kind, reason string) {
	if r.skipped[kind] == nil {
		r.skipped[kind] = map[string]int64{}
	}
	r.skipped[kind][reason]++
}

// sweep counts the entries that were named and never became an order. r.mu is held.
func (r *adviceReviewer) sweep(nowMS int64) {
	maps.DeleteFunc(r.named, func(_ string, e reviewEntry) bool {
		if nowMS-e.atMS < reviewNamedKeep.Milliseconds() {
			return false
		}
		r.count(advice.KindEntry, cmp.Or(e.skip, reviewSkipNoOrder))
		return true
	})
}

// seq counts the questions with the same key, from 0. r.mu is held.
func (r *adviceReviewer) seq(key reviewSeqKey) int {
	if len(r.seqs) >= reviewSeqKeys {
		clear(r.seqs)
	}
	n := r.seqs[key]
	r.seqs[key] = n + 1
	return n
}

// name keeps a copy of a new entry until it has an order. A refusal is counted here: it never has one. It runs on the
// trading goroutine: memory only.
func (r *adviceReviewer) name(id string, ask engine.AdviceAsk, req *strat.EnterReq, gate strat.AdviceGate, underPosture bool) {
	if !r.cfg.Entries || req == nil || !r.applies(ask.Policy) {
		return
	}
	defer r.recovered("note an entry")
	shadow := r.s.mode == config.AdviceShadow
	if !shadow && gate.Act == strat.AdviceBlock {
		r.skip(advice.KindEntry, reviewSkipBlocked)
		return
	}
	if id == "" {
		r.skip(advice.KindEntry, reviewSkipNoOrder)
		return
	}
	e := reviewEntry{policy: ask.Policy, instrument: ask.Instrument, timeframe: ask.TimeFrame, tag: req.Tag, barMS: ask.BarMS, atMS: ask.NowMS,
		short: ask.Short, price: ask.Price, stop: ask.StopPrice, hasStop: ask.HasStop, orderType: req.OrderType, limit: req.Limit,
		trigger: req.Stop, takeProfit: req.TakeProfit, callback: req.CallbackPct, amount: req.Amount, legalCost: req.LegalCost,
		ratio: 1, noPosture: !underPosture}
	// only an applied posture changes the order; a shadow one says what it would have done
	switch {
	case !shadow && gate.Act == strat.AdviceScale:
		e.ratio = gate.Ratio
	case shadow && underPosture:
		would := gate.Ratio
		if gate.Act == strat.AdviceBlock {
			would = 0
		}
		e.hypothetical = &would
	}
	tf := time.Duration(reviewTFMS(ask.TimeFrame)) * time.Millisecond
	switch {
	case tf < reviewMinTF:
		e.skip = reviewSkipTF
	case ask.DecisionTF != "":
		e.skip = reviewSkipAux
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if e.skip == "" {
		e.seq = r.seq(reviewSeqKey{advice.KindEntry, e.policy, e.instrument, e.timeframe, e.barMS, e.tag, advice.SideOf(e.short)})
	}
	if len(r.named) >= reviewNamed {
		r.sweep(ask.NowMS)
		if len(r.named) >= reviewNamed {
			r.count(advice.KindEntry, reviewSkipQueue)
			return
		}
	}
	r.named[id] = e
}

// ordered queues the question about an entry that has become an order. It runs on the trading goroutine, maybe under
// the lock of the order manager: memory only, and it never waits.
func (r *adviceReviewer) ordered(id string, order advice.OrderRef) {
	defer r.recovered("queue an entry")
	if r.s.ctx.Err() != nil {
		return
	}
	now := r.s.clock()
	r.mu.Lock()
	defer r.mu.Unlock()
	e, known := r.named[id]
	if !known {
		return
	}
	delete(r.named, id)
	if e.skip != "" {
		r.count(advice.KindEntry, e.skip)
		return
	}
	r.eligible++
	tfMS := adviceTFMS(e.timeframe)
	key := reviewRateKey{e.policy, e.instrument, advice.SideOf(e.short)}
	if last, ok := r.rates[key]; ok && now >= last && now-last < max(tfMS, reviewEntryGap.Milliseconds()) {
		r.count(advice.KindEntry, reviewSkipRate)
		r.notAsked(e, reviewSkipRate)
		return
	}
	deadline := now + r.deadline.Milliseconds()
	if next := e.barMS + tfMS; next > now && next < deadline {
		deadline = next
	}
	select {
	case r.queue <- reviewItem{trigger: reviewTriggerEntry, entry: e, policy: e.policy, order: order, deadline: deadline}:
		r.rates[key] = now
	default:
		r.count(advice.KindEntry, reviewSkipQueue)
	}
}

// notAsked keeps, for a replay of a run that applies, that an entry was passed over for the rate or budget limit. It
// takes no lock and never waits.
func (r *adviceReviewer) notAsked(e reviewEntry, why string) {
	if r.apply == "" {
		return
	}
	r.write(applyWrite{why: why, skip: &advice.Point{Kind: advice.KindEntry, Policy: e.policy, Account: r.s.account,
		Instrument: e.instrument, TimeFrame: e.timeframe, BarEndMS: e.barMS, Tag: e.tag, Side: advice.SideOf(e.short), Seq: e.seq}})
}

// reviewTFMS is the length of a bar, 0 for a job that runs on events.
func reviewTFMS(timeframe string) int64 {
	if ormSeries.ValidateKlineTimeframe(timeframe) != nil {
		return 0
	}
	return adviceTFMS(timeframe)
}

func (r *adviceReviewer) recovered(what string) {
	if cause := recover(); cause != nil {
		_ = goroutine.Panicked("runtime.advice review: "+what, cause)
	}
}

func (r *adviceReviewer) work() {
	for {
		select {
		case <-r.s.ctx.Done():
			return
		case item := <-r.queue:
			r.review(item)
		}
	}
}

// yield waits while a round of postures is running, which shares the provider, and reports whether there is still time.
func (r *adviceReviewer) yield(deadlineMS int64) bool {
	limit := time.NewTimer(time.Duration(deadlineMS-r.s.clock()) * time.Millisecond)
	defer limit.Stop()
	for {
		r.s.mu.Lock()
		busy := r.s.running
		r.s.mu.Unlock()
		if !busy {
			return r.s.clock() < deadlineMS
		}
		select {
		case <-r.s.ctx.Done():
			return false
		case <-limit.C:
			return false
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// resting reports whether a breaker of the reviewer is open.
func (r *adviceReviewer) resting(nowMS int64) (string, int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	// one that lasts beyond a day was set under a clock that ran ahead
	if r.budgetUntil-nowMS > adviceDayMS {
		r.budgetUntil = 0
	}
	if r.restUntil-nowMS > reviewRestMax.Milliseconds() {
		r.restUntil = 0
	}
	switch {
	case nowMS < r.budgetUntil:
		return "daily review budget used up", r.budgetUntil
	case nowMS < r.restUntil:
		return "review questions keep failing", r.restUntil
	}
	return "", 0
}

// allowance is the part of the budget a question may use now: it opens over the day, and positions leave a part to
// entries. false = nothing is left for it; the whole budget of the day opens the breaker.
func (r *adviceReviewer) allowance(ctx context.Context, nowMS int64, position bool) (advice.Budget, string) {
	ctx, cancel := context.WithTimeout(ctx, adviceStoreWait)
	defer cancel()
	dayStart := nowMS - nowMS%adviceDayMS
	used, err := r.s.store.ClassUsage(ctx, advice.BudgetReview, "", dayStart)
	if err != nil {
		return advice.Budget{}, reviewSkipStore
	}
	full := r.budget
	if used.Calls >= full.CallsPerDay || used.Tokens >= full.TokensPerDay || full.USDPerDay > 0 && used.USD >= full.USDPerDay {
		r.mu.Lock()
		tripped := r.budgetUntil < dayStart+adviceDayMS
		if tripped {
			r.budgetUntil = dayStart + adviceDayMS
		}
		r.mu.Unlock()
		if tripped { // not under the lock, which the trading goroutine takes too
			log.Warn("ai_advice.review: the budget of the day is used up, not reviewing until tomorrow")
		}
		return advice.Budget{}, reviewSkipBudget
	}
	share := reviewPaceFloor + (1-reviewPaceFloor)*float64(nowMS-dayStart)/float64(adviceDayMS)
	if position {
		share *= reviewPositionShare
	}
	limit := advice.Budget{CallsPerDay: int(math.Ceil(float64(full.CallsPerDay) * share)), TokensPerDay: int64(float64(full.TokensPerDay) * share),
		USDPerDay: full.USDPerDay * share}
	if used.Calls >= limit.CallsPerDay || used.Tokens >= limit.TokensPerDay || full.USDPerDay > 0 && used.USD >= limit.USDPerDay {
		return advice.Budget{}, reviewSkipBudget
	}
	return limit, ""
}

// review asks one question and records what the answer would have done. Nothing else comes of it.
func (r *adviceReviewer) review(item reviewItem) {
	position := item.trigger != reviewTriggerEntry
	kind := advice.KindEntry
	if position {
		kind = advice.KindExit
	}
	defer func() {
		if cause := recover(); cause != nil {
			_ = goroutine.Panicked("runtime.advice review", cause)
			r.skip(kind, reviewSkipPanic)
		}
	}()
	ctx := r.s.ctx
	now := r.s.clock()
	if now >= item.deadline {
		r.skip(kind, reviewSkipDeadline)
		return
	}
	if why, _ := r.resting(now); why != "" {
		r.skip(kind, reviewSkipBreaker)
		return
	}
	if !r.yield(item.deadline) {
		if ctx.Err() == nil {
			r.skip(kind, reviewSkipDeadline)
		}
		return
	}
	if why := r.s.postureTrouble(r.s.clock()); why != "" {
		r.skip(kind, why)
		return
	}
	limit, why := r.allowance(ctx, r.s.clock(), position)
	if why != "" {
		r.skip(kind, why)
		if why == reviewSkipBudget && !position {
			r.notAsked(item.entry, why)
		}
		return
	}
	var q question
	var err error
	if position {
		q, err = r.s.positionQuestion(ctx, item)
	} else {
		q, err = r.s.entryQuestion(ctx, item)
	}
	if err != nil {
		if ctx.Err() == nil {
			reason := reviewSkipData
			if errors.Is(err, errReviewPositions) {
				reason = reviewSkipHeld
			}
			r.skip(kind, reason)
		}
		return
	}
	var rec advice.Record
	var v advice.Verdict
	stood := r.s.guarded(ctx, func(ctx context.Context) {
		rec, v = r.engine.AskWithin(ctx, q.point, r.prompts[kind], q.snapshot, q.bounds, time.UnixMilli(item.deadline), limit)
	})
	r.s.noteQuota(rec)
	switch rec.Status {
	case advice.StatusOK:
	case advice.StatusOverBudget:
		r.skip(kind, reviewSkipBudget) // the engine recorded it
		return
	case advice.StatusExpired:
		r.skip(kind, reviewSkipDeadline)
		return
	case advice.StatusAbandoned:
		if stood != "" {
			r.skip(kind, stood)
		}
		return
	default:
		if rec.Sent {
			r.failure(string(rec.Status))
		} else {
			r.skip(kind, reviewSkipStore)
		}
		return
	}
	r.mu.Lock()
	r.asked++
	r.ok++
	r.failures, r.rest, r.restUntil, r.lastError = 0, 0, 0, ""
	r.mu.Unlock()
	r.record(item, rec, v, q.bounds)
	r.offer(item, rec, v, q.bounds)
}

func (r *adviceReviewer) failure(code string) {
	if r.s.ctx.Err() != nil {
		return
	}
	now := r.s.clock()
	r.mu.Lock()
	r.asked++
	r.failed++
	r.failures++
	r.lastError = code
	var rest time.Duration
	if r.failures >= reviewFailures && now >= r.restUntil {
		r.rest = min(max(2*r.rest, reviewRestMin), reviewRestMax)
		r.restUntil = now + r.rest.Milliseconds()
		rest = r.rest
	}
	r.mu.Unlock()
	if rest > 0 {
		log.Warn("ai_advice.review: questions keep failing, resting", zap.String("cause", code), zap.Duration("for", rest))
	}
}

// record stores the hypothetical outcome of an answered review, which the score reads.
func (r *adviceReviewer) record(item reviewItem, rec advice.Record, v advice.Verdict, b advice.Bounds) {
	row := advice.Outcome{ID: rec.ID + "/r", RecordID: rec.ID, AtMS: rec.VisibleAtMS, Instrument: rec.Instrument, Side: rec.Side,
		Hypothetical: true, Trigger: item.trigger, OrderRef: item.order, Act: advice.EffectPassed}
	tightens := v.StopPrice != 0 && v.StopPrice != b.StopPrice
	if item.trigger == reviewTriggerEntry {
		switch {
		case !v.Allow:
			row.Act = advice.EffectBlocked
		case v.Ratio < 1:
			row.Act, row.Ratio = advice.EffectReduced, v.Ratio
		case tightens:
			row.Act, row.Ratio = advice.EffectStopMoved, 1
		default:
			row.Ratio = 1
		}
	} else {
		row.OrderRef = advice.OrderRef{ID: strconv.FormatInt(item.position.OrderID, 10), HistoryKey: item.position.HistoryKey}
		// the price an exit would have had once the answer was there, and what was still held then; a position closed
		// meanwhile has neither
		row.Quote, row.Held = r.fresh(item.position.HistoryKey)
		switch {
		case !v.Allow:
		case v.StopPrice != 0:
			row.Act = advice.EffectStopMoved
		case v.Ratio >= 1:
			row.Act, row.Ratio = advice.EffectExited, 1
		default:
			row.Act, row.Ratio = advice.EffectReduced, v.Ratio
		}
	}
	ctx, cancel := context.WithTimeout(r.s.ctx, adviceStoreWait)
	defer cancel()
	if err := r.s.store.AddOutcomes(ctx, []advice.Outcome{row}, nil); err != nil {
		r.skip(rec.Kind, reviewSkipStore)
		log.Warn("ai_advice.review: cannot record what a review would have done", zap.String("id", rec.ID), zap.Error(err))
	}
}

// poke asks the watcher of the positions to look; the scheduler calls it, and it does not wait.
func (r *adviceReviewer) poke() {
	select {
	case r.ticks <- struct{}{}:
	default:
	}
}

func (r *adviceReviewer) watch() {
	for {
		select {
		case <-r.s.ctx.Done():
			return
		case <-r.ticks:
			r.tick()
		}
	}
}

// positions reads the open lots of the account; false when they cannot be read.
func (r *adviceReviewer) positions() ([]orders.AdvicePosition, bool) {
	manager, ok := biz.GetOdMgr(r.s.rt.Trading, r.s.account).(interface {
		AdvicePositions(context.Context) ([]orders.AdvicePosition, error)
	})
	if !ok {
		return nil, false
	}
	ctx, cancel := context.WithTimeout(r.s.ctx, adviceReadWait)
	defer cancel()
	out, err := manager.AdvicePositions(ctx)
	if err != nil && r.s.ctx.Err() == nil {
		log.Warn("ai_advice.review: cannot read the positions", zap.Error(err))
	}
	return out, err == nil
}

// fresh reads the exit price of an open position and the share of it still held, zeros when it is not open any more.
func (r *adviceReviewer) fresh(historyKey string) (quote, held float64) {
	open, _ := r.positions()
	for _, p := range open {
		if p.HistoryKey == historyKey {
			return p.ExitQuote, float64(p.HeldSteps) / float64(p.EnteredSteps)
		}
	}
	return 0, 0
}

// correctClock forgets the times taken under a clock that ran ahead, which would hold position reviews back until the
// clock had caught up with them.
func (r *adviceReviewer) correctClock(nowMS int64) {
	if nowMS+advice.MaxClockLeadMS < r.lastTick {
		clear(r.lots)
		r.started = nowMS
		r.mu.Lock()
		clear(r.rates)
		r.budgetUntil, r.restUntil = 0, 0
		r.mu.Unlock()
	}
	r.lastTick = nowMS
}

// tick queues the positions that are due: at every exits_every after their entry, and once when they move against the
// entry.
func (r *adviceReviewer) tick() {
	defer r.recovered("look at the positions")
	open, ok := r.positions()
	if !ok {
		return
	}
	policies := r.s.reviewPolicies()
	now := r.s.clock()
	r.correctClock(now)
	alive := map[string]bool{}
	sameSide := map[reviewRateKey]int{}
	type due struct {
		p           orders.AdvicePosition
		policy, ins string
		tfMS        int64
	}
	var list []due
	for _, p := range open {
		alive[p.HistoryKey] = true
		at, ok := policies[reviewJob{p.Strategy, p.SID, p.TimeFrame}]
		if !ok || !r.applies(at.policy) {
			continue
		}
		sameSide[reviewRateKey{at.policy, at.instrument, advice.SideOf(p.Short)}]++
		if tfMS := reviewTFMS(p.TimeFrame); tfMS > 0 {
			list = append(list, due{p, at.policy, at.instrument, tfMS})
		}
	}
	for _, d := range list {
		p := d.p
		lot := r.lots[p.HistoryKey]
		if lot == nil {
			lot = &reviewLot{}
			if p.EntryMS <= r.started { // the slot that runs at start-up counts as done
				lot.slot = max(0, r.started-p.EntryMS) / r.exitsEvery.Milliseconds()
			}
			r.lots[p.HistoryKey] = lot
		}
		slot := max(0, now-p.EntryMS) / r.exitsEvery.Milliseconds()
		cadence := slot >= 1 && slot > lot.slot
		adverse := !lot.adverse && d.tfMS >= reviewMinTF.Milliseconds() && now-p.EntryMS >= d.tfMS && r.adverse(p, d.ins, d.policy, now)
		if !cadence && !adverse || lot.lastMS != 0 && now-lot.lastMS < reviewLotGap.Milliseconds() {
			continue
		}
		// due: whatever comes of it, this slot is not asked about again
		if cadence {
			lot.slot = slot
		}
		trigger := reviewTriggerCadence
		if adverse {
			lot.adverse, trigger = true, reviewTriggerAdverse
		}
		if d.tfMS < reviewMinTF.Milliseconds() {
			r.skip(advice.KindExit, reviewSkipTF)
			continue
		}
		if day := now - now%adviceDayMS; lot.day != day {
			lot.day, lot.today = day, 0
		}
		r.mu.Lock()
		r.eligible++
		if lot.today >= reviewLotPerDay {
			r.count(advice.KindExit, reviewSkipRate)
			r.mu.Unlock()
			continue
		}
		bar := now - now%d.tfMS
		entrySeq := 0
		for _, other := range open {
			if other.OrderID < p.OrderID && other.Symbol == p.Symbol && other.Strategy == p.Strategy && other.TimeFrame == p.TimeFrame &&
				other.Short == p.Short && other.EnterTag == p.EnterTag && other.EntryMS/d.tfMS == p.EntryMS/d.tfMS {
				entrySeq++
			}
		}
		item := reviewItem{trigger: trigger, entrySeq: entrySeq, position: p, policy: d.policy, ins: d.ins, barMS: bar,
			seq:      r.seq(reviewSeqKey{advice.KindExit, d.policy, d.ins, p.TimeFrame, bar, p.EnterTag, advice.SideOf(p.Short)}),
			sameSide: sameSide[reviewRateKey{d.policy, d.ins, advice.SideOf(p.Short)}],
			deadline: now + r.deadline.Milliseconds()}
		if r.apply != "" { // no later than the next bar, at which it is applied, as in a replay
			item.deadline = min(item.deadline, bar+d.tfMS)
		}
		select {
		case r.queue <- item:
			lot.lastMS = now
			lot.today++
		default:
			r.count(advice.KindExit, reviewSkipQueue)
		}
		r.mu.Unlock()
	}
	maps.DeleteFunc(r.lots, func(key string, _ *reviewLot) bool { return !alive[key] })
}

func (r *adviceReviewer) status(ctx context.Context, nowMS int64) *AdviceReviewStatus {
	out := &AdviceReviewStatus{Entries: r.cfg.Entries, Positions: r.exitsEvery > 0,
		Limits: AdviceLimits{CallsPerDay: r.budget.CallsPerDay, TokensPerDay: r.budget.TokensPerDay, USDPerDay: r.budget.USDPerDay}}
	dayStart := nowMS - nowMS%adviceDayMS
	usage, err := r.s.store.ClassUsage(ctx, advice.BudgetReview, r.s.identity, dayStart)
	shared, sharedErr := r.s.store.ClassUsage(ctx, advice.BudgetReview, "", dayStart)
	out.Usage, out.SharedUsage, out.UsageKnown = usage, shared, err == nil && sharedErr == nil
	out.Breaker, out.BreakerUntilMS = r.resting(nowMS)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sweep(nowMS)
	out.Eligible, out.Asked, out.OK, out.Failed = r.eligible, r.asked, r.ok, r.failed
	out.Skipped, out.SkippedByKind, out.LastError = map[string]int64{}, map[string]map[string]int64{}, r.lastError
	for kind, reasons := range r.skipped {
		out.SkippedByKind[string(kind)] = maps.Clone(reasons)
		for reason, n := range reasons {
			out.Skipped[reason] += n
		}
	}
	r.appliedCounts(out)
	return out
}
