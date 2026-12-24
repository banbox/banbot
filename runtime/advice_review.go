package runtime

import (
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
// and open positions from time to time. It applies nothing: it holds no way to change an order, returns nothing to the
// gate, and every record and outcome it stores is hypothetical whatever the mode of the postures. It has a budget, a
// breaker and an engine of its own. The trading goroutine only leaves a copy of an entry and queues it; model calls,
// snapshots and store writes happen on the goroutines of the reviewer.

const (
	reviewWorkers    = 2
	reviewQueue      = 64
	reviewNamed      = 256 // entries the gate has named that have not become an order yet
	reviewNamedKeep  = time.Minute
	reviewMinTF      = 5 * time.Minute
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
)

// Triggers of a review.
const (
	reviewTriggerEntry   = "entry"
	reviewTriggerCadence = "cadence"
	reviewTriggerAdverse = "adverse"
)

// AdviceReviewStatus is what the reviewer of single orders reports since the start of the run. Everything it records
// is hypothetical.
type AdviceReviewStatus struct {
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
	// Skipped counts what was not reviewed by reason.
	Skipped   map[string]int64 `json:"skipped"`
	LastError string           `json:"last_error"`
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
	ratio                              float64 // of the posture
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
	started    int64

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
	skipped     map[string]int64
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
	r := &adviceReviewer{s: s, cfg: review, applies: cfg.AIAdvice.AppliesTo, deadline: deadline, exitsEvery: exitsEvery, started: s.clock(),
		budget: advice.Budget{CallsPerDay: limits.CallsPerDay, TokensPerDay: limits.TokensPerDay, USDPerDay: limits.USDPerDay},
		queue:  make(chan reviewItem, reviewQueue), ticks: make(chan struct{}, 1), lots: map[string]*reviewLot{},
		named: map[string]reviewEntry{}, seqs: map[reviewSeqKey]int{}, rates: map[reviewRateKey]int64{}, skipped: map[string]int64{},
		prompts: map[advice.Kind]advice.Prompt{}}
	for _, kind := range []advice.Kind{advice.KindEntry, advice.KindExit} {
		prompt, ok := advice.PromptFor(kind)
		if !ok {
			return nil, fmt.Errorf("ai_advice: the %s prompt is missing", kind)
		}
		r.prompts[kind] = prompt
	}
	model, err := cfg.GetLLMModel(cfg.AIAdvice.Model)
	if err != nil {
		return nil, fmt.Errorf("ai_advice.model: %w", err)
	}
	if backend == nil {
		caller, err := llm.NewStructuredCaller(model)
		if err != nil {
			return nil, fmt.Errorf("ai_advice.model: %w", err)
		}
		backend = adviceModel{caller, model, reviewSchemaName}
	}
	// an engine of its own, in shadow mode whatever the mode of the postures: nothing it records is ever applied
	o := advice.Options{Backend: backend, Store: s.store, Mode: advice.ModeShadow, Identity: s.identity, ModelEntry: cfg.AIAdvice.Model,
		Budget: r.budget, PostureTTL: s.ttl, Secrets: []string{model.APIKey}, Clock: func() time.Time { return time.UnixMilli(s.clock()) }}
	if model.PriceIn != nil && model.PriceOut != nil {
		o.PriceInUSD, o.PriceOutUSD = *model.PriceIn, *model.PriceOut
	}
	if r.engine, err = advice.NewEngine(s.ctx, o); err != nil {
		return nil, fmt.Errorf("ai_advice.review: %w", err)
	}
	for range reviewWorkers {
		s.spawn("runtime.advice review", r.work)
	}
	if r.exitsEvery > 0 {
		s.spawn("runtime.advice review positions", r.watch)
	}
	return r, nil
}

func (r *adviceReviewer) skip(reason string) {
	r.mu.Lock()
	r.skipped[reason]++
	r.mu.Unlock()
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

// name keeps a copy of a new entry until it has an order. It runs on the trading goroutine: memory only.
func (r *adviceReviewer) name(id string, ask engine.AdviceAsk, req *strat.EnterReq, gate strat.AdviceGate) {
	if !r.cfg.Entries || id == "" || req == nil || !r.applies(ask.Policy) {
		return
	}
	defer r.recovered("note an entry")
	e := reviewEntry{policy: ask.Policy, instrument: ask.Instrument, timeframe: ask.TimeFrame, tag: req.Tag, barMS: ask.BarMS, atMS: ask.NowMS,
		short: ask.Short, price: ask.Price, stop: ask.StopPrice, hasStop: ask.HasStop, orderType: req.OrderType, limit: req.Limit,
		trigger: req.Stop, takeProfit: req.TakeProfit, callback: req.CallbackPct, amount: req.Amount, legalCost: req.LegalCost, ratio: gate.Ratio}
	tf := time.Duration(reviewTFMS(ask.TimeFrame)) * time.Millisecond
	switch {
	case gate.Act == strat.AdviceBlock:
		e.skip = reviewSkipBlocked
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
		maps.DeleteFunc(r.named, func(_ string, old reviewEntry) bool { return ask.NowMS-old.atMS >= reviewNamedKeep.Milliseconds() })
		if len(r.named) >= reviewNamed {
			r.skipped[reviewSkipQueue]++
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
		r.skipped[e.skip]++
		return
	}
	r.eligible++
	tfMS := adviceTFMS(e.timeframe)
	key := reviewRateKey{e.policy, e.instrument, advice.SideOf(e.short)}
	if last, ok := r.rates[key]; ok && now >= last && now-last < max(tfMS, reviewEntryGap.Milliseconds()) {
		r.skipped[reviewSkipRate]++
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
		r.skipped[reviewSkipQueue]++
	}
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
		if r.budgetUntil < dayStart+adviceDayMS {
			r.budgetUntil = dayStart + adviceDayMS
			log.Warn("ai_advice.review: the budget of the day is used up, not reviewing until tomorrow")
		}
		r.mu.Unlock()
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
	defer r.recovered("review")
	ctx := r.s.ctx
	now := r.s.clock()
	if now >= item.deadline {
		r.skip(reviewSkipDeadline)
		return
	}
	if why, _ := r.resting(now); why != "" {
		r.skip(reviewSkipBreaker)
		return
	}
	if !r.yield(item.deadline) {
		if ctx.Err() == nil {
			r.skip(reviewSkipDeadline)
		}
		return
	}
	position := item.trigger != reviewTriggerEntry
	limit, why := r.allowance(ctx, r.s.clock(), position)
	if why != "" {
		r.skip(why)
		return
	}
	kind, q := advice.KindEntry, question{}
	var err error
	if position {
		kind = advice.KindExit
		q, err = r.s.positionQuestion(ctx, item)
	} else {
		q, err = r.s.entryQuestion(ctx, item)
	}
	if err != nil {
		if ctx.Err() == nil {
			r.skip(reviewSkipData)
		}
		return
	}
	rec, v := r.engine.AskWithin(ctx, q.point, r.prompts[kind], q.snapshot, q.bounds, time.UnixMilli(item.deadline), limit)
	switch rec.Status {
	case advice.StatusOK:
	case advice.StatusOverBudget:
		r.skip(reviewSkipBudget)
		return
	case advice.StatusExpired:
		r.skip(reviewSkipDeadline)
		return
	case advice.StatusAbandoned:
		return
	default:
		r.failure(string(rec.Status))
		return
	}
	r.mu.Lock()
	r.asked++
	r.ok++
	r.failures, r.rest, r.restUntil, r.lastError = 0, 0, 0, ""
	r.mu.Unlock()
	r.record(item, rec, v, q.bounds)
}

func (r *adviceReviewer) failure(code string) {
	if r.s.ctx.Err() != nil {
		return
	}
	now := r.s.clock()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.asked++
	r.failed++
	r.failures++
	r.lastError = code
	if r.failures >= reviewFailures && now >= r.restUntil {
		r.rest = min(max(2*r.rest, reviewRestMin), reviewRestMax)
		r.restUntil = now + r.rest.Milliseconds()
		log.Warn("ai_advice.review: questions keep failing, resting", zap.String("cause", code), zap.Duration("for", r.rest))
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
		row.Held = float64(item.position.HeldSteps) / float64(item.position.EnteredSteps)
		// the price an exit would have had once the answer was there; a position closed meanwhile has none
		row.Quote = r.quoteOf(item.position.HistoryKey)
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
		r.skip(reviewSkipStore)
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

func (r *adviceReviewer) quoteOf(historyKey string) float64 {
	open, _ := r.positions()
	for _, p := range open {
		if p.HistoryKey == historyKey {
			return p.ExitQuote
		}
	}
	return 0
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
			r.skip(reviewSkipTF)
			continue
		}
		if day := now - now%adviceDayMS; lot.day != day {
			lot.day, lot.today = day, 0
		}
		r.mu.Lock()
		r.eligible++
		if lot.today >= reviewLotPerDay {
			r.skipped[reviewSkipRate]++
			r.mu.Unlock()
			continue
		}
		bar := now - now%d.tfMS
		item := reviewItem{trigger: trigger, position: p, policy: d.policy, ins: d.ins, barMS: bar,
			seq:      r.seq(reviewSeqKey{advice.KindExit, d.policy, d.ins, p.TimeFrame, bar, p.EnterTag, advice.SideOf(p.Short)}),
			sameSide: sameSide[reviewRateKey{d.policy, d.ins, advice.SideOf(p.Short)}],
			deadline: now + r.deadline.Milliseconds()}
		select {
		case r.queue <- item:
			lot.lastMS = now
			lot.today++
		default:
			r.skipped[reviewSkipQueue]++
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
	out.Eligible, out.Asked, out.OK, out.Failed = r.eligible, r.asked, r.ok, r.failed
	out.Skipped, out.LastError = maps.Clone(r.skipped), r.lastError
	return out
}
