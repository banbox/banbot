package strat

import (
	"cmp"
	"encoding/binary"
	"math"
	"slices"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	ta "github.com/banbox/banta"
	"github.com/banbox/banta/tav"
	"go.uber.org/zap"
)

const (
	// DefaultBatchRebalanceTag is the default entry/exit tag used by RebalanceBatchWeights.
	DefaultBatchRebalanceTag = "rebalance"
	// DefaultBatchDriftThreshold is the default no-trade weight drift buffer (2% of AccountEquity).
	DefaultBatchDriftThreshold = 0.02
	// DefaultBatchATRPeriod is the default NATR lookback period used by InverseVolWeights.
	DefaultBatchATRPeriod = 14

	rebalanceWeightZeroEps = 1e-12
	rebalanceCostTieEps    = 1e-9
)

// BatchRebalanceActionKind classifies a single execution step emitted by RebalanceBatchWeights.
type BatchRebalanceActionKind string

const (
	RebalanceActionClose   BatchRebalanceActionKind = "close"
	RebalanceActionReduce  BatchRebalanceActionKind = "reduce"
	RebalanceActionOpen    BatchRebalanceActionKind = "open"
	RebalanceActionScaleIn BatchRebalanceActionKind = "scale_in"
)

// BatchRebalanceOpts configures cross-symbol target-weight portfolio rebalancing inside OnBatchJobs.
type BatchRebalanceOpts struct {
	// Tag is used as both ExitReq.Tag and EnterReq.Tag (default "rebalance").
	Tag string
	// DriftThreshold is the no-trade buffer on notional weight difference |target - cur| when
	// curWeight and targetWeight have the same non-zero sign (default 0.02; set < 0 to disable).
	DriftThreshold float64
	// MaxGrossExposure caps total absolute target weight Σ|w|. When > 0 and Σ|w| > MaxGrossExposure,
	// all target weights are scaled down proportionally so Σ|w| == MaxGrossExposure.
	MaxGrossExposure float64
	// StopLossRate attaches a per-symbol protective stop-loss distance (enterPrice * StopLossRate)
	// to newly opened / scaled-in orders (e.g. 0.05 = 5% adverse price move).
	StopLossRate float64
	// TakeProfitRate attaches a per-symbol protective take-profit distance (enterPrice * TakeProfitRate)
	// to newly opened / scaled-in orders (e.g. 0.10 = 10% favorable price move).
	TakeProfitRate float64
	// CallbackPct attaches an exchange/simulated trailing stop callback percentage in [0.1, 10].
	CallbackPct float64
	// Leverage overrides per-order leverage on newly opened / scaled-in orders when > 0.
	Leverage float64
	// MinCost skips adjustments smaller than this amount in the account base currency (counted in
	// SkippedDustCount). 0 leaves dust to the rule set (below_lot / below_min_notional rejections).
	MinCost float64
}

// BatchRebalanceAction records one order action issued during RebalanceBatchWeights in execution order.
type BatchRebalanceAction struct {
	Symbol       string
	Kind         BatchRebalanceActionKind
	Short        bool
	PrevWeight   float64
	TargetWeight float64
	DeltaWeight  float64
	ExitRate     float64
	LegalCost    float64
	Err          *errs.Error
}

// BatchRebalanceResult summarizes a RebalanceBatchWeights invocation.
type BatchRebalanceResult struct {
	Equity                 float64
	RawGrossExposure       float64
	EffectiveGrossExposure float64
	ScaleFactor            float64
	ClosedCount            int
	ReducedCount           int
	ReversedCount          int
	OpenedCount            int
	ScaledInCount          int
	SkippedDriftCount      int
	SkippedDustCount       int
	ErrorCount             int
	Actions                []BatchRebalanceAction
}

type pendingBatchOpen struct {
	job          *StratJob
	symbol       string
	short        bool
	scaleIn      bool
	prevWeight   float64
	targetWeight float64
	deltaWeight  float64
	legalCost    float64
	priority     uint64
}

// RebalanceBatchWeights reconciles open positions across jobs in OnBatchJobs toward targetWeights
// (symbol -> signed notional fraction of AccountEquity: >0 long, <0 short, 0 or absent flat).
//
// Execution runs strictly in two passes:
//  1. Pass 1 closes flat targets, closes opposite-direction legs on reversals, and partially closes
//     overweight same-direction legs where |target| < |cur| - DriftThreshold, freeing margin first.
//  2. Pass 2 opens new legs and scales into underweight legs (|target| > |cur| + DriftThreshold)
//     in descending LegalCost order (tie-broken by neutral BarPriority then symbol), silently
//     leaving dust orders to the rule set (below_lot / below_min_notional rejections).
func RebalanceBatchWeights(jobs []*StratJob, targetWeights map[int32]float64, opts BatchRebalanceOpts) BatchRebalanceResult {
	rb := rebalancer{opts: opts, tag: opts.Tag, drift: normalizeRebalanceDrift(opts.DriftThreshold)}
	if rb.tag == "" {
		rb.tag = DefaultBatchRebalanceTag
	}
	rawGross := rebalanceRawGross(targetWeights)
	rb.scale = 1.0
	if isFinitePositive(opts.MaxGrossExposure) && rawGross > opts.MaxGrossExposure {
		rb.scale = opts.MaxGrossExposure / rawGross
	}
	rb.res = BatchRebalanceResult{
		RawGrossExposure:       rawGross,
		EffectiveGrossExposure: rawGross * rb.scale,
		ScaleFactor:            rb.scale,
	}
	if len(jobs) == 0 {
		return rb.res
	}
	equity, warm, stale := rebalanceEquity(jobs)
	if warm {
		return rb.res
	}
	if stale != nil {
		rb.closeOnStaleEquity(stale, jobs, targetWeights)
		return rb.res
	}
	rb.res.Equity = equity
	if !isFinitePositive(equity) {
		return rb.res
	}
	rb.equity = equity
	rb.barMS, rb.seed, rb.symbolOrder = batchJobsBarMSAndSeed(jobs)

	// Pass 1: full closes, opposite-side reversal closes, and same-side partial reductions.
	seen := make(map[int32]struct{}, len(jobs))
	for _, job := range jobs {
		if job == nil || job.Ins == nil || job.Ins.Symbol == "" || job.IsWarmUp() {
			continue
		}
		if _, dup := seen[job.Ins.ID]; dup {
			continue
		}
		seen[job.Ins.ID] = struct{}{}
		rb.pass1(job, rb.targetWeight(targetWeights, job.Ins.ID))
	}
	rb.pass2()
	return rb.res
}

// rebalancer carries the state shared by the two RebalanceBatchWeights passes.
type rebalancer struct {
	opts   BatchRebalanceOpts
	tag    string
	drift  float64
	scale  float64
	equity float64
	barMS  int64
	seed   uint64
	// symbolOrder: bt_bar_order symbol, no hash priority (ties fall to the symbol)
	symbolOrder bool
	res         BatchRebalanceResult
	pending     []pendingBatchOpen
}

func normalizeRebalanceDrift(drift float64) float64 {
	if math.IsNaN(drift) || math.IsInf(drift, 0) || drift == 0 {
		return DefaultBatchDriftThreshold
	} else if drift < 0 {
		return 0
	}
	return drift
}

func rebalanceRawGross(targetWeights map[int32]float64) float64 {
	rawGross := 0.0
	for _, w := range targetWeights {
		if !math.IsNaN(w) && !math.IsInf(w, 0) && math.Abs(w) > rebalanceWeightZeroEps {
			rawGross += math.Abs(w)
		}
	}
	return rawGross
}

// rebalanceEquity returns the equity of the first valid job; warm reports a warm-up job that stops the rebalance,
// stale the job whose account cannot be valued from current prices.
func rebalanceEquity(jobs []*StratJob) (equity float64, warm bool, stale *StratJob) {
	for _, job := range jobs {
		if job != nil && job.Ins != nil && job.Ins.Symbol != "" {
			if job.IsWarmUp() {
				return 0, true, nil
			}
			if job.Wallet().valueStale() {
				// a dust equity would read every holding as overweight and close it
				return 0, false, job
			}
			return job.Wallet().Equity(), false, nil
		}
	}
	return 0, false, nil
}

// closeOnStaleEquity runs the exits that need position quantities only: flat targets and legs opposite to the
// target. Reductions to a weight, scale-ins and new entries need the equity and wait for current prices.
func (rb *rebalancer) closeOnStaleEquity(job *StratJob, jobs []*StratJob, targetWeights map[int32]float64) {
	skipped := 0
	seen := make(map[int32]struct{}, len(jobs))
	for _, j := range jobs {
		if j == nil || j.Ins == nil || j.Ins.Symbol == "" || j.IsWarmUp() {
			continue
		}
		if _, dup := seen[j.Ins.ID]; dup {
			continue
		}
		seen[j.Ins.ID] = struct{}{}
		targetW := rb.targetWeight(targetWeights, j.Ins.ID)
		hasLong := len(j.Orders().List(core.OdDirtLong)) > 0
		hasShort := len(j.Orders().List(core.OdDirtShort)) > 0
		if targetW == 0 {
			if hasLong || hasShort {
				rb.closeAll(j, !hasLong, 0)
			}
			continue
		}
		wantShort := targetW < 0
		hasSame, hasOpp, side := hasLong, hasShort, 1.0
		if wantShort {
			hasSame, hasOpp, side = hasShort, hasLong, -1.0
		}
		if hasOpp {
			rb.closeOpposite(j, wantShort, side, 0, targetW, !hasSame)
		}
		skipped++
	}
	job.rtCore().Log().Warn("rebalance: the account cannot be valued from current prices; only closes were run, "+
		"sizing to target weights is skipped", zap.Int("skippedTargets", skipped), zap.Int("closes", rb.res.ClosedCount))
}

// targetWeight is the scaled target weight of one instrument, 0 when absent, non-finite or negligible.
func (rb *rebalancer) targetWeight(targetWeights map[int32]float64, sid int32) float64 {
	targetW := 0.0
	if w, ok := targetWeights[sid]; ok && !math.IsNaN(w) && !math.IsInf(w, 0) {
		targetW = w * rb.scale
	}
	if math.Abs(targetW) <= rebalanceWeightZeroEps {
		targetW = 0
	}
	return targetW
}

// pass1 reconciles one job: flat targets close everything, otherwise the opposite leg is closed and the
// same-side leg is reduced, queued for scale-in, or opened in pass 2.
func (rb *rebalancer) pass1(job *StratJob, targetW float64) {
	sym := job.Ins.Symbol
	longOrders := job.Orders().List(core.OdDirtLong)
	shortOrders := job.Orders().List(core.OdDirtShort)
	hasLong := len(longOrders) > 0
	hasShort := len(shortOrders) > 0
	longWeight := calcJobOrdersNotional(job, longOrders, false) / rb.equity
	shortWeight := calcJobOrdersNotional(job, shortOrders, true) / rb.equity
	netPrevWeight := longWeight - shortWeight

	if targetW == 0 {
		if hasLong || hasShort {
			rb.closeAll(job, shortWeight > longWeight, netPrevWeight)
		}
		return
	}
	wantShort := targetW < 0
	var prio uint64
	if rb.barMS > 0 && !rb.symbolOrder {
		prio = BarPriority(rb.barMS, sym, rb.seed)
	}
	// signed weights of the target-side and opposite legs: long > 0, short < 0
	side, sameWeight, oppWeight, hasSame, hasOpp := 1.0, longWeight, shortWeight, hasLong, hasShort
	if wantShort {
		side, sameWeight, oppWeight, hasSame, hasOpp = -1.0, shortWeight, longWeight, hasShort, hasLong
	}
	if hasOpp {
		rb.closeOpposite(job, wantShort, side, oppWeight, targetW, !hasSame)
	}
	absTarget := math.Abs(targetW)
	if !hasSame || sameWeight <= rebalanceWeightZeroEps {
		rb.pending = append(rb.pending, pendingBatchOpen{
			job:          job,
			symbol:       sym,
			short:        wantShort,
			prevWeight:   netPrevWeight,
			targetWeight: targetW,
			deltaWeight:  absTarget,
			legalCost:    rb.equity * absTarget,
			priority:     prio,
		})
		return
	}
	diff := absTarget - sameWeight
	if math.Abs(diff) < rb.drift || math.Abs(diff) <= rebalanceWeightZeroEps {
		rb.res.SkippedDriftCount++
		return
	}
	if diff < 0 {
		rb.reduce(job, wantShort, side, sameWeight, targetW, diff)
		return
	}
	rb.pending = append(rb.pending, pendingBatchOpen{
		job:          job,
		symbol:       sym,
		short:        wantShort,
		scaleIn:      true,
		prevWeight:   side * sameWeight,
		targetWeight: targetW,
		deltaWeight:  diff,
		legalCost:    rb.equity * diff,
		priority:     prio,
	})
}

// closeAll closes both legs of a job whose target is flat.
func (rb *rebalancer) closeAll(job *StratJob, short bool, netPrevWeight float64) {
	err := job.submitExit(&ExitReq{Tag: rb.tag, Dirt: core.OdDirtBoth})
	if err != nil {
		rb.res.ErrorCount++
	} else {
		rb.res.ClosedCount++
	}
	rb.res.Actions = append(rb.res.Actions, BatchRebalanceAction{
		Symbol:       job.Ins.Symbol,
		Kind:         RebalanceActionClose,
		Short:        short,
		PrevWeight:   netPrevWeight,
		TargetWeight: 0,
		DeltaWeight:  -netPrevWeight,
		ExitRate:     1,
		Err:          err,
	})
}

// closeOpposite closes the leg opposite to the target side (a reversal when no same-side leg exists).
// side is the target side sign (+1 long, -1 short); the closed leg carries the opposite sign.
func (rb *rebalancer) closeOpposite(job *StratJob, wantShort bool, side, oppWeight, targetW float64, reversal bool) {
	dirt := core.OdDirtShort
	if wantShort {
		dirt = core.OdDirtLong
	}
	err := job.submitExit(&ExitReq{Tag: rb.tag, Dirt: dirt})
	if err != nil {
		rb.res.ErrorCount++
	} else {
		rb.res.ClosedCount++
		if reversal {
			rb.res.ReversedCount++
		}
	}
	rb.res.Actions = append(rb.res.Actions, BatchRebalanceAction{
		Symbol:       job.Ins.Symbol,
		Kind:         RebalanceActionClose,
		Short:        !wantShort,
		PrevWeight:   -side * oppWeight,
		TargetWeight: targetW,
		DeltaWeight:  side * oppWeight,
		ExitRate:     1,
		Err:          err,
	})
}

// reduce partially closes an overweight same-side leg; diff is the negative |target| - |cur| distance.
func (rb *rebalancer) reduce(job *StratJob, wantShort bool, side, sameWeight, targetW, diff float64) {
	dirt := core.OdDirtLong
	if wantShort {
		dirt = core.OdDirtShort
	}
	exitRate := clampExitRate((-diff) / sameWeight)
	err := job.submitExit(&ExitReq{Tag: rb.tag, Dirt: dirt, ExitRate: exitRate})
	if err != nil {
		rb.res.ErrorCount++
	} else {
		rb.res.ReducedCount++
	}
	rb.res.Actions = append(rb.res.Actions, BatchRebalanceAction{
		Symbol:       job.Ins.Symbol,
		Kind:         RebalanceActionReduce,
		Short:        wantShort,
		PrevWeight:   side * sameWeight,
		TargetWeight: targetW,
		DeltaWeight:  side * diff,
		ExitRate:     exitRate,
		Err:          err,
	})
}

// pass2 sorts pending entries by LegalCost descending (ties: neutral BarPriority, then symbol) and opens them.
func (rb *rebalancer) pass2() {
	barMS := rb.barMS
	slices.SortFunc(rb.pending, func(a, b pendingBatchOpen) int {
		if math.Abs(a.legalCost-b.legalCost) > rebalanceCostTieEps {
			return cmp.Compare(b.legalCost, a.legalCost)
		}
		if barMS > 0 && a.priority != b.priority {
			return cmp.Compare(a.priority, b.priority)
		}
		if c := cmp.Compare(a.symbol, b.symbol); c != 0 {
			return c
		}
		return cmp.Compare(a.job.Ins.ID, b.job.Ins.ID)
	})
	for _, item := range rb.pending {
		if !isFinitePositive(item.legalCost) || item.legalCost < rb.opts.MinCost {
			rb.res.SkippedDustCount++
			continue
		}
		rb.open(item)
	}
}

func (rb *rebalancer) open(item pendingBatchOpen) {
	req := buildRebalanceEnterReq(item.job, rb.tag, item.short, item.legalCost, rb.opts)
	err := item.job.submitEnter(req)
	kind := RebalanceActionOpen
	if item.scaleIn {
		kind = RebalanceActionScaleIn
	}
	if err != nil {
		rb.res.ErrorCount++
	} else if item.scaleIn {
		rb.res.ScaledInCount++
	} else {
		rb.res.OpenedCount++
	}
	signedDelta := item.deltaWeight
	if item.short {
		signedDelta = -item.deltaWeight
	}
	rb.res.Actions = append(rb.res.Actions, BatchRebalanceAction{
		Symbol:       item.symbol,
		Kind:         kind,
		Short:        item.short,
		PrevWeight:   item.prevWeight,
		TargetWeight: item.targetWeight,
		DeltaWeight:  signedDelta,
		LegalCost:    item.legalCost,
		Err:          err,
	})
}

// InverseVolWeights computes cross-sectional risk-parity target weights from directional/strength
// signals (e.g. +1/-1/0) scaled by 1 / ta.NATR(atrPeriod), normalized so Σ|w| == targetGross.
//
// It evaluates ta.NATR unconditionally across every job in jobs on each call so incremental banta
// series caches stay aligned even when a symbol's signal is 0 on intermediate bars.
func InverseVolWeights(jobs []*StratJob, signals map[int32]float64, atrPeriod int, targetGross float64) map[int32]float64 {
	weights := make(map[int32]float64)
	if len(jobs) == 0 {
		return weights
	}
	if atrPeriod <= 0 {
		atrPeriod = DefaultBatchATRPeriod
	}

	type rawCandidate struct {
		symbol string
		sid    int32
		raw    float64
	}
	seen := make(map[int32]struct{}, len(jobs))
	candidates := make([]rawCandidate, 0, len(jobs))

	for _, job := range jobs {
		if job == nil || job.Ins == nil || job.Ins.Symbol == "" || job.Env == nil {
			continue
		}
		sym, sid := job.Ins.Symbol, job.Ins.ID
		if _, dup := seen[sid]; dup {
			continue
		}
		seen[sid] = struct{}{}
		if job.Env.High == nil || job.Env.Low == nil || job.Env.Close == nil {
			continue
		}
		// Unconditional indicator evaluation preserves banta incremental RMA cache alignment.
		natr := jobCurrentNATR(job.Env, atrPeriod)
		if len(signals) == 0 || !isFinitePositive(targetGross) {
			continue
		}
		sig, ok := signals[sid]
		if !ok || sig == 0 || math.IsNaN(sig) || math.IsInf(sig, 0) {
			continue
		}
		if !isFinitePositive(natr) {
			continue
		}
		raw := sig / natr
		if math.IsNaN(raw) || math.IsInf(raw, 0) || raw == 0 {
			continue
		}
		candidates = append(candidates, rawCandidate{symbol: sym, sid: sid, raw: raw})
	}

	if len(candidates) == 0 || !isFinitePositive(targetGross) {
		return weights
	}

	slices.SortFunc(candidates, func(a, b rawCandidate) int {
		if c := cmp.Compare(a.symbol, b.symbol); c != 0 {
			return c
		}
		return cmp.Compare(a.sid, b.sid)
	})
	sumAbs := 0.0
	for _, c := range candidates {
		sumAbs += math.Abs(c.raw)
	}
	if !isFinitePositive(sumAbs) {
		return weights
	}
	norm := targetGross / sumAbs
	for _, c := range candidates {
		w := c.raw * norm
		if !math.IsNaN(w) && !math.IsInf(w, 0) && w != 0 {
			weights[c.sid] = w
		}
	}
	return weights
}

func jobCurrentNATR(env *ta.BarEnv, atrPeriod int) float64 {
	if env == nil || env.High == nil || env.Low == nil || env.Close == nil {
		return math.NaN()
	}
	natr := ta.NATR(env.High, env.Low, env.Close, atrPeriod).Get(0)
	if !math.IsNaN(natr) {
		return natr
	}
	// If BarEnv already holds pre-warmed OHLC history (e.g. first post-warmup OnBatchJobs call
	// or newly rotated symbol via SubWarmPairs where ta.NATR was not evaluated inside OnData),
	// compute Wilder NATR directly over the historical tail while ta.NATR warms up in parallel.
	nh, nl, nc := len(env.High.Data), len(env.Low.Data), len(env.Close.Data)
	n := min(nh, nl, nc)
	if n <= atrPeriod {
		return math.NaN()
	}
	window := max(atrPeriod*10, 128)
	if window > n {
		window = n
	}
	vals := tav.NATR(env.High.Data[nh-window:nh], env.Low.Data[nl-window:nl], env.Close.Data[nc-window:nc], atrPeriod)
	if len(vals) == 0 {
		return math.NaN()
	}
	return vals[len(vals)-1]
}

func batchJobsBarMSAndSeed(jobs []*StratJob) (int64, uint64, bool) {
	var barMS int64
	var seed uint64
	var symbolOrder bool
	var resolvedSeed bool
	for _, job := range jobs {
		if job == nil {
			continue
		}
		if job.Env != nil {
			if job.Env.TimeStop > barMS {
				barMS = job.Env.TimeStop
			} else if job.Env.TimeStart > barMS {
				barMS = job.Env.TimeStart
			}
		}
		if last := (JobEngine{job}).LastBarEndMS(); last > barMS {
			barMS = last
		}
		if !resolvedSeed && job.Strat != nil {
			if cfg := job.Strat.runtimeConfigFor(job); cfg != nil {
				seed, symbolOrder = cfg.BTBarOrderSeed, cfg.BarOrderSymbol()
				resolvedSeed = true
			}
		}
	}
	return barMS, seed, symbolOrder
}

func jobMarkPrice(job *StratJob) float64 {
	if job == nil {
		return 0
	}
	if !job.IsWarmUp() && job.Ins != nil && job.Ins.Symbol != "" {
		if job.runtime().Prices != nil {
			if px := job.currentPrice(""); isFinitePositive(px) {
				return px
			}
		}
	}
	if job.Env != nil && job.Env.Close != nil && job.Env.Close.Len() > 0 && (job.IsWarmUp() || job.barCloseUsable()) {
		if px := job.Env.Close.Get(0); isFinitePositive(px) {
			return px
		}
	}
	return 0
}

func jobEntryRefPrice(job *StratJob, short bool) float64 {
	if job == nil {
		return 0
	}
	odSide := banexg.OdSideBuy
	if short {
		odSide = banexg.OdSideSell
	}
	if !job.IsWarmUp() && job.Ins != nil && job.Ins.Symbol != "" {
		if job.runtime().Core != nil {
			if px := job.currentPrice(odSide); isFinitePositive(px) {
				return px
			}
		}
	}
	if job.Env != nil && job.Env.Close != nil && job.Env.Close.Len() > 0 && (job.IsWarmUp() || job.barCloseUsable()) {
		if px := job.Env.Close.Get(0); isFinitePositive(px) {
			return px
		}
	}
	return 0
}

func calcJobOrdersNotional(job *StratJob, orders []*ormo.InOutOrder, _ bool) float64 {
	if len(orders) == 0 {
		return 0
	}
	markPx := jobMarkPrice(job)
	total := 0.0
	for _, od := range orders {
		if od == nil || od.IOrder == nil || od.Status >= ormo.InOutStatusFullExit {
			continue
		}
		if od.Enter != nil && od.Enter.Filled > 0 {
			amt := od.HoldAmount()
			if amt <= core.AmtDust {
				continue
			}
			if isFinitePositive(markPx) {
				total += orderNotional(job, od, markPx, amt)
			} else if hc := od.HoldCost(); isFinitePositive(hc) {
				total += hc
			}
			continue
		}
		if isFinitePositive(od.QuoteCost) {
			total += od.QuoteCost
		} else if od.Enter != nil && isFinitePositive(od.Enter.Amount) {
			px := markPx
			if !isFinitePositive(px) && isFinitePositive(od.Enter.Price) {
				px = od.Enter.Price
			}
			if isFinitePositive(px) {
				total += orderNotional(job, od, px, od.Enter.Amount)
			}
		}
	}
	return total
}

// orderNotional is price x quantity x contract multiplier for linear and spot orders. An inverse order is worth
// face / price in its settlement coin, which the account bridge converts into the base currency of the equity it is
// compared with.
func orderNotional(job *StratJob, od *ormo.InOutOrder, price, qty float64) float64 {
	if l := od.Ledger(); l == nil || !l.Inverse {
		return od.Notional(price, qty)
	}
	if h := job.host(); h != nil && job.Ins != nil {
		if b := h.AccountBridge(); b != nil {
			if unit, ok := b.UnitValue(job.effectiveAccountKey(), job.Ins.ID, price, job.ev.factor); ok && unit > 0 {
				return unit * qty
			}
		}
	}
	return od.Notional(price, qty)
}

func clampExitRate(rate float64) float64 {
	if math.IsNaN(rate) || math.IsInf(rate, 0) || rate >= 1-1e-9 {
		return 1
	}
	if rate <= 0 {
		return core.AmtDust
	}
	return rate
}

func buildRebalanceEnterReq(job *StratJob, tag string, short bool, legalCost float64, opts BatchRebalanceOpts) *EnterReq {
	req := &EnterReq{
		Tag:       tag,
		Short:     short,
		LegalCost: legalCost,
	}
	if isFinitePositive(opts.Leverage) {
		req.Leverage = opts.Leverage
	}
	if isFinitePositive(opts.CallbackPct) {
		req.CallbackPct = opts.CallbackPct
	}
	refPrice := jobEntryRefPrice(job, short)
	if isFinitePositive(opts.StopLossRate) && isFinitePositive(refPrice) {
		slRate := opts.StopLossRate
		if !short && slRate >= 1 {
			slRate = 0.999
		}
		req.StopLossVal = refPrice * slRate
	}
	if isFinitePositive(opts.TakeProfitRate) && isFinitePositive(refPrice) {
		tpRate := opts.TakeProfitRate
		if short && tpRate >= 1 {
			tpRate = 0.999
		}
		req.TakeProfitVal = refPrice * tpRate
	}
	return req
}

// BarPriority returns the neutral, reproducible priority of a symbol within one bar time:
// 64-bit FNV-1a over (seed, barMS, symbol) with a final avalanche mix. Lower value runs first.
func BarPriority(barMS int64, symbol string, seed uint64) uint64 {
	const offset, prime = 14695981039346656037, 1099511628211
	h := uint64(offset)
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[:8], seed)
	binary.LittleEndian.PutUint64(buf[8:], uint64(barMS))
	for _, c := range buf {
		h ^= uint64(c)
		h *= prime
	}
	for i := 0; i < len(symbol); i++ {
		h ^= uint64(symbol[i])
		h *= prime
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return h
}
