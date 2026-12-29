package opt

import (
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat/engine"
	banutils "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// Codes of DistortionWarning.Code.
const (
	DistCoarseBarNoRefine   = "COARSE_BAR_NO_REFINE"
	DistAuxTFOrderDecision  = "AUX_TF_ORDER_DECISION"
	DistUPIMetricArtifact   = "UPI_METRIC_ARTIFACT"
	DistEquityDepleted      = "EQUITY_DEPLETED_NOT_LIQUIDATED"
	DistIntrabarLiquidation = "INTRABAR_LIQUIDATION"
	DistAdverseFallback     = "ADVERSE_FALLBACK_WHOLE_BAR"
	DistHighTurnoverLowEdge = "HIGH_TURNOVER_LOW_EDGE"
	DistCapacityVolume      = "CAPACITY_VOLUME_PARTICIPATION"
	DistZeroSlippage        = "ZERO_SLIPPAGE"
	DistRejectHeavy         = "REJECT_HEAVY"
	DistLeverageOverLimit   = "LEVERAGE_OVER_LIMIT"
	DistConcentration       = "CONCENTRATION"
	DistAuxOrderDropped     = "AUX_CALLBACK_ORDER_DROPPED"
	DistNegStopParam        = engine.WarnNegStopParam
	DistAdviceReplayPartial = "ADVICE_REPLAY_PARTIAL"
	DistAdviceReplayGaps    = "ADVICE_REPLAY_GAPS"
	DistAdviceBeforeCutoff  = "ADVICE_BEFORE_MODEL_CUTOFF"
	DistAdviceNotApplied    = "ADVICE_NOT_APPLIED"
	// proposals of the recording that the run did not apply, and questions the recording does not answer
	DistAdviceProposalsIgnored = "ADVICE_PROPOSALS_IGNORED"
	DistAdviceProposalMiss     = "ADVICE_PROPOSAL_MISS"
	DistAdviceProposalUnused   = "ADVICE_PROPOSAL_UNUSED"
	DistAdviceReviewDiverged   = "ADVICE_REVIEW_DIVERGED"
	DistNoData                 = "NO_DATA" // no candle was processed: there is no result
)

// Severity values of DistortionWarning.Severity.
const (
	SevHigh   = "high"
	SevMedium = "medium"
	SevLow    = "low"
)

// Thresholds of the distortion checks (documented in bandoc backtest guide, "Suspected distortion").
const (
	DistCoarseMinRatio        = 0.05    // COARSE_BAR_NO_REFINE: affected orders / filled orders at least this ...
	DistCoarseMinCount        = 3       // ... and at least this many orders (1-2 orders show no pattern)
	DistCoarseMinTFSecs       = 15 * 60 // main timeframe that counts as coarse on its own
	DistUPIRatio              = 20.0    // UPI_METRIC_ARTIFACT: upiDaily / upiIntrabar above this
	DistUPIInMarket           = 0.05    // ... or the in-market share below this with upiDaily above DistUPIMinDaily
	DistUPIMinDaily           = 200.0
	DistDepletedDrawdownPct   = 90.0  // EQUITY_DEPLETED_NOT_LIQUIDATED: intrabar drawdown at least this
	DistTurnoverMultiple      = 100.0 // HIGH_TURNOVER_LOW_EDGE: turnover / initial equity above this
	DistCostShareOfGross      = 0.8   // ... and costs at least this share of the gross profit (or above it)
	DistParticipationRate     = orders.ParticipationWarnRate
	DistZeroSlippageOrders    = 5000 // ZERO_SLIPPAGE: orders above this
	DistRejectShare           = 0.5  // REJECT_HEAVY: refused orders / filled orders above this
	DistConcentrationShare    = 0.6  // CONCENTRATION: top-3 orders or days share of the total profit above this
	DistConcentrationMaxOrder = 200  // ... with fewer orders than this
)

// DistortionWarning flags a result that may not survive a more faithful backtest. Detail carries the numbers behind
// it; Suggest, when present, names a configuration that removes the cause.
type DistortionWarning struct {
	Code      string            `json:"code"`
	Severity  string            `json:"severity"` // high | medium | low
	Message   string            `json:"message"`
	MessageZh string            `json:"messageZh"`
	Detail    map[string]any    `json:"detail"`
	Suggest   map[string]string `json:"suggest,omitempty"`
}

// DistOrder is the part of a finished order the checks read, in the base currency.
type DistOrder struct {
	EnterMS, ExitMS int64
	Profit          float64 // net profit (after fees)
	Notional        float64 // entry notional
	Fee             float64
	Leverage        float64
	Timeframe       string
}

// DistortionInput is everything DetectDistortions reads; it is a plain value so the checks are table-testable.
type DistortionInput struct {
	NoBars        bool // the run processed no candle
	Orders        []DistOrder
	Path          orders.PathStats
	HitSlTp       int // orders whose stop-loss and take-profit were both reachable in one bar
	RefineTF      bool
	MainTFSecs    int // finest timeframe the orders were decided on, 0 = unknown
	StartMS       int64
	EndMS         int64
	TotalInvest   float64
	UpiDaily      *float64
	UpiIntrabar   *float64
	MaxDDIntraPct float64
	Liquidated    bool
	IntrabarLiq   bool   // bt_liquidation_intrabar was on
	AdverseTF     string // bt_intrabar_adverse_tf in effect ("" = whole bar or the ruling is off)
	LiqReason     string
	SlippageBps   float64
	Leverage      float64 // configured leverage, 0 = unknown
	RejectCounts  map[string]int
	AdviceRefused map[string]int // the part of RejectCounts refused after advice had made the entry smaller
	ParamWarnings []engine.ParamWarning
	AuxDropped    int64 // orders queued in auxiliary callbacks without ProcessJobOrders
}

func f2(v float64) float64 { return math.Round(v*100) / 100 }

// DetectDistortions lists the suspected distortions of a finished run, most severe first.
func DetectDistortions(in DistortionInput) []DistortionWarning {
	out := make([]DistortionWarning, 0)
	add := func(w DistortionWarning) { out = append(out, w) }
	for _, check := range []func(DistortionInput, func(DistortionWarning)){checkPathAssumptions, checkMetricArtifacts, checkTurnover, checkCapacity, checkRunHealth, checkParamWarnings, checkNoData} {
		check(in, add)
	}
	sortDistortions(out)
	return out
}

func sortDistortions(out []DistortionWarning) {
	rank := map[string]int{SevHigh: 0, SevMedium: 1, SevLow: 2}
	sort.SliceStable(out, func(i, j int) bool { return rank[out[i].Severity] < rank[out[j].Severity] })
}

// checkNoData: a run that processed nothing has no return to read.
func checkNoData(in DistortionInput, add func(DistortionWarning)) {
	if in.NoBars {
		add(DistortionWarning{Code: DistNoData, Severity: SevHigh,
			Message:   "no candle was processed, so there is no result: the 0% return and ratios are not findings",
			MessageZh: "没有处理任何 K 线，因此没有结果：0% 收益率与各项比率不代表任何结论",
			Detail:    map[string]any{"barsProcessed": 0, "startMs": in.StartMS, "endMs": in.EndMS}})
	}
}

// checkPathAssumptions: fills that relied on an assumed price path inside a bar, and auxiliary-timeframe decisions.
func checkPathAssumptions(in DistortionInput, add func(DistortionWarning)) {
	n := len(in.Orders)
	_ = n
	// path assumptions inside one bar
	if !in.RefineTF && in.MainTFSecs > 60 && n > 0 {
		affected := in.Path.AffectedOrders
		ratio := float64(affected) / float64(n)
		coarse := in.MainTFSecs >= DistCoarseMinTFSecs || in.Path.ProtectExits > 0
		minRatio := DistCoarseMinRatio
		if coarse && affected >= DistCoarseMinCount && ratio >= minRatio {
			add(DistortionWarning{Code: DistCoarseBarNoRefine, Severity: SevHigh,
				Message:   fmt.Sprintf("%d of %d orders (%.1f%%, threshold %.0f%%) depend on an assumed price path inside a bar (exit in the entry bar, stop-loss and take-profit both reachable, several entry triggers or an OCO pair reachable in one bar, entries competing for funds in one bar); rerun with refine_tf to check", affected, n, ratio*100, minRatio*100),
				MessageZh: fmt.Sprintf("%d/%d 笔订单（%.1f%%，阈值 %.0f%%）依赖 bar 内价格路径假设（入场 bar 内离场、止损止盈同 bar 可触及、同 bar 多个入场触发价或 OCO 两侧可触发、同 bar 入场争抢资金），请用 refine_tf 复核", affected, n, ratio*100, minRatio*100),
				Detail: map[string]any{"affected": affected, "orders": n, "ratio": f2(ratio), "threshold": minRatio, "minCount": DistCoarseMinCount, "exitsInEntryBar": in.Path.ExitsInEntryBar,
					"protectExitsInEntryBar": in.Path.ProtectExitsInEntryBar, "slTpBothReachable": in.HitSlTp, "mainTimeframeSecs": in.MainTFSecs,
					"multiTriggerEntries": in.Path.MultiTriggerEntries, "ocoBothReachable": in.Path.OCOBothReachable,
					"fundsRejectBars": in.Path.FundsRejectBars, "fundsRejectEntries": in.Path.FundsRejectEntries},
				Suggest: map[string]string{"refine_tf": "1m"}})
		}
	}
	if in.Path.AdverseFallbackBars > 0 {
		tf := in.AdverseTF
		add(DistortionWarning{Code: DistAdverseFallback, Severity: SevMedium,
			Message:   fmt.Sprintf("%d of %d entry bars have no usable stored %s bars (missing, or not matching the bar): the adverse ruling (bt_intrabar_policy) used the whole bar there, which is more pessimistic than bt_intrabar_adverse_tf; download the %s data or set bt_intrabar_adverse_tf: bar to accept the whole bar", in.Path.AdverseFallbackBars, in.Path.AdverseFallbackBars+in.Path.AdverseWindows, tf, tf),
			MessageZh: fmt.Sprintf("%d/%d 个入场 bar 缺少可用的 %s K 线（缺失或与该 bar 不吻合），adverse 裁决在这些 bar 上退回整根 bar，比 bt_intrabar_adverse_tf 的设定更悲观；请补齐 %s 数据，或设 bt_intrabar_adverse_tf: bar 明确采用整根 bar", in.Path.AdverseFallbackBars, in.Path.AdverseFallbackBars+in.Path.AdverseWindows, tf, tf),
			Detail:    map[string]any{"fallbackBars": in.Path.AdverseFallbackBars, "subBarWindows": in.Path.AdverseWindows, "adverseTF": tf}})
	}
	if in.AuxDropped > 0 {
		add(DistortionWarning{Code: DistAuxOrderDropped, Severity: SevHigh,
			Message:   fmt.Sprintf("%d orders were placed in an auxiliary-timeframe callback (Info/Trades/Depth/Live) that never called ProcessJobOrders: those orders were dropped, so the strategy trades less than written; call orders.ProcessJobOrders(s) in the callback", in.AuxDropped),
			MessageZh: fmt.Sprintf("%d 笔订单在辅助周期回调（Info/Trades/Depth/Live）里下单，但回调未调用 ProcessJobOrders，订单被丢弃，策略实际交易少于代码所写；请在回调里调用 orders.ProcessJobOrders(s)", in.AuxDropped),
			Detail:    map[string]any{"dropped": in.AuxDropped}})
	}
	if in.Path.DecisionStamps > 0 {
		add(DistortionWarning{Code: DistAuxTFOrderDecision, Severity: SevLow,
			Message:   fmt.Sprintf("%d orders were decided in an auxiliary-timeframe callback and matched on the decision timeframe", in.Path.DecisionStamps),
			MessageZh: fmt.Sprintf("%d 笔订单来自辅助周期回调，已按决策周期撮合", in.Path.DecisionStamps),
			Detail:    map[string]any{"decisions": in.Path.DecisionStamps}})
	}
}

// checkMetricArtifacts: UPI artifacts and equity depletion / liquidation.
func checkMetricArtifacts(in DistortionInput, add func(DistortionWarning)) {
	n := len(in.Orders)
	_ = n
	// metric artifacts
	inMarket := inMarketShare(in.Orders, in.StartMS, in.EndMS)
	if in.UpiDaily != nil {
		ratio := 0.0
		if in.UpiIntrabar != nil && *in.UpiIntrabar > 0 {
			ratio = *in.UpiDaily / *in.UpiIntrabar
		}
		if ratio > DistUPIRatio || (inMarket < DistUPIInMarket && *in.UpiDaily > DistUPIMinDaily) {
			d := map[string]any{"upiDaily": f2(*in.UpiDaily), "inMarketShare": f2(inMarket), "ratio": f2(ratio)}
			if in.UpiIntrabar != nil {
				d["upiIntrabar"] = f2(*in.UpiIntrabar)
			}
			add(DistortionWarning{Code: DistUPIMetricArtifact, Severity: SevHigh,
				Message:   "the daily UPI is far above the intrabar UPI or the strategy is in the market very rarely: use upiIntrabar",
				MessageZh: "日权益 UPI 远高于 bar 级 UPI，或在市时间极短：请采用 upiIntrabar",
				Detail:    d})
		}
	}
	if in.Liquidated && in.IntrabarLiq {
		add(DistortionWarning{Code: DistIntrabarLiquidation, Severity: SevHigh,
			Message:   "the account was liquidated at an intrabar worst price (bt_liquidation_intrabar)",
			MessageZh: "账户在 bar 内不利价触发爆仓（bt_liquidation_intrabar）",
			Detail:    map[string]any{"reason": in.LiqReason, "maxDrawDownIntrabarPct": f2(in.MaxDDIntraPct)}})
	} else if !in.Liquidated && in.MaxDDIntraPct >= DistDepletedDrawdownPct {
		add(DistortionWarning{Code: DistEquityDepleted, Severity: SevHigh,
			Message:   fmt.Sprintf("equity fell %.1f%% from its peak without a liquidation: a real account would likely have been liquidated", in.MaxDDIntraPct),
			MessageZh: fmt.Sprintf("权益从峰值回撤 %.1f%% 却未判爆仓：真实账户很可能已被强平", in.MaxDDIntraPct),
			Detail:    map[string]any{"maxDrawDownIntrabarPct": f2(in.MaxDDIntraPct), "intrabarLiquidation": in.IntrabarLiq}})
	}
}

// checkTurnover: turnover against the edge that pays for it.
func checkTurnover(in DistortionInput, add func(DistortionWarning)) {
	n := len(in.Orders)
	_ = n
	// turnover versus edge
	var turnover, fees, gross float64
	for _, o := range in.Orders {
		turnover += 2 * o.Notional
		fees += o.Fee
		gross += o.Profit + o.Fee
	}
	slipCost := in.SlippageBps / 1e4 * turnover
	cost := fees + slipCost
	if in.TotalInvest > 0 && turnover/in.TotalInvest > DistTurnoverMultiple && (gross < cost || (gross > 0 && cost >= DistCostShareOfGross*gross)) {
		add(DistortionWarning{Code: DistHighTurnoverLowEdge, Severity: SevHigh,
			Message:   fmt.Sprintf("turnover is %.0fx the initial equity and fees+slippage (%.0f) take %s of the gross profit (%.0f)", turnover/in.TotalInvest, cost, pctOf(cost, gross), gross),
			MessageZh: fmt.Sprintf("成交额为初始权益的 %.0f 倍，手续费+滑点（%.0f）占毛利（%.0f）的 %s", turnover/in.TotalInvest, cost, gross, pctOf(cost, gross)),
			Detail: map[string]any{"turnover": f2(turnover), "turnoverMultiple": f2(turnover / in.TotalInvest), "gross": f2(gross),
				"fees": f2(fees), "slippage": f2(slipCost), "slippageBps": in.SlippageBps}})
	}
}

// checkCapacity: fills against the turnover of their bar.
func checkCapacity(in DistortionInput, add func(DistortionWarning)) {
	n := len(in.Orders)
	_ = n
	// capacity
	if p := in.Path.Participation; len(p) > 0 {
		sorted := append([]float64(nil), p...)
		sort.Float64s(sorted)
		over := 0
		for _, v := range sorted {
			if v > DistParticipationRate {
				over++
			}
		}
		if over > 0 {
			add(DistortionWarning{Code: DistCapacityVolume, Severity: SevMedium,
				Message:   fmt.Sprintf("%d fills exceed %.0f%% of their bar's turnover (max %.1f%%, p90 %.1f%%)", over, DistParticipationRate*100, sorted[len(sorted)-1]*100, quantile(sorted, 0.9)*100),
				MessageZh: fmt.Sprintf("%d 笔成交超过所在 bar 成交额的 %.0f%%（最大 %.1f%%，p90 %.1f%%）", over, DistParticipationRate*100, sorted[len(sorted)-1]*100, quantile(sorted, 0.9)*100),
				Detail: map[string]any{"fillsOver": over, "fills": len(sorted), "threshold": DistParticipationRate, "max": f2(sorted[len(sorted)-1]),
					"p90": f2(quantile(sorted, 0.9)), "capCuts": in.Path.CapCuts},
				Suggest: map[string]string{"bt_volume_cap_pct": "5"}})
		}
	}
}

// checkRunHealth: slippage, refusals, leverage and profit concentration.
func checkRunHealth(in DistortionInput, add func(DistortionWarning)) {
	n := len(in.Orders)
	if in.SlippageBps == 0 && n > DistZeroSlippageOrders {
		add(DistortionWarning{Code: DistZeroSlippage, Severity: SevMedium,
			Message:   fmt.Sprintf("bt_slippage_bps is 0 with %d orders: a high-frequency result without slippage is not credible", n),
			MessageZh: fmt.Sprintf("bt_slippage_bps 为 0 且订单数 %d：高频策略无滑点的结果不可信", n),
			Detail:    map[string]any{"orders": n}, Suggest: map[string]string{"bt_slippage_bps": "5"}})
	}
	rejected := 0
	for reason, c := range in.RejectCounts {
		if !strings.HasPrefix(reason, "advice_") { // refused on purpose, not for lack of funds or size
			rejected += c - in.AdviceRefused[reason]
		}
	}
	if n > 0 && float64(rejected) > DistRejectShare*float64(n) {
		add(DistortionWarning{Code: DistRejectHeavy, Severity: SevLow,
			Message:   fmt.Sprintf("%d refused orders against %d filled (insufficient-funds refusals include pending orders cancelled for lack of funds, which is the expected competition between resting orders): the result may depend on which orders the funds admitted", rejected, n),
			MessageZh: fmt.Sprintf("拒单 %d 笔多于成交数 %d 的一半（insufficient_funds 含挂单因余额不足被自动取消，属挂单竞争的预期行为）：结果可能取决于资金放行了哪些订单", rejected, n),
			Detail:    map[string]any{"rejected": rejected, "orders": n, "byReason": in.RejectCounts}})
	}
	if in.Leverage > 0 {
		over := 0
		maxLev := 0.0
		for _, o := range in.Orders {
			if o.Leverage > in.Leverage*1.0001 {
				over++
				maxLev = math.Max(maxLev, o.Leverage)
			}
		}
		if over > 0 {
			add(DistortionWarning{Code: DistLeverageOverLimit, Severity: SevMedium,
				Message:   fmt.Sprintf("%d orders used a leverage above the configured %.4g (max %.4g, usually strat.Leverage in the strategy): the configured leverage is not the effective one", over, in.Leverage, maxLev),
				MessageZh: fmt.Sprintf("%d 笔订单杠杆超过配置的 %.4g（最大 %.4g，通常来自策略的 strat.Leverage）：配置杠杆并非实际生效杠杆", over, in.Leverage, maxLev),
				Detail:    map[string]any{"orders": over, "maxLeverage": maxLev, "configured": in.Leverage}})
		}
	}
	if share, top := concentration(in.Orders); n > 0 && n < DistConcentrationMaxOrder && share > DistConcentrationShare {
		add(DistortionWarning{Code: DistConcentration, Severity: SevMedium,
			Message:   fmt.Sprintf("the top 3 %s make %.0f%% of the total profit with only %d orders", top, share*100, n),
			MessageZh: fmt.Sprintf("仅 %d 笔订单，利润前 3 的%s 占总利润 %.0f%%", n, map[string]string{"orders": "订单", "days": "日历日"}[top], share*100),
			Detail:    map[string]any{"share": f2(share), "basis": top, "orders": n}})
	}
}

// checkParamWarnings: parameters the run corrected.
func checkParamWarnings(in DistortionInput, add func(DistortionWarning)) {
	n := len(in.Orders)
	_ = n
	for _, pw := range in.ParamWarnings {
		add(DistortionWarning{Code: pw.Code, Severity: SevMedium,
			Message: pw.Message, MessageZh: "参数被修正：" + pw.Message,
			Detail: map[string]any{"count": pw.Count}})
	}
}

func pctOf(v, base float64) string {
	if base <= 0 {
		return "more than 100%"
	}
	return fmt.Sprintf("%.0f%%", v/base*100)
}

func quantile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[int(math.Min(float64(len(sorted)-1), math.Floor(q*float64(len(sorted)))))]
}

// inMarketShare is the share of [startMS, endMS] with at least one open order.
func inMarketShare(ods []DistOrder, startMS, endMS int64) float64 {
	if endMS <= startMS || len(ods) == 0 {
		return 0
	}
	type span struct{ a, b int64 }
	spans := make([]span, 0, len(ods))
	for _, o := range ods {
		a, b := o.EnterMS, o.ExitMS
		if b <= 0 || b > endMS {
			b = endMS
		}
		if a < startMS {
			a = startMS
		}
		if b > a {
			spans = append(spans, span{a, b})
		}
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i].a < spans[j].a })
	var covered, curA, curB int64
	for i, s := range spans {
		if i == 0 || s.a > curB {
			covered += curB - curA
			curA, curB = s.a, s.b
		} else if s.b > curB {
			curB = s.b
		}
	}
	covered += curB - curA
	return float64(covered) / float64(endMS-startMS)
}

// concentration returns the larger share of the total profit held by the 3 best orders or the 3 best UTC days,
// and which of the two it is. 0 when the total profit is not positive.
func concentration(ods []DistOrder) (float64, string) {
	var total float64
	days := map[int64]float64{}
	profits := make([]float64, 0, len(ods))
	for _, o := range ods {
		total += o.Profit
		profits = append(profits, o.Profit)
		days[o.ExitMS/86400000] += o.Profit
	}
	if total <= 0 {
		return 0, ""
	}
	top3 := func(vals []float64) float64 {
		sort.Sort(sort.Reverse(sort.Float64Slice(vals)))
		var s float64
		for i := 0; i < len(vals) && i < 3; i++ {
			if vals[i] > 0 {
				s += vals[i]
			}
		}
		return s / total
	}
	dayVals := make([]float64, 0, len(days))
	for _, v := range days {
		dayVals = append(dayVals, v)
	}
	a, b := top3(profits), top3(dayVals)
	if b > a {
		return b, "days"
	}
	return a, "orders"
}

// collectDistortion fills DistortionWarnings from the finished orders and the run's facts.
func (r *BTResult) collectDistortion(history []*ormo.InOutOrder, conv func(*ormo.InOutOrder) float64) {
	deps := r.reportDistDeps()
	in := DistortionInput{NoBars: r.BarNum == 0, HitSlTp: r.HitSlTp, StartMS: r.StartMS, EndMS: r.EndMS, TotalInvest: r.TotalInvest,
		UpiDaily: r.UpiDaily, UpiIntrabar: r.UpiIntrabar, MaxDDIntraPct: r.MaxDrawDownIntrabarPct, Liquidated: r.Liquidated,
		LiqReason: r.LiquidatedReason, RejectCounts: r.RejectCounts,
		AdviceRefused: r.reportRuntimeDeps().Strategies.AdviceScaledRefusals()}
	for _, od := range history {
		rate := conv(od)
		if od.Exit == nil && od.ExitAt == 0 {
			continue
		}
		fee := od.Enter.FeeQuote
		if od.Exit != nil {
			fee += od.Exit.FeeQuote
		}
		o := DistOrder{EnterMS: od.RealEnterMS(), ExitMS: od.ExitAt, Profit: od.Profit * rate, Notional: od.EnterCost() * rate,
			Fee: fee * rate, Leverage: od.Leverage, Timeframe: od.Timeframe}
		in.Orders = append(in.Orders, o)
		if secs := banutils.TFToSecs(od.Timeframe); secs > 0 && (in.MainTFSecs == 0 || secs < in.MainTFSecs) {
			in.MainTFSecs = secs
		}
	}
	if deps.cfg != nil {
		cfg := deps.cfg
		in.SlippageBps = cfg.BTSlippageBps
		in.Leverage = cfg.Leverage
		in.IntrabarLiq = cfg.LiquidationIntrabar()
		r.IntrabarPolicy, r.IntrabarAdverseTF = "legacy", ""
		if cfg.IntrabarAdverse() && !cfg.LegacyIntrabar() {
			in.AdverseTF = cfg.IntrabarAdverseTF()
			r.IntrabarPolicy, r.IntrabarAdverseTF = "adverse", in.AdverseTF
			if in.AdverseTF == "" {
				r.IntrabarAdverseTF = "bar"
			}
		}
		in.RefineTF = hasRefine(cfg)
	}
	if deps.paths != nil {
		in.Path = deps.paths.PathStats()
	}
	if r.EntryFunnel != nil {
		in.AuxDropped = r.EntryFunnel.AuxOrdersDropped
	}
	if deps.state != nil {
		in.ParamWarnings = deps.state.ParamWarnings()
	}
	r.DistortionWarnings = DetectDistortions(in)
}

type distDeps struct {
	cfg   *config.Config
	paths interface{ PathStats() orders.PathStats }
	state *engine.State
}

func (r *BTResult) reportDistDeps() distDeps {
	var d distDeps
	deps := r.reportRuntimeDeps()
	if deps == nil {
		return d
	}
	d.cfg = deps.configView()
	d.state = deps.Strategies
	if deps.Trading != nil {
		if p, ok := deps.Trading.OrderManager(deps.account()).(interface{ PathStats() orders.PathStats }); ok {
			d.paths = p
		}
	}
	return d
}

func hasRefine(cfg *config.Config) bool {
	for _, p := range cfg.Policies {
		if p == nil {
			continue
		}
		switch v := p.RefineTF.(type) {
		case nil:
		case string:
			if strings.TrimSpace(v) != "" {
				return true
			}
		default:
			return true
		}
	}
	return false
}

// distortionBanner turns the warnings into the lines shown on top of the report pages.
func distortionBanner(ws []DistortionWarning, lang string) []report.BannerLine {
	lines := make([]report.BannerLine, 0, len(ws))
	for _, w := range ws {
		message := w.Message
		if lang == reportLangZh && w.MessageZh != "" {
			message = w.MessageZh
		}
		lines = append(lines, report.BannerLine{Severity: w.Severity, Text: fmt.Sprintf("[%s] %s", w.Code, message)})
	}
	return lines
}

// logDistortions prints the warnings on the CLI: high in red, the rest in yellow, English and Chinese.
func (r *BTResult) logDistortions() {
	if len(r.DistortionWarnings) == 0 {
		return
	}
	var b strings.Builder
	b.WriteString("Suspected distortion / 疑似失真:\n")
	for _, w := range r.DistortionWarnings {
		color := "\033[33m"
		if w.Severity == SevHigh {
			color = "\033[31m"
		} else if w.Severity == SevLow {
			color = "\033[36m"
		}
		fmt.Fprintf(&b, "%s[%s] (%s) %s\n    %s\033[0m", color, w.Code, w.Severity, w.Message, w.MessageZh)
		if len(w.Suggest) > 0 {
			fmt.Fprintf(&b, "\n    suggest: %v", w.Suggest)
		}
		b.WriteString("\n")
	}
	r.logger().Warn(b.String(), zap.Int("warnings", len(r.DistortionWarnings)))
}
