package strat

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/banbox/banbot/orm/odvalue"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/pkg/stats"

	utils2 "github.com/banbox/banexg/utils"

	"go.uber.org/zap"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	ta "github.com/banbox/banta"
)

/*
******************************  Membership methods of TradeStrat 成员方法  ***********************************
 */

func (s *TradeStrat) GetStakeAmount(j *StratJob) float64 {
	var amount float64
	account := ""
	if j != nil {
		account = j.Account
	}
	if cfg := s.runtimeConfigFor(j); cfg != nil {
		amount = runtimeStakeAmount(cfg, s.runtimeAccountsFor(j), account)
	}
	// 乘以策略倍率
	if s.StakeRate > 0 {
		amount *= s.StakeRate
	}
	// 乘以此任务的开单倍率
	key := ""
	if j != nil && j.Strat != nil && j.Ins != nil {
		key = core.KeyStratSidTf(j.Strat.Name, j.Ins.ID, j.TimeFrame)
	}
	var pref core.JobPerf
	var hasPref bool
	if j != nil && j.rtCore() != nil {
		pref, hasPref = j.rtCore().JobPerfValue(key)
	}
	if hasPref {
		amount = pref.GetAmount(amount)
	}
	return amount
}

// runtimeConfigFor is the runtime configuration of a job: the engine host's view, else the one bound to the strategy.
// It is unexported on purpose: the full config carries database URLs and API keys, and strategy code reads its
// stake through GetStakeAmount and the run policy through Params. The engine reaches it through JobEngine.RuntimeConfig.
func (s *TradeStrat) runtimeConfigFor(j *StratJob) *config.Config {
	if h := j.host(); h != nil && h.ConfigView() != nil {
		return h.ConfigView()
	}
	if s != nil && s.runtimeConfig != nil {
		return s.runtimeConfig
	}
	return nil
}

func (s *TradeStrat) runtimeAccountsFor(j *StratJob) *rtenv.AccountBook {
	if h := j.host(); h != nil && h.AccountBook() != nil {
		return h.AccountBook()
	}
	if s != nil {
		return s.runtimeAccounts
	}
	return nil
}

func runtimeStakeAmount(cfg *config.Config, book *rtenv.AccountBook, account string) float64 {
	if cfg == nil {
		return 0
	}
	amount := cfg.StakeAmount
	accounts := book.Map()
	if accounts == nil {
		accounts = cfg.Accounts
	}
	maxStake := cfg.MaxStakeAmt
	if acc, ok := accounts[account]; ok && acc != nil {
		if pct := book.StakePctAmt(account); pct > 0 {
			amount = pct
		}
		if acc.StakeRate > 0 {
			amount *= acc.StakeRate
		}
		// The account cap replaces the root one; an account without its own keeps the root cap.
		if acc.MaxStakeAmt > 0 {
			maxStake = acc.MaxStakeAmt
		}
	}
	if maxStake > 0 && maxStake < amount {
		amount = maxStake
	}
	return amount
}

// IsLive reports whether the job runs in a live (non-backtest) runtime.
func (s *StratJob) IsLive() bool {
	return s != nil && s.rtCore() != nil && s.rtCore().IsLive()
}

// IsBacktest reports whether the job runs in a backtest runtime.
func (s *StratJob) IsBacktest() bool {
	return s != nil && s.rtCore() != nil && s.rtCore().IsBacktest()
}

// IsRealLive reports whether the job runs on a real-money live account runtime.
func (s *StratJob) IsRealLive() bool {
	return s != nil && s.rtCore() != nil && s.rtCore().IsLive() && s.rtCore().IsReal()
}

// NowMS is the runtime clock time in milliseconds (0 without a bound clock).
func (s *StratJob) NowMS() int64 {
	if s != nil && s.rtClock() != nil {
		return s.rtClock().TimeMS()
	}
	// A job without a bound clock has no runtime time.
	return 0
}

// warnNegStopParam is the code of the warning for a negative stop-loss / take-profit threshold (engine.WarnNegStopParam).
const warnNegStopParam = "NEG_STOP_PARAM"

// paramWarner is implemented by hosts that keep the corrections of run parameters (strat/engine.State).
type paramWarner interface {
	AddParamWarning(code, message string)
}

// absThreshold returns the stop-loss / take-profit threshold v by its absolute value (the Freqtrade convention
// of a negative stop-loss); a negative v is reported as NEG_STOP_PARAM instead of silently meaning "off". 0 stays off.
func (s *StratJob) absThreshold(name string, v float64) float64 {
	if !(v < 0) {
		return v
	}
	if w, ok := s.host().(paramWarner); ok {
		w.AddParamWarning(warnNegStopParam, fmt.Sprintf("%s=%v is negative: its absolute value %v is used (0 disables it)", name, v, -v))
	}
	return -v
}

func (s *StratJob) addFailOpen(tag string) {
	if h := s.host(); h != nil {
		h.AddFailOpen(s.Account, tag)
	}
}

// barCloseUsable reports whether the close of the job's last bar may be decided from now.
func (s *StratJob) barCloseUsable() bool {
	bound := int64(0)
	if prices := s.rtPrices(); prices != nil {
		bound = prices.DecisionBoundMS()
	}
	return bound == 0 || barCloseCurrent(s.Env, s.NowMS(), bound)
}

// barCloseCurrent reports whether the last bar of env ended at most bound ms before nowMS (bound 0 = no limit).
func barCloseCurrent(env *ta.BarEnv, nowMS, bound int64) bool {
	return bound <= 0 || env != nil && nowMS-env.TimeStop <= bound
}

func (s *StratJob) currentPrice(side string) float64 {
	if s != nil && s.rtPrices() != nil {
		price := s.rtPrices().GetPriceSafeExpAt(s.NowMS(), s.Ins.ID, side, marketstate.PriceExpireMS)
		if price >= 0 {
			return price
		}
	}
	// A data-only job (OnData over a custom source) has no kline environment; with no live price either, the
	// price is unknown (-1) and the caller refuses a sizing that needs it.
	if s != nil && s.Env != nil && s.Env.Close != nil && s.barCloseUsable() {
		return s.Env.Close.Get(0)
	}
	return -1
}

func (s *TradeStrat) WriteOutput(line string, date bool) {
	if date {
		var nowMS int64
		var location *time.Location
		if s != nil && s.runtimeClock != nil {
			nowMS = s.runtimeClock.TimeMS()
			location = s.runtimeClock.DisplayLocation()
		} else {
			// A strategy without a bound clock stamps output with wall time.
			nowMS = time.Now().UnixMilli()
			location = time.UTC
		}
		prefix := btime.MSToTime(nowMS).In(location).Format(core.DefaultDateFmt)
		line = prefix + " " + line
	}
	if state := s.outputStateOwner(); state != nil {
		state.mu.Lock()
		s.Outputs = append(s.Outputs, line)
		state.mu.Unlock()
	}
}

// CandidateTimeFrames are the timeframes the strategy may run on: the policy's `run_timeframes`, else the
// strategy's own RunTimeFrames, else the runtime configuration's.
func (s *TradeStrat) CandidateTimeFrames() []string {
	tfList := s.RunTimeFrames
	if len(s.Policy.RunTimeframes) > 0 {
		tfList = s.Policy.RunTimeframes
	}
	if len(tfList) == 0 && s.runtimeConfig != nil {
		tfList = s.runtimeConfig.RunTimeframes
	}
	return tfList
}

// SoleTimeFrame returns the only timeframe the strategy may run on (ok false when there are several or none, or
// the strategy picks timeframes itself with PickTimeFrame): scoring has nothing to choose then.
func (s *TradeStrat) SoleTimeFrame() (tf string, ok bool) {
	if s.PickTimeFrame != nil {
		return "", false
	}
	tfs := s.CandidateTimeFrames()
	if len(tfs) == 0 {
		return "", false
	}
	for _, other := range tfs[1:] {
		if other != tfs[0] {
			return "", false
		}
	}
	return tfs[0], true
}

/*
Select the time period to trade from several candidate time periods. This method is called by the system
从若干候选时间周期中选择要交易的时间周期。此方法由系统调用
*/
func (s *TradeStrat) ChooseTimeFrame(symbol string, tfScores map[string]float64) string {
	if len(tfScores) == 0 {
		return ""
	}
	// 过滤当前需要的时间周期
	useTfs := make(map[string]bool)
	for _, tf := range s.CandidateTimeFrames() {
		useTfs[tf] = true
	}
	curScores := make([]*core.TfScore, 0, len(tfScores))
	for tf, score := range tfScores {
		if _, ok := useTfs[tf]; ok {
			curScores = append(curScores, &core.TfScore{TF: tf, Score: score})
		}
	}
	slices.SortFunc(curScores, func(a, b *core.TfScore) int {
		if order := cmp.Compare(a.Score, b.Score); order != 0 {
			return order
		}
		return cmp.Compare(a.TF, b.TF)
	})
	if s.PickTimeFrame != nil {
		return s.PickTimeFrame(symbol, curScores)
	}
	for _, tfs := range curScores {
		if tfs.Score >= s.MinTfScore {
			return tfs.TF
		}
	}
	return ""
}

func (s *TradeStrat) OrderBarMax() int {
	if s.OdBarMax > 0 {
		return s.OdBarMax
	}
	if s.runtimeConfig != nil && s.runtimeConfig.OrderBarMax > 0 {
		return s.runtimeConfig.OrderBarMax
	}
	return 500
}

/*
*****************************  StratJob的成员方法   ****************************************
 */
func (v JobOrders) CanOpen(short bool) bool {
	s := v.j
	disable := false
	state := s.executionState()
	state.Mu.Lock()
	if short {
		disable = s.maxOpenShort < 0 || s.maxOpenShort > 0 && len(s.shortOrders) >= s.maxOpenShort
		if !s.shortAllowed() {
			disable = true
		}
	} else {
		disable = s.maxOpenLong < 0 || s.maxOpenLong > 0 && len(s.longOrders) >= s.maxOpenLong
	}
	state.Mu.Unlock()
	return !disable
}

// shortAllowed reports whether the job's instrument can be sold short: the rule set of the instrument decides
// (Rules().ShortAllowed); an instrument without rule set is short-able unless it is spot.
func (s *StratJob) shortAllowed() bool {
	return s.Facts().Rules().ShortAllowed
}

func (s *StratJob) submitEnter(req *EnterReq) *errs.Error { return s.submitEntryFrom(req, false) }

// submitEntryFrom submits an entry; manual marks the ones a person placed or approved (JobEngine.SubmitManualEnter).
func (s *StratJob) submitEntryFrom(req *EnterReq, manual bool) *errs.Error {
	// the request is counted before any gate, so every early return below (planning job, nil request, missing tag, market
	// rule, ...) still leaves "requested" in the funnel
	if s.planning() {
		// an inspection job runs no bars: no warm-up flag to read, and it has no Host to count into
		s.countFunnel(FunnelEnterCall)
		s.countFunnel(FunnelEnterErr)
		return s.refusedByPlan("OpenOrder")
	}
	s.countEnterCall()
	warm := s.IsWarmUp()
	doLog := !warm && req != nil && req.Log
	var q *EnterReq
	if doLog {
		q = req.Clone()
	}
	err := s.openOrder(req, manual)
	if err != nil {
		s.countFunnel(FunnelEnterErr)
		s.noteOpenError(req, err)
	}
	if err != nil && req != nil && s.observesRequests() {
		s.observeOrderRequest(req, nil, nil, err.Short())
	}
	if err != nil && q != nil {
		fields := append(q.GetZapFields(s), zap.String("error", err.Short()))
		s.rtCore().Log().Warn("OpenOrder fail", fields...)
	}
	return err
}

func (s *StratJob) openOrder(req *EnterReq, manual bool) *errs.Error {
	if req == nil {
		return errs.NewMsgNoStack(errs.CodeParamRequired, "req cannot be nil")
	}
	if req.Tag == "" {
		return errs.NewMsgNoStack(errs.CodeParamRequired, "tag is Required")
	}
	req.StratName = s.Strat.Name
	var dirType = core.OdDirtLong
	if req.Short {
		dirType = core.OdDirtShort
	}
	if done, err := s.gateEntryDirection(req, dirType); done {
		return err
	}
	if err := s.checkEnterReqValues(req); err != nil {
		return err
	}
	// 检查价格是否有效
	dirFlag := 1.0
	if req.Short {
		dirFlag = -1.0
	}
	odSide := banexg.OdSideBuy
	if req.Short {
		odSide = banexg.OdSideSell
	}
	var curPrice float64
	if s.IsWarmUp() {
		curPrice = s.Env.Close.Get(0)
	} else {
		curPrice = s.currentPrice(odSide)
	}
	// stops and targets are checked and derived against the current price: without one a relative level would be
	// dropped or nonsense, and the position unprotected
	if !(curPrice > 0) && s.wantsProtection(req) {
		return errs.NewMsgNoStack(errs.CodeParamInvalid,
			"%s: no current price, so the entry's stop-loss/take-profit cannot be computed; the entry is not sent", s.Ins.Symbol)
	}
	enterPrice := s.resolveEnterPrice(req, curPrice, dirFlag)
	curSLPrice := s.resolveStopLossPrice(req, enterPrice, dirFlag)
	if req.Amount == 0 && req.LegalCost == 0 {
		if done, err := s.sizeEntryCost(req, enterPrice, curSLPrice, dirFlag, dirType); done {
			return err
		}
	}
	if !s.Facts().Rules().AdjustableLeverage && s.Facts().Rules().Known {
		req.Leverage = 0 // leverage is the caller's choice only where the rule set has an adjustable one
	}
	if reason, qty := s.probeEntry(req, enterPrice); reason != "" {
		s.rejectEntry(req, reason, qty, enterPrice, "")
		return nil
	}
	if err := s.applyEntryStopLoss(req, curSLPrice, enterPrice, dirFlag, dirType); err != nil {
		return err
	}
	if err := s.applyEntryTakeProfit(req, enterPrice, dirFlag, dirType); err != nil {
		return err
	}
	if err := s.finishLimitEntry(req, curPrice); err != nil {
		return err
	}
	if !manual && !s.passAdvice(req, enterPrice) {
		return nil
	}
	if s.enqueueEntry(req) {
		if s.IsLive() {
			s.rtCore().Log().Info("OpenOrder", req.GetZapFields(s)...)
		}
	}
	return nil
}

// wantsProtection reports an entry that asks for a stop-loss, take-profit or trailing stop, itself or through
// its strategy.
func (s *StratJob) wantsProtection(req *EnterReq) bool {
	return req.StopLoss != 0 || req.StopLossVal != 0 || req.StopLossLimit != 0 || req.CallbackPct != 0 ||
		req.ActivationPrice != 0 || req.TakeProfit != 0 || req.TakeProfitVal != 0 || req.TakeProfitLimit != 0 ||
		len(req.TakeProfits) > 0 || s.Strat != nil && (s.Strat.StopLoss != 0 || s.Strat.TakeProfit != 0)
}

// gateEntryDirection applies the rule-set and open-switch gates; done reports that openOrder must return err.
func (s *StratJob) gateEntryDirection(req *EnterReq, dirType int) (done bool, err *errs.Error) {
	if req.Short && !s.shortAllowed() {
		// not an input error: the rule set of the instrument forbids it, delivered as EvtOrderRejected
		s.rejectEntry(req, rule.NoShort.String(), 0, 0, "")
		s.addFailOpen(FailOpenBadDirtOrLimit)
		return true, nil
	}
	if !s.Orders().CanOpen(req.Short) {
		if s.IsLive() {
			s.rtCore().Log().Warn("open order disabled",
				zap.String("strategy", s.Strat.Name),
				zap.String("pair", s.Ins.Symbol),
				zap.String("tag", req.Tag),
				zap.Int("dir", dirType))
		}
		s.addFailOpen(FailOpenBadDirtOrLimit)
		return true, errOpenDisabled()
	}
	return false, nil
}

// checkEnterReqValues rejects NaN/Inf and out-of-range numeric fields of an entry request.
func (s *StratJob) checkEnterReqValues(req *EnterReq) *errs.Error {
	if math.IsNaN(req.Limit+req.Stop+req.Amount+req.Leverage+req.CostRate+req.RiskRate+req.LegalCost) ||
		math.IsNaN(req.StopLoss+req.StopLossVal+req.StopLossLimit+req.StopLossRate+req.ActivationPrice+req.CallbackPct) ||
		math.IsNaN(req.TakeProfit+req.TakeProfitVal+req.TakeProfitLimit+req.TakeProfitRate) {
		s.addFailOpen(FailOpenNanNum)
		return errs.NewMsgNoStack(errs.CodeParamInvalid, "nan in EnterReq")
	}
	for _, tp := range req.TakeProfits {
		if math.IsNaN(tp.Price + tp.Val + tp.Rate + tp.Limit + tp.ExitRate) {
			s.addFailOpen(FailOpenNanNum)
			return errs.NewMsgNoStack(errs.CodeParamInvalid, "nan in EnterReq.TakeProfits")
		}
	}
	if math.IsInf(req.RiskRate, 0) || req.RiskRate < 0 || req.RiskRate > 1 {
		return errs.NewMsgNoStack(errs.CodeParamInvalid, "RiskRate should be in [0, 1]")
	}
	if math.IsInf(req.CallbackPct, 0) || req.CallbackPct < 0 || (req.CallbackPct > 0 && (req.CallbackPct < 0.05 || req.CallbackPct > 50)) {
		return errs.NewMsgNoStack(errs.CodeParamInvalid, "CallbackPct should be in [0.05, 50]")
	}
	if math.IsInf(req.Limit, 0) || math.IsInf(req.Stop, 0) || req.Limit < 0 || req.Stop < 0 {
		return errs.NewMsgNoStack(errs.CodeParamInvalid, "Stop/Limit must be finite and >= 0")
	}
	if req.Limit > 0 && req.OrderType == core.OrderTypeMarket {
		return errs.NewMsgNoStack(errs.CodeParamInvalid, "`EnterReq.Limit` is invalid for Market order")
	}
	return nil
}

// limitEnterPrice is the price a limit entry is expected at: its limit, or the current price when that is better.
func limitEnterPrice(limit, curPrice, dirFlag float64) float64 {
	if (limit-curPrice)*dirFlag < 0 {
		return limit
	}
	return curPrice
}

// resolveEnterPrice derives the expected entry price from the current price and the Limit/Stop fields,
// normalising req.Limit/req.Stop on the way.
func (s *StratJob) resolveEnterPrice(req *EnterReq, curPrice, dirFlag float64) float64 {
	enterPrice := curPrice
	isLimit := core.IsLimitOrder(req.OrderType)
	if isLimit && req.Limit == 0 && req.Stop == 0 {
		req.Limit = enterPrice
	}
	if req.Limit > 0 && req.Stop > 0 {
		// Stop-Limit entry: once Stop is reached, rests as a Limit order at req.Limit.
		stopCrossed := req.Stop < curPrice
		if req.Short {
			stopCrossed = req.Stop > curPrice
		}
		if stopCrossed {
			req.Stop = 0
			if (req.Limit-enterPrice)*dirFlag < 0 {
				enterPrice = req.Limit
			}
		} else {
			enterPrice = req.Stop
			if (req.Limit-req.Stop)*dirFlag < 0 {
				enterPrice = req.Limit
			}
		}
	} else if req.Limit > 0 {
		enterPrice = limitEnterPrice(req.Limit, enterPrice, dirFlag)
	} else if req.Stop > 0 {
		legacyIntrabar := false
		if s.Strat.runtimeConfig != nil {
			legacyIntrabar = s.Strat.runtimeConfig.LegacyIntrabar()
		}
		enterPrice = normalizeEntryStop(req, curPrice, isLimit, s.IsBacktest(), legacyIntrabar)
	}
	return enterPrice
}

// sizeEntryCost fills req.LegalCost for a request without an explicit Amount/LegalCost (risk-rate or stake
// sizing, capped by leverage, stake and volume). done reports that openOrder must return err.
func (s *StratJob) sizeEntryCost(req *EnterReq, enterPrice, curSLPrice, dirFlag float64, dirType int) (done bool, err *errs.Error) {
	if math.IsNaN(enterPrice) || math.IsInf(enterPrice, 0) || enterPrice <= 0 {
		return true, errs.NewMsgNoStack(errs.CodeParamInvalid, "invalid enter price: %f", enterPrice)
	}
	if req.RiskRate > 0 && curSLPrice > 0 {
		if (curSLPrice-enterPrice)*dirFlag >= 0 {
			s.addFailOpen(FailOpenBadStopLoss)
			return true, badStopLossErr(s.Ins.Symbol, curSLPrice, enterPrice, req.Short, dirType)
		}
		s.sizeByRisk(req, enterPrice, curSLPrice)
	}
	if req.LegalCost == 0 {
		if req.CostRate == 0 {
			req.CostRate = 1
		}
		req.LegalCost = s.Strat.GetStakeAmount(s) * req.CostRate
	}
	s.capCostByVolume(req, enterPrice)
	if !(req.LegalCost > 0) || math.IsInf(req.LegalCost, 0) {
		// the stake rounds to nothing; the minimum order is the rule set's business (probeEntry)
		s.addFailOpen(FailOpenCostTooLess)
		s.rejectEntry(req, RejectRoundsToZero, 0, enterPrice, "")
		return true, nil
	}
	return false, nil
}

func badStopLossErr(symbol string, slPrice, enterPrice float64, short bool, dirType int) *errs.Error {
	rel := "<"
	if short {
		rel = ">"
	}
	return errs.NewMsgNoStack(errs.CodeParamInvalid, "%s stopLoss %f must %s %f for %v order",
		symbol, slPrice, rel, enterPrice, dirType)
}

// sizeByRisk sets LegalCost so that hitting the stop loss loses RiskRate of the equity.
func (s *StratJob) sizeByRisk(req *EnterReq, enterPrice, curSLPrice float64) {
	// loss per unit of notional: |entry-stop|/entry, or /stop for an inverse contract (PnL = face x (1/entry - 1/stop))
	lossBase := enterPrice
	if s.Ins != nil && s.Ins.Inverse {
		lossBase = curSLPrice
	}
	slDistRate := math.Abs(enterPrice-curSLPrice) / lossBase
	if slDistRate <= 0 {
		return
	}
	equity := s.Wallet().Equity()
	req.LegalCost = (equity * req.RiskRate) / slDistRate
	if maxLvg := s.effectiveMaxLeverage(req); maxLvg > 0 {
		if maxCost := equity * maxLvg; maxCost > 0 && req.LegalCost > maxCost {
			req.LegalCost = maxCost
		}
	}
	if maxStake := s.maxStakeAmount(); maxStake > 0 && req.LegalCost > maxStake {
		req.LegalCost = maxStake
	}
}

// capCostByVolume cuts LegalCost to OpenVolRate of the recent average volume.
func (s *StratJob) capCostByVolume(req *EnterReq, enterPrice float64) {
	// the stake is in the account base currency: one quantity unit is worth unit of it
	unit := s.unitBase(enterPrice)
	avgVol := s.avgVolume(5) // 最近5个蜡烛成交量
	reqAmt := req.LegalCost / unit
	openVolRate := 1.0
	if cfg := s.Strat.runtimeConfigFor(s); cfg != nil {
		openVolRate = cfg.OpenVolRate
		if openVolRate == 0 {
			openVolRate = 1
		}
	}
	if avgVol > 0 && reqAmt/avgVol > openVolRate {
		req.LegalCost = avgVol * openVolRate * unit
		if s.IsLive() {
			s.rtCore().Log().Info(fmt.Sprintf("%v open amt rate: %.1f > open_vol_rate(%.1f), cut to cost: %.1f",
				s.Ins.Symbol, reqAmt/avgVol, openVolRate, req.LegalCost))
		}
	}
}

// applyEntryStopLoss validates the resolved stop-loss price and stores it on the request.
// Spec.LocalStopLoss only forbids pre-placing the stop on the exchange; local price monitoring stays.
func (s *StratJob) applyEntryStopLoss(req *EnterReq, curSLPrice, enterPrice, dirFlag float64, dirType int) *errs.Error {
	req.StopLossVal = 0
	req.StopLoss = 0
	if curSLPrice > 0 {
		if (curSLPrice-enterPrice)*dirFlag >= 0 {
			s.addFailOpen(FailOpenBadStopLoss)
			return badStopLossErr(s.Ins.Symbol, curSLPrice, enterPrice, req.Short, dirType)
		}
		req.StopLoss = curSLPrice
	}
	if s.localStopLoss() && (req.StopLoss > 0 || req.CallbackPct > 0) {
		markLocalExit(req, ormo.OdInfoLocalStopLoss)
	}
	return nil
}

func markLocalExit(req *EnterReq, key string) {
	if req.Infos == nil {
		req.Infos = make(map[string]string, 1)
	}
	req.Infos[key] = "1"
}

// applyEntryTakeProfit validates the tiered TakeProfits ladder or the single take-profit price.
func (s *StratJob) applyEntryTakeProfit(req *EnterReq, enterPrice, dirFlag float64, dirType int) *errs.Error {
	// refPrice is what an explicit take-profit must be beyond: the Stop of a crossed entry, which the market passed
	refPrice := enterPrice
	if req.CrossedStop > 0 {
		refPrice = req.CrossedStop
	}
	if len(req.TakeProfits) > 0 {
		if req.TakeProfit != 0 || req.TakeProfitVal != 0 || req.TakeProfitLimit != 0 {
			return errs.NewMsgNoStack(errs.CodeParamInvalid, "TakeProfit and TakeProfits cannot be used together")
		}
		if err := s.checkTakeProfitLadder(req, refPrice, dirFlag, dirType); err != nil {
			return err
		}
		if s.localTakeProfit() {
			markLocalExit(req, ormo.OdInfoLocalTakeProfit)
		}
		return nil
	}
	curTPPrice := s.resolveTakeProfitPrice(req, enterPrice, dirFlag)
	req.TakeProfitVal = 0
	req.TakeProfit = 0
	if curTPPrice > 0 {
		if (curTPPrice-refPrice)*dirFlag <= 0 {
			rel := ">"
			if req.Short {
				rel = "<"
			}
			s.addFailOpen(FailOpenBadTakeProfit)
			return errs.NewMsgNoStack(errs.CodeParamInvalid, "%s takeProfit %f must %s %f for %v order",
				s.Ins.Symbol, curTPPrice, rel, refPrice, dirType)
		}
		req.TakeProfit = curTPPrice
		if s.localTakeProfit() {
			markLocalExit(req, ormo.OdInfoLocalTakeProfit)
		}
	}
	return nil
}

// checkTakeProfitLadder validates every TakeProfits tier and that the exit rates sum to at most 1.
func (s *StratJob) checkTakeProfitLadder(req *EnterReq, enterPrice, dirFlag float64, dirType int) *errs.Error {
	var sumExitRate float64
	for i := range req.TakeProfits {
		tp := &req.TakeProfits[i]
		if math.IsInf(tp.Price, 0) || math.IsInf(tp.Val, 0) || math.IsInf(tp.Rate, 0) ||
			math.IsInf(tp.Limit, 0) || math.IsInf(tp.ExitRate, 0) ||
			tp.Price < 0 || tp.Val < 0 || tp.Rate < 0 || tp.Limit < 0 || tp.ExitRate < 0 {
			return errs.NewMsgNoStack(errs.CodeParamInvalid, "TakeProfits[%d] values must be finite and >= 0", i)
		}
		if tp.Price <= 0 && tp.Val <= 0 && tp.Rate <= 0 {
			return errs.NewMsgNoStack(errs.CodeParamInvalid, "TakeProfits[%d] requires Price, Val, or Rate > 0", i)
		}
		if tp.Price > 0 && (tp.Price-enterPrice)*dirFlag <= 0 {
			rel := ">"
			if req.Short {
				rel = "<"
			}
			s.addFailOpen(FailOpenBadTakeProfit)
			return errs.NewMsgNoStack(errs.CodeParamInvalid, "%s TakeProfits[%d] price %f must %s %f for %v order",
				s.Ins.Symbol, i, tp.Price, rel, enterPrice, dirType)
		}
		if tp.ExitRate == 0 && len(req.TakeProfits) == 1 {
			tp.ExitRate = 1
		}
		if tp.ExitRate <= 0 || tp.ExitRate > 1 {
			return errs.NewMsgNoStack(errs.CodeParamInvalid, "TakeProfits[%d].ExitRate should be in (0, 1]", i)
		}
		sumExitRate += tp.ExitRate
	}
	if sumExitRate > 1+1e-6 {
		return errs.NewMsgNoStack(errs.CodeParamInvalid, "TakeProfits total ExitRate %f cannot exceed 1", sumExitRate)
	}
	return nil
}

// finishLimitEntry defaults the order type/StopBars of a limit (or Stop-Limit) entry and checks the maker rule.
func (s *StratJob) finishLimitEntry(req *EnterReq, curPrice float64) *errs.Error {
	if req.Limit > 0 && req.OrderType == 0 {
		req.OrderType = core.OrderTypeLimit
	}
	if req.Limit <= 0 {
		return nil
	}
	// 是限价入场单（或Stop-Limit入场单）
	if req.StopBars == 0 {
		req.StopBars = s.Strat.StopEnterBars
	}
	if req.OrderType == core.OrderTypeLimitMaker {
		refPrice := curPrice
		if req.Stop > 0 {
			refPrice = req.Stop
		}
		if req.Short {
			if req.Limit < refPrice {
				// 做空卖出，价格更低，立刻成交，maker不满足退出
				return errs.NewMsgNoStack(errs.CodeParamInvalid, "[short] Limit %f must >= ref price %f", req.Limit, refPrice)
			}
		} else if req.Limit > refPrice {
			// 做多买入，价格更高，立刻成交，maker不满足退出
			return errs.NewMsgNoStack(errs.CodeParamInvalid, "[long] Limit %f must <= ref price %f", req.Limit, refPrice)
		}
	}
	return nil
}

func normalizeEntryStop(req *EnterReq, curPrice float64, isLimit, backtest, legacyIntrabar bool) float64 {
	stopPrice := req.Stop
	crossed := req.Stop < curPrice
	if req.Short {
		crossed = req.Stop > curPrice
	}
	if backtest && legacyIntrabar {
		// bt_compat v0.9: a crossed Stop rests as a limit order at the trigger price
		if !crossed {
			return curPrice
		}
		isLimit = true
	} else if crossed && !isLimit && curPrice > 0 {
		// the trigger is already reached: enter at market
		req.Stop, req.OrderType, req.CrossedStop = 0, core.OrderTypeMarket, stopPrice
		return curPrice
	}
	if isLimit {
		req.Limit = req.Stop
		if crossed {
			req.Stop = 0
		}
		// a trigger not reached yet stays: a Stop-Limit entry. A bare limit beyond the market would fill at
		// once, before the trigger, at a price the stop-loss/take-profit were not set against.
	}
	return stopPrice
}

func (s *StratJob) localStopLoss() bool   { return s.Strat != nil && s.Strat.LocalStopLoss }
func (s *StratJob) localTakeProfit() bool { return s.Strat != nil && s.Strat.LocalTakeProfit }

func (s *StratJob) resolveStopLossPrice(req *EnterReq, enterPrice, dirFlag float64) float64 {
	var curSLPrice float64
	if s.Strat != nil {
		if sl := s.absThreshold("StopLoss", s.Strat.StopLoss); sl > 0 {
			curSLPrice = enterPrice * (1 - sl*dirFlag)
		}
	}
	req.StopLossVal = s.absThreshold("StopLossVal", req.StopLossVal)
	stopLoss := req.StopLoss
	if req.StopLossLimit > 0 && stopLoss == 0 {
		stopLoss = req.StopLossLimit
	}
	if req.StopLossVal > 0 {
		curSLPrice = enterPrice - req.StopLossVal*dirFlag
	} else if stopLoss != 0 {
		curSLPrice = stopLoss
	}
	if curSLPrice < 0 {
		curSLPrice = enterPrice * 0.001
	}
	return curSLPrice
}

func (s *StratJob) resolveTakeProfitPrice(req *EnterReq, enterPrice, dirFlag float64) float64 {
	var curTPPrice float64
	if s.Strat != nil {
		if tp := s.absThreshold("TakeProfit", s.Strat.TakeProfit); tp > 0 {
			curTPPrice = enterPrice * (1 + tp*dirFlag)
		}
	}
	req.TakeProfitVal = s.absThreshold("TakeProfitVal", req.TakeProfitVal)
	takeProfit := req.TakeProfit
	if req.TakeProfitLimit > 0 && takeProfit == 0 {
		takeProfit = req.TakeProfitLimit
	}
	if req.TakeProfitVal > 0 {
		curTPPrice = enterPrice + req.TakeProfitVal*dirFlag
	} else if takeProfit != 0 {
		curTPPrice = takeProfit
	}
	if curTPPrice < 0 {
		curTPPrice = enterPrice * 0.001
	}
	return curTPPrice
}

func (s *StratJob) submitExit(req *ExitReq) *errs.Error {
	if err := s.refusedByPlan("CloseOrders"); err != nil {
		return err
	}
	doLog := !s.IsWarmUp() && req != nil && req.Log
	var q *ExitReq
	if doLog {
		q = req.Clone()
	}
	err := s.closeOrders(req)
	if err != nil && req != nil && s.observesRequests() {
		s.observeOrderRequest(nil, req, nil, err.Short())
	}
	if err != nil && q != nil {
		fields := append(q.GetZapFields(s), zap.String("error", err.Short()))
		s.rtCore().Log().Warn("CloseOrders fail", fields...)
	}
	return err
}

func (s *StratJob) closeOrders(req *ExitReq) *errs.Error {
	if req == nil {
		return errs.NewMsgNoStack(errs.CodeParamRequired, "req cannot be nil")
	}
	if s.Orders().Count(Side(req.Dirt)) == 0 {
		s.observeOrderRequest(nil, req, nil, "no_position")
		return nil
	}
	if req.Tag == "" {
		return errs.NewMsgNoStack(errs.CodeParamRequired, "tag is required")
	}
	if req.StratName == "" {
		req.StratName = s.Strat.Name
	}
	if req.ExitRate > 1 {
		return errs.NewMsgNoStack(errs.CodeParamInvalid, "ExitRate shoud in (0, 1], current: %f", req.ExitRate)
	} else if req.ExitRate == 0 {
		req.ExitRate = 1
	}
	if req.Limit > 0 && req.OrderType == 0 {
		req.OrderType = core.OrderTypeLimit
	}
	if req.Limit > 0 {
		if !core.IsLimitOrder(req.OrderType) {
			return errs.NewMsgNoStack(errs.CodeParamInvalid, "`ExitReq.Limit` is invalid for Market order")
		}
		snapshot := JobEngine{s}.ExecutionSnapshot()
		hasLong := len(snapshot.LongOrders) > 0
		hasShort := len(snapshot.ShortOrders) > 0
		if req.Dirt == core.OdDirtBoth {
			if hasLong && hasShort {
				return errs.NewMsgNoStack(errs.CodeParamInvalid, "`ExitReq.Dirt` is required with long & short positions")
			} else if hasLong {
				req.Dirt = core.OdDirtLong
			} else if hasShort {
				req.Dirt = core.OdDirtShort
			}
		}
		if req.Limit > 0 && req.OrderType == core.OrderTypeLimitMaker {
			odSide := ""
			if req.Dirt == core.OdDirtLong {
				odSide = banexg.OdSideSell
			} else if req.Dirt == core.OdDirtShort {
				odSide = banexg.OdSideBuy
			}
			var curPrice float64
			if snapshot.IsWarmUp {
				curPrice = s.Env.Close.Get(0)
			} else {
				curPrice = s.currentPrice(odSide)
			}
			// Without a current price (-1) nothing says which side of the market the limit is on: it stays the
			// post-only exit that was asked for. Reading it as a stop would replace the protective one with the
			// take profit of a short.
			known := curPrice > 0
			sl := &ormo.ExitTrigger{
				Price: req.Limit,
				Limit: req.Limit,
				Tag:   req.Tag,
			}
			if known && req.Dirt == core.OdDirtShort && req.Limit > curPrice {
				// 平空买入，价格更高，立刻成交，maker 改为限价止损
				return s.exitAsStop(req, sl, snapshot.ShortOrders)
			} else if known && req.Dirt != core.OdDirtShort && req.Limit < curPrice {
				// 平多卖出，价格更低，立刻成交，maker 改为限价止损
				return s.exitAsStop(req, sl, snapshot.LongOrders)
			}
		}
	}
	if s.enqueueExit(req) {
		if s.IsLive() {
			s.rtCore().Log().Info("CloseOrders", req.GetZapFields(s)...)
		}
	}
	return nil
}

// exitAsStop turns a maker exit that would fill at once into a limit stop of each order. It never loosens
// protection: an order that already holds a stop at a level at least as protective keeps it, and that is reported.
// An order that refuses the stop (wrong side of the price) is rejected on its own (bad_trigger).
func (s *StratJob) exitAsStop(req *ExitReq, stop *ormo.ExitTrigger, orders []*ormo.InOutOrder) *errs.Error {
	var set, kept []*ormo.InOutOrder
	refused := ""
	for _, od := range orders {
		if cur := od.GetStopLoss(); cur != nil && cur.ExitTrigger != nil && cur.Price > 0 &&
			(od.Short && cur.Price <= stop.Price || !od.Short && cur.Price >= stop.Price) {
			kept = append(kept, od)
			s.reportStopKept(od, cur.Price, stop.Price)
			continue
		}
		if err := od.SetStopLoss(stop); err != nil {
			if err.Code != errs.CodeParamInvalid {
				return err
			}
			s.rejectExitTrigger(req, od, err)
			refused = RejectBadTrigger
			continue
		}
		set = append(set, od)
	}
	if len(kept) > 0 {
		s.observeOrderRequest(nil, req, kept, "tighter_stop_kept")
	}
	if len(set) > 0 || len(kept) == 0 {
		if len(set) > 0 {
			refused = ""
		}
		s.observeOrderRequest(nil, req, set, refused)
	}
	return nil
}

func (s *StratJob) reportStopKept(od *ormo.InOutOrder, current, requested float64) {
	if !s.IsLive() {
		return
	}
	s.rtCore().Log().Warn("maker exit would loosen the stop; the current one stays", zap.Int64("order_id", od.ID),
		zap.Float64("stop", current), zap.Float64("requested", requested))
	id := strconv.FormatInt(od.ID, 10)
	botstatus.Set(botstatus.StopEditFailed, id, fmt.Sprintf("order %d: an exit would have loosened the stop loss; the current one stays", od.ID),
		map[string]any{"order_id": id, "action": "stop_loss", "protective": true, "reason": "looser_than_current", "stop_price": current, "requested_price": requested})
}

/*
avgVolume
Calculate the average trading volume of the latest num candlesticks
计算最近num个K线的平均成交量
*/
func (s *StratJob) avgVolume(num int) float64 {
	arr := s.Env.Volume.Range(0, num)
	if len(arr) == 0 {
		return 0
	}
	sumVal := float64(0)
	for _, val := range arr {
		sumVal += val
	}
	return sumVal / float64(len(arr))
}

/*
Calculate the current order and the drawdown distance from maximum profit
Return: Withdrawal ratio after profit, entry price, maximum profit margin
计算当前订单，距离最大盈利的回撤
返回：盈利后回撤比例，入场价格，最大利润率
*/
func (s *StratJob) getMaxTp(od *ormo.InOutOrder) (float64, float64, float64) {
	entPrice := od.Enter.Average
	if entPrice == 0 {
		entPrice = od.InitPrice
	}
	exmPrice, ok := s.tpMaxs[od.ID]
	if !ok {
		exmPrice = od.InitPrice
	}
	var cmp func(float64, float64) float64
	var price float64
	if od.Short {
		price = s.Env.Low.Get(0)
		cmp = func(f float64, f2 float64) float64 {
			return min(f, f2)
		}
	} else {
		price = s.Env.High.Get(0)
		cmp = func(f float64, f2 float64) float64 {
			return max(f, f2)
		}
	}
	exmPrice = cmp(exmPrice, price)
	if s.tpMaxs == nil {
		s.tpMaxs = make(map[int64]float64)
	}
	s.tpMaxs[od.ID] = exmPrice
	maxTPVal := math.Abs(exmPrice - entPrice)
	maxChg := maxTPVal / entPrice
	if stats.EqualNearly(maxTPVal, 0.0) {
		return 0, entPrice, maxChg
	}
	backVal := math.Abs(exmPrice - s.Env.Close.Get(0))
	return backVal / maxTPVal, entPrice, maxChg
}

func CalcDrawDownExitRate(maxChg float64) float64 {
	var rate float64
	switch {
	case maxChg > 0.1:
		rate = 0.15
	case maxChg > 0.04:
		rate = 0.17
	case maxChg > 0.025:
		rate = 0.25
	case maxChg > 0.015:
		rate = 0.37
	case maxChg > 0.007:
		rate = 0.5
	default:
		rate = 0
	}
	return rate
}

func (s *StratJob) getDrawDownExitPrice(od *ormo.InOutOrder) float64 {
	_, entPrice, exmChg := s.getMaxTp(od)
	var stopRate = float64(-1)
	if s.Strat.GetDrawDownExitRate != nil {
		stopRate = s.Strat.GetDrawDownExitRate(s, od, exmChg)
	}
	if stopRate < 0 {
		// 如果策略返回负数，则表示使用默认算法
		stopRate = CalcDrawDownExitRate(exmChg)
	}
	if stats.EqualNearly(stopRate, 0) {
		return 0
	}
	odDirt := 1.0
	if od.Short {
		odDirt = -1
	}
	return entPrice * (1 + exmChg*(1-stopRate)*odDirt)
}

/*
drawDownExit
Check whether the tracking profit check has reached the drawdown threshold. If it exceeds the threshold, exit. This method is called by the system
按跟踪止盈检查是否达到回撤阈值，超出则退出，此方法由系统调用
*/
func (s *StratJob) drawDownExit(od *ormo.InOutOrder) *ExitReq {
	spVal := s.getDrawDownExitPrice(od)
	if spVal == 0 {
		return nil
	}
	curPrice := s.Env.Close.Get(0)
	odDirt := 1.0
	if od.Short {
		odDirt = -1
	}
	if (spVal-curPrice)*odDirt >= 0 {
		return &ExitReq{Tag: core.ExitTagDrawDown, OrderID: od.ID}
	}
	_ = od.SetStopLoss(&ormo.ExitTrigger{
		Price: spVal,
		Tag:   core.ExitTagDrawDown,
	})
	return nil
}

/*
customExit
Check if the order needs to be exited, this method is called by the system
检查订单是否需要退出，此方法由系统调用
*/
func (s *StratJob) customExit(od *ormo.InOutOrder) (*ExitReq, *errs.Error) {
	var req *ExitReq
	if s.Strat.OnCheckExit != nil {
		if opts := s.Strat.OnCheckExit(s, od); opts != nil {
			var err *errs.Error
			if req, err = buildExitReq(opts); err != nil {
				return nil, err
			}
			req.OrderID = od.ID
			if od.Short {
				req.Dirt = core.OdDirtShort
			} else {
				req.Dirt = core.OdDirtLong
			}
		}
	}
	if req == nil && s.Strat.DrawDownExit && od.Status >= ormo.InOutStatusFullEnter {
		// 只对已完全入场的订单启用回撤平仓
		req = s.drawDownExit(od)
	}
	var err *errs.Error
	if req != nil {
		err = s.submitExit(req)
	}
	return req, err
}

/*
Position
Retrieve the position size and return a multiple based on the benchmark amount.
获取仓位大小，返回基于基准金额的倍数。
side Long/Short/Both
enterTag 入场标签，可为空
*/
func (s *StratJob) Position(side Side, enterTag string) float64 {
	var totalCost float64
	orders := s.Orders().List(side)
	for _, od := range orders {
		if enterTag != "" && od.EnterTag != enterTag {
			continue
		}
		totalCost += od.HoldCost()
	}
	return totalCost / s.Strat.GetStakeAmount(s)
}

func (v JobOrders) AvgPrice(side Side, enterTag string) float64 {
	s := v.j
	var totalCost, totalAmount float64
	if side == Both {
		panic("`side` for AvgPrice must be strat.Long or strat.Short")
	}
	orders := s.Orders().List(side)
	for _, od := range orders {
		if enterTag != "" && od.EnterTag != enterTag {
			continue
		}
		totalCost += od.HoldCost()
		totalAmount += od.HoldAmount()
	}
	if totalAmount > 0 && len(orders) > 0 {
		return odvalue.AveragePrice(orders[0], totalCost, totalAmount)
	}
	return 0
}

// List returns the open orders of a side (Both: long and short).
func (v JobOrders) List(side Side) []*ormo.InOutOrder {
	s := v.j
	snapshot := JobEngine{s}.ExecutionSnapshot()
	if side == Short {
		return snapshot.ShortOrders
	} else if side == Long {
		return snapshot.LongOrders
	} else {
		res := make([]*ormo.InOutOrder, 0, len(snapshot.ShortOrders)+len(snapshot.LongOrders))
		res = append(res, snapshot.ShortOrders...)
		res = append(res, snapshot.LongOrders...)
		return res
	}
}

// PendingEntries is the number of entry requests this job has queued (Enter calls) that the engine has not
// submitted yet; it is 0 at the start of a callback unless an earlier callback of the same bar queued one.
func (v JobOrders) PendingEntries() int {
	s := v.j
	state := s.executionState()
	state.Mu.Lock()
	n := len(s.entrys)
	state.Mu.Unlock()
	return n
}

// PendingExits is the number of exit requests this job has queued (Exit calls) that the engine has not
// submitted yet.
func (v JobOrders) PendingExits() int {
	s := v.j
	state := s.executionState()
	state.Mu.Lock()
	n := len(s.exits)
	state.Mu.Unlock()
	return n
}

// Count returns the number of open orders of a side (Both: long and short).
func (v JobOrders) Count(side Side) int {
	s := v.j
	snapshot := JobEngine{s}.ExecutionSnapshot()
	if side == Long {
		return len(snapshot.LongOrders)
	} else if side == Short {
		return len(snapshot.ShortOrders)
	} else {
		return len(snapshot.LongOrders) + len(snapshot.ShortOrders)
	}
}

func (JobOrders) AvgCost(odList ...*ormo.InOutOrder) float64 {
	if len(odList) == 0 {
		return 0
	}
	totalCost := float64(0)
	totalAmt := float64(0)
	for _, od := range odList {
		totalCost += od.EnterCost()
		totalAmt += od.Enter.Filled
	}
	if totalAmt == 0 {
		return 0
	}
	return odvalue.AveragePrice(odList[0], totalCost, totalAmt)
}

func (f JobFeeds) TmpEnv(stamp int64, o, h, l, c, v, quote, buyVolume float64, tradeNum int64) *ta.BarEnv {
	s := f.j
	envKey := Key(s.Ins, s.TimeFrame)
	var e *ta.BarEnv
	host := s.host()
	if host != nil {
		e = host.TmpEnv(envKey, s.Env.Clone)
	} else {
		// A job without strategy state has no registry to keep the temporary
		// environment in; it gets a private clone of its own environment.
		e = s.Env.Clone()
	}
	if e.TimeStop < stamp {
		// update on new data
		barMs := utils2.AlignTfMSecs(stamp, e.TFMSecs)
		if barMs > e.TimeStart && barMs == s.Env.TimeStop {
			// enter new kline
			e = s.Env.Clone()
			if host != nil {
				host.SetTmpEnv(envKey, e)
			}
			e.OnBar2(barMs, stamp, o, o, o, o, 0, 0, 0, 0)
		} else {
			e.ResetTo(s.Env)
		}
		h1, l1 := e.High.Get(0), e.Low.Get(0)
		if h1 < h {
			e.High.Data[len(e.High.Data)-1] = h
		}
		if l1 > l {
			e.Low.Data[len(e.Low.Data)-1] = l
		}
		e.Close.Data[len(e.Close.Data)-1] = c
		e.Volume.Data[len(e.Volume.Data)-1] = v
		e.Quote.Data[len(e.Quote.Data)-1] = quote
		e.BuyVolume.Data[len(e.BuyVolume.Data)-1] = buyVolume
		e.TradeNum.Data[len(e.TradeNum.Data)-1] = float64(tradeNum)
		e.TimeStop = stamp
	}
	return e
}

func (s *StratJob) setAllExitTrigger(side Side, key string, args *ormo.ExitTrigger) *errs.Error {
	if s.Orders().Count(side) == 0 {
		return nil
	}
	snapshot := JobEngine{s}.ExecutionSnapshot()
	if side == Both && len(snapshot.LongOrders) > 0 && len(snapshot.ShortOrders) > 0 {
		panic(fmt.Sprintf("%v SetAll%s.side should be Long/Short when both long/short orders exists!", s.Strat.Name, key))
	}
	odList := s.Orders().List(side)
	if args == nil {
		// 取消所有止盈或止损
		for _, od := range odList {
			_ = od.SetExitTrigger(key, nil, 0)
		}
		return nil
	}
	var entOds = make([]*ormo.InOutOrder, 0, len(odList))
	var position float64
	setAll := args.Rate <= 0 || args.Rate >= 1
	markLocal := func(od *ormo.InOutOrder) {
		if key == ormo.OdInfoStopLoss && s.localStopLoss() {
			od.SetInfo(ormo.OdInfoLocalStopLoss, "1")
		} else if key == ormo.OdInfoTakeProfit && s.localTakeProfit() {
			od.SetInfo(ormo.OdInfoLocalTakeProfit, "1")
		}
	}
	for _, od := range odList {
		if od.Status >= ormo.InOutStatusPartEnter && od.Status <= ormo.InOutStatusPartExit {
			if setAll {
				markLocal(od)
				err := od.SetExitTrigger(key, args, 0)
				if err != nil {
					return err
				}
			} else {
				entOds = append(entOds, od)
				position += od.HoldAmount()
			}
		}
	}
	if setAll || len(entOds) == 0 {
		return nil
	}
	setPos := position * args.Rate
	for _, od := range entOds {
		size := od.HoldAmount()
		if size < core.AmtDust {
			continue
		}
		if setPos < core.AmtDust {
			_ = od.SetExitTrigger(key, nil, 0)
		} else {
			markLocal(od)
			if setPos >= size+core.AmtDust {
				err := od.SetExitTrigger(key, &ormo.ExitTrigger{
					Price: args.Price,
					Limit: args.Limit,
					Tag:   args.Tag,
				}, 0)
				if err != nil {
					return err
				}
				setPos -= size
			} else {
				err := od.SetExitTrigger(key, &ormo.ExitTrigger{
					Price: args.Price,
					Limit: args.Limit,
					Rate:  setPos / size,
					Tag:   args.Tag,
				}, 0)
				if err != nil {
					return err
				}
				setPos = 0
			}
		}
	}
	return nil
}

func (v JobOrders) SetStopLoss(side Side, args *ormo.ExitTrigger) *errs.Error {
	s := v.j
	if err := s.refusedByPlan("SetAllStopLoss"); err != nil {
		return err
	}
	return s.setAllExitTrigger(side, ormo.OdInfoStopLoss, args)
}

func (v JobOrders) SetTakeProfit(side Side, args *ormo.ExitTrigger) *errs.Error {
	s := v.j
	if err := s.refusedByPlan("SetAllTakeProfit"); err != nil {
		return err
	}
	return s.setAllExitTrigger(side, ormo.OdInfoTakeProfit, args)
}

// Expected rejection of a strategy that keeps asking while opening is switched off. Capturing a call
// stack per bar (errs.NewMsg) cost more than the matching itself, so the errors are built once, stackless, and
// returned as is. Callers must not wrap or modify them.
var openDisabledErr = stacklessErr(errs.CodeParamInvalid, "open order disabled")

func errOpenDisabled() *errs.Error { return openDisabledErr }

func stacklessErr(code int, msg string) *errs.Error {
	return errs.NewMsgNoStack(code, "%s", msg)
}

func (s *StratJob) observesRequests() bool {
	h := s.host()
	return h != nil && h.ObservesRequests()
}

// observeOrderRequest hands a resolved request to the engine's observer (back-test recorders); warm-up requests are not observed.
func (s *StratJob) observeOrderRequest(entry *EnterReq, exit *ExitReq, orders []*ormo.InOutOrder, rejection string) {
	if h := s.host(); h != nil && h.ObservesRequests() && !s.IsWarmUp() {
		h.ObserveRequest(s, entry, exit, orders, rejection)
	}
}
