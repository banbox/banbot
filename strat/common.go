package strat

import (
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

type FuncMakeStrat = func(pol *config.RunPolicyConfig) *TradeStrat

// stratFactories is the process-wide static strategy registration table
// (code registration, not runtime state). Every State snapshots it at
// construction and owns its own strategy instances and caches.
var (
	stratFactories = make(map[string]FuncMakeStrat)
	stratMakeMu    sync.RWMutex
)

// CheckPolicy validates pol against the static registration table without any
// Runtime: it builds the strategy in a throwaway State and merges the
// hyper-parameter definitions and refine_tf default declared by the factory
// into pol, so callers can read pol.HyperParams() afterwards.
func CheckPolicy(pol *config.RunPolicyConfig) *errs.Error {
	if pol == nil {
		return errs.NewMsg(core.ErrBadConfig, "run policy is required")
	}
	stgy, err := NewState().NewStrategyChecked(pol)
	if err != nil {
		return err
	}
	if stgy != nil {
		if stgy.Policy != nil && stgy.Policy != pol {
			pol.MergeDefsFrom(stgy.Policy)
		}
		if pol.RefineTF == nil && stgy.RefineTF != nil {
			pol.RefineTF = stgy.RefineTF
		}
	}
	return nil
}

func isRuntimePanic(recovered any) bool {
	if _, ok := recovered.(runtime.Error); ok {
		return true
	}
	if err, ok := recovered.(error); ok {
		var rtErr runtime.Error
		if errors.As(err, &rtErr) {
			return true
		}
	}
	if text, ok := recovered.(string); ok {
		trimmed := strings.TrimSpace(text)
		if strings.HasPrefix(trimmed, "runtime error:") || strings.HasPrefix(trimmed, "sync:") {
			return true
		}
	}
	return false
}

func invokeStratFactory(makeFn FuncMakeStrat, pol *config.RunPolicyConfig) (stgy *TradeStrat, badParam *config.BadParamError) {
	defer func() {
		recovered := recover()
		if recovered == nil {
			return
		}
		if isRuntimePanic(recovered) {
			panic(recovered)
		}
		badParam = config.CoerceBadParamError(pol, recovered)
	}()
	stgy = makeFn(pol)
	return
}

//func loadNative(stratName string) *TradeStrat {
//	filePath := path.Join(config.GetStratDir(), stratName+".o")
//	_, err := os.Stat(filePath)
//	nameVar := zap.String("name", stratName)
//	if err != nil {
//		log.Error("strategy not found", zap.String("path", filePath), zap.Error(err))
//		return nil
//	}
//	linker, err := goloader.ReadObj(filePath, stratName)
//	if err != nil {
//		log.Error("strategy load fail, package is `main`?", nameVar, zap.Error(err))
//		return nil
//	}
//	symPtr := make(map[string]uintptr)
//	err = goloader.RegSymbol(symPtr)
//	if err != nil {
//		log.Error("strategy read symbol fail", nameVar, zap.Error(err))
//		return nil
//	}
//	regLoaderTypes(symPtr)
//	module, err := goloader.Load(linker, symPtr)
//	if err != nil {
//		log.Error("strategy load module fail", nameVar, zap.Error(err))
//		return nil
//	}
//	keys := zap.String("keys", strings.Join(utils.KeysOfMap(module.Syms), ","))
//	prefix := stratName + "."
//	// 加载Main
//	mainPath := prefix + "Main"
//	mainPtr := GetModuleItem(module, mainPath)
//	if mainPtr == nil {
//		log.Error("module item not found", zap.String("p", mainPath), keys)
//		return nil
//	}
//	runFunc := *(*func() *TradeStrat)(mainPtr)
//	stagy := runFunc()
//	stagy.Name = stratName
//	// 这里不能卸载，卸载后结构体的嵌入函数无法调用
//	// module.Unload()
//	return stagy
//}
//
//func GetModuleItem(module *goloader.CodeModule, itemPath string) unsafe.Pointer {
//	main, ok := module.Syms[itemPath]
//	if !ok || main == 0 {
//		return nil
//	}
//	mainPtr := (uintptr)(unsafe.Pointer(&main))
//	return unsafe.Pointer(&mainPtr)
//}
//
//func regLoaderTypes(symPtr map[string]uintptr) {
//	goloader.RegTypes(symPtr, &ta.BarEnv{}, &ta.Series{}, &ta.CrossLog{}, &ta.XState{}, ta.Cross, ta.Sum, ta.SMA,
//		ta.EMA, ta.EMABy, ta.RMA, ta.RMABy, ta.TR, ta.ATR, ta.MACD, ta.MACDBy, ta.RSI, ta.Highest, ta.Lowest, ta.KDJ,
//		ta.KDJBy, ta.StdDev, ta.StdDevBy, ta.BBANDS, ta.TD, &ta.AdxState{}, ta.ADX, ta.ROC, ta.HeikinAshi)
//	stgy := &TradeStrat{}
//	goloader.RegTypes(symPtr, stgy, stgy.OnPairInfos, stgy.OnStartUp, stgy.OnBar, stgy.OnInfoBar, stgy.OnWsTrades,
//		stgy.OnCheckExit, stgy.GetDrawDownExitRate, stgy.PickTimeFrame, stgy.OnShutDown)
//	job := &StratJob{}
//	goloader.RegTypes(symPtr, job, job.OpenOrder)
//	goloader.RegTypes(symPtr, &PairSub{}, &EnterReq{}, &ExitReq{})
//}

func (q *EnterReq) Clone() *EnterReq {
	res := &EnterReq{
		CommandID:       q.CommandID,
		Rolled:          q.Rolled,
		SignalSid:       q.SignalSid,
		Tag:             q.Tag,
		StratName:       q.StratName,
		Short:           q.Short,
		OrderType:       q.OrderType,
		Limit:           q.Limit,
		Stop:            q.Stop,
		OCOGroup:        q.OCOGroup,
		CostRate:        q.CostRate,
		RiskRate:        q.RiskRate,
		LegalCost:       q.LegalCost,
		Leverage:        q.Leverage,
		Amount:          q.Amount,
		StopLossVal:     q.StopLossVal,
		StopLoss:        q.StopLoss,
		StopLossLimit:   q.StopLossLimit,
		StopLossRate:    q.StopLossRate,
		StopLossTag:     q.StopLossTag,
		ActivationPrice: q.ActivationPrice,
		CallbackPct:     q.CallbackPct,
		TakeProfitVal:   q.TakeProfitVal,
		TakeProfit:      q.TakeProfit,
		TakeProfitLimit: q.TakeProfitLimit,
		TakeProfitRate:  q.TakeProfitRate,
		TakeProfitTag:   q.TakeProfitTag,
		StopBars:        q.StopBars,
		ClientID:        q.ClientID,
		Log:             q.Log,
	}
	if q.TakeProfits != nil {
		res.TakeProfits = make([]TakeProfitTarget, len(q.TakeProfits))
		copy(res.TakeProfits, q.TakeProfits)
	}

	// 深度复制map字段Infos
	if q.Infos != nil {
		res.Infos = make(map[string]string, len(q.Infos))
		for k, v := range q.Infos {
			res.Infos[k] = v
		}
	}
	return res
}

func (q *EnterReq) GetZapFields(s *StratJob, fields ...zap.Field) []zap.Field {
	dirt := "long"
	if q.Short {
		dirt = "short"
	}
	stgName := q.StratName
	if stgName == "" && s != nil {
		stgName = s.Strat.Name
	}
	fields = append(fields, zap.String("strat", stgName), zap.String("tag", q.Tag),
		zap.String("dirt", dirt))
	if s != nil {
		fields = append(fields, zap.String("acc", s.Account),
			zap.String("pair", s.Ins.Symbol), zap.String("tf", s.TimeFrame))
	}
	if q.OrderType != core.OrderTypeEmpty {
		odType, _ := core.OdTypeMap[q.OrderType]
		if odType != "" {
			fields = append(fields, zap.String("odType", odType))
		}
	}
	if q.Limit != 0 {
		fields = append(fields, zap.Float64("limit", q.Limit))
	}
	if q.Stop != 0 {
		fields = append(fields, zap.Float64("trigger", q.Stop))
	}
	if q.OCOGroup != "" {
		fields = append(fields, zap.String("ocoGroup", q.OCOGroup))
	}
	if q.CostRate > 0 && q.CostRate < 1 {
		fields = append(fields, zap.Float64("costRate", q.CostRate))
	}
	if q.RiskRate > 0 {
		fields = append(fields, zap.Float64("riskRate", q.RiskRate))
	}
	if q.LegalCost > 0 {
		fields = append(fields, zap.Float64("cost", q.LegalCost))
	}
	if q.Leverage > 0 {
		fields = append(fields, zap.Float64("leverage", q.Leverage))
	}
	if q.Amount > 0 {
		fields = append(fields, zap.Float64("amt", q.Amount))
	}
	if q.StopLossVal > 0 {
		fields = append(fields, zap.Float64("slVal", q.StopLossVal))
	} else if q.StopLoss > 0 {
		fields = append(fields, zap.Float64("sl", q.StopLoss))
	}
	if q.CallbackPct > 0 {
		fields = append(fields, zap.Float64("callbackPct", q.CallbackPct))
	}
	if q.TakeProfitVal > 0 {
		fields = append(fields, zap.Float64("tpVal", q.TakeProfitVal))
	} else if q.TakeProfit > 0 {
		fields = append(fields, zap.Float64("tp", q.TakeProfit))
	}
	if len(q.TakeProfits) > 0 {
		fields = append(fields, zap.Any("tps", q.TakeProfits))
	}
	if q.StopBars > 0 {
		fields = append(fields, zap.Int("stopBars", q.StopBars))
	}
	if q.ClientID != "" {
		fields = append(fields, zap.String("clientId", q.ClientID))
	}
	if len(q.Infos) > 0 {
		fields = append(fields, zap.Any("info", q.Infos))
	}
	return fields
}

func (q *ExitReq) Clone() *ExitReq {
	res := &ExitReq{
		CommandID:  q.CommandID,
		Tag:        q.Tag,
		StratName:  q.StratName,
		EnterTag:   q.EnterTag,
		Dirt:       q.Dirt,
		OrderType:  q.OrderType,
		Limit:      q.Limit,
		ExitRate:   q.ExitRate,
		Amount:     q.Amount,
		OrderID:    q.OrderID,
		UnFillOnly: q.UnFillOnly,
		FilledOnly: q.FilledOnly,
		Force:      q.Force,
	}
	return res
}

func (q *ExitReq) GetZapFields(s *StratJob, fields ...zap.Field) []zap.Field {
	stgName := q.StratName
	if stgName == "" && s != nil {
		stgName = s.Strat.Name
	}
	fields = append(fields, zap.String("strat", stgName), zap.String("tag", q.Tag))
	if s != nil {
		fields = append(fields, zap.String("acc", s.Account),
			zap.String("pair", s.Ins.Symbol), zap.String("tf", s.TimeFrame))
	}

	if q.Dirt != 0 {
		fields = append(fields, zap.Int("dirt", q.Dirt))
	}
	if q.EnterTag != "" {
		fields = append(fields, zap.String("entTag", q.EnterTag))
	}
	if q.OrderType != core.OrderTypeEmpty {
		odType, _ := core.OdTypeMap[q.OrderType]
		if odType != "" {
			fields = append(fields, zap.String("odType", odType))
		}
	}
	if q.Limit != 0 {
		fields = append(fields, zap.Float64("limit", q.Limit))
	}
	if q.ExitRate > 0 && q.ExitRate < 1 {
		fields = append(fields, zap.Float64("exitRate", q.ExitRate))
	}
	if q.Amount > 0 {
		fields = append(fields, zap.Float64("amt", q.Amount))
	}
	if q.OrderID != 0 {
		fields = append(fields, zap.Int64("orderId", q.OrderID))
	}
	if q.UnFillOnly {
		fields = append(fields, zap.Int("unFillOnly", 1))
	}
	if q.FilledOnly {
		fields = append(fields, zap.Int("fillOnly", 1))
	}
	if q.Force {
		fields = append(fields, zap.Int("force", 1))
	}
	return fields
}

func (s *StratJob) UpdateOrders(curOrders []*ormo.InOutOrder) {
	if s.recordInspectEffect("UpdateOrders") {
		return
	}
	state := s.executionState()
	state.mu.Lock()
	defer state.mu.Unlock()
	s.LongOrders = nil
	s.ShortOrders = nil
	enteredNum := 0
	// only a continuous instrument owns orders signalled onto other (contract) symbols; any other job owns just
	// the orders on its own symbol, so the Info lookup of SignalSymbol is needed only for those
	ownOnly := !s.Ins.Combined
	for _, od := range curOrders {
		if od.Timeframe != s.TimeFrame || od.Strategy != s.Strat.Name {
			continue
		}
		if ownOnly && od.Symbol != s.Ins.Symbol {
			continue
		}
		if od.SignalSymbol() == s.Ins.Symbol {
			if od.Status >= ormo.InOutStatusPartEnter && od.Status <= ormo.InOutStatusPartExit {
				enteredNum += 1
			}
			if od.Short {
				s.ShortOrders = append(s.ShortOrders, od)
			} else {
				s.LongOrders = append(s.LongOrders, od)
			}
		}
	}
	s.OrderNum = len(s.LongOrders) + len(s.ShortOrders)
	s.EnteredNum = enteredNum
}

func (s *StratJob) InitBar(curOrders []*ormo.InOutOrder) {
	if s.recordInspectEffect("InitBar") {
		return
	}
	s.observeIntradayEnvBar()
	checkMS := s.runtimeTimeMS()
	lastBarMS := s.Env.TimeStop
	state := s.executionState()
	state.mu.Lock()
	s.CheckMS = checkMS
	s.LastBarMS = lastBarMS
	isWarmUp := s.IsWarmUp
	orderNum := s.OrderNum
	state.mu.Unlock()
	if s.fin != finNone {
		// a job whose main bar arrives without SetData (OnBar strategies) advances its views here
		s.advanceFin(lastBarMS, isWarmUp)
	}
	if isWarmUp {
		state.mu.Lock()
		s.LongOrders = nil
		s.ShortOrders = nil
		state.mu.Unlock()
	} else if orderNum > 0 || s.runtimeLive() {
		// 针对实盘，重启后OrderNum状态重置，本地未平仓订单无法更新到StratJob中，这里每次都检查
		s.UpdateOrders(curOrders)
	}
	if s.runtimeLive() && !isWarmUp {
		// print warning before clear
		enters, exits := s.DrainOrderRequests()
		for i, q := range enters {
			fields := q.GetZapFields(s)
			fields = append(fields, zap.Int("i", i))
			s.runtimeCore.Log().Warn("ignore unhandle Entry", fields...)
		}
		for i, q := range exits {
			fields := q.GetZapFields(s)
			fields = append(fields, zap.Int("i", i))
			s.runtimeCore.Log().Warn("ignore unhandle Exit", fields...)
		}
	} else {
		_, _ = s.DrainOrderRequests()
	}
}

func CheckCustomExits(job *StratJob) *errs.Error {
	orders := job.GetOrders(0)
	for _, od := range orders {
		if od.Status >= ormo.InOutStatusFullEnter && od.CanClose() {
			_, err := job.customExit(od)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

/*
GetJobs 返回：pair_tf: [stratID]StratJob
*/

// GetHistOrdersWithState filters the in-memory history owned by an explicit
// runtime.
func GetHistOrdersWithState(state *ormo.OrderState, args ormo.GetHistOrdersArgs) ([]*ormo.InOutOrder, *errs.Error) {
	if state == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "order state is required")
	}
	pairMap := make(map[string]bool, len(args.Pairs))
	for _, pair := range args.Pairs {
		pairMap[pair] = true
	}
	sidMap := make(map[int32]bool, len(args.Sids))
	for _, sid := range args.Sids {
		sidMap[sid] = true
	}
	orders := make([]*ormo.InOutOrder, 0)
	for _, od := range state.HistoricalOrders() {
		if od == nil {
			continue
		}
		if args.TaskID > 0 && od.TaskID != args.TaskID {
			continue
		}
		if args.Strategy != "" && od.Strategy != args.Strategy {
			continue
		}
		if len(args.Pairs) > 0 && !pairMap[od.Symbol] {
			continue
		}
		if len(args.Sids) > 0 && !sidMap[int32(od.Sid)] {
			continue
		}
		if args.TimeFrame != "" && od.Timeframe != args.TimeFrame {
			continue
		}
		if args.Dirt == core.OdDirtLong && od.Short || args.Dirt == core.OdDirtShort && !od.Short {
			continue
		}
		if args.EnterTag != "" && od.EnterTag != args.EnterTag || args.ExitTag != "" && od.ExitTag != args.ExitTag {
			continue
		}
		if args.CloseAfter > 0 && od.ExitAt < args.CloseAfter || args.CloseBefore > 0 && od.ExitAt >= args.CloseBefore {
			continue
		}
		orders = append(orders, od)
	}
	slices.SortFunc(orders, func(a, b *ormo.InOutOrder) int {
		return int(a.ID - b.ID)
	})
	if args.AfterID > 0 {
		orders = slices.DeleteFunc(orders, func(od *ormo.InOutOrder) bool { return od.ID <= int64(args.AfterID) })
	} else if args.AfterID < 0 {
		target := int64(-args.AfterID)
		filtered := make([]*ormo.InOutOrder, 0, len(orders))
		for i := len(orders) - 1; i >= 0; i-- {
			if orders[i].ID < target {
				filtered = append(filtered, orders[i])
			}
		}
		orders = filtered
	}
	if !args.IDAsc {
		slices.Reverse(orders)
	}
	if args.Limit > 0 && len(orders) > args.Limit {
		orders = orders[:args.Limit]
	}
	return orders, nil
}

// CalcJobScoresWithState updates strategy and performance counters owned by
// one runtime, keeping all hot-path state in the supplied concrete receivers.
func CalcJobScoresWithState(strategyState *State, coreState *core.State, orderState *ormo.OrderState,
	account string, sid int32, tf, stgy string,
) *errs.Error {
	if strategyState == nil || coreState == nil || orderState == nil {
		return errs.NewMsg(core.ErrRunTime, "job scores require strategy, core and order state")
	}
	cfg := strategyState.GetStratPerf(sid, stgy)
	if cfg == nil {
		return nil
	}
	orders, err := GetHistOrdersWithState(orderState, ormo.GetHistOrdersArgs{
		TaskID: orderState.GetTaskID(account), Strategy: stgy, TimeFrame: tf,
		Sids: []int32{sid}, Limit: cfg.MaxOdNum,
	})
	if err != nil {
		return err
	}
	totalPft := 0.0
	for _, od := range orders {
		totalPft += od.ProfitRate
	}
	prefKey := core.KeyStratSidTf(stgy, sid, tf)
	coreState.WithPerformance(func(jobPerfs map[string]*core.JobPerf, stratPerfSta map[string]*core.PerfSta) {
		sta := stratPerfSta[stgy]
		if sta == nil {
			sta = &core.PerfSta{}
			stratPerfSta[stgy] = sta
		}
		sta.OdNum++
		if len(orders) < cfg.MinOdNum {
			return
		}
		perf := jobPerfs[prefKey]
		if perf == nil {
			perf = &core.JobPerf{Num: len(orders), TotProfit: totalPft, Score: 1}
			jobPerfs[prefKey] = perf
		} else {
			perf.Num = len(orders)
		}
		prefs := make([]*core.JobPerf, 0)
		for key, item := range jobPerfs {
			if strings.HasPrefix(key, stgy) {
				prefs = append(prefs, item)
			}
		}
		perf.Score = defaultCalcJobScore(cfg, sta, perf, prefs)
	})
	return nil
}

func defaultCalcJobScore(cfg *config.StratPerfConfig, sta *core.PerfSta, p *core.JobPerf, perfs []*core.JobPerf) float64 {
	if len(perfs) < cfg.MinJobNum {
		return 1
	}
	// 按Job总利润分组5档
	if sta.Splits == nil || sta.OdNum-sta.LastGpAt >= len(perfs) {
		// 按总收益率KMeans分组
		perfs = append(perfs, p)
		CalcJobPerfs(cfg, sta, perfs)
		return p.Score
	}
	// 聚类结果依然有效，查找最接近的pref，使用相同的Score
	var near *core.JobPerf
	var minDist = 0.0
	for _, pf := range perfs {
		dist := math.Abs(p.TotProfit - pf.TotProfit)
		if near == nil || dist < minDist {
			near = pf
			minDist = dist
		}
	}
	p.Score = near.Score
	return p.Score
}

func CalcJobPerfs(cfg *config.StratPerfConfig, p *core.PerfSta, perfs []*core.JobPerf) {
	sumProfit := 0.0
	var profits = make([]float64, 0, len(perfs))
	for _, pf := range perfs {
		profits = append(profits, pf.TotProfit)
		sumProfit += math.Abs(pf.TotProfit)
	}
	//Logarithmic processing of returns to make clustering more accurate
	//Map the average positive rate of return to x=9 in log2, ensuring that the logarithmic processing results in an appropriate distribution divergence
	// 对收益率对数处理，使聚类更准确
	// 将平均正收益率固定映射为log2的x=9，确保对数处理后能在合适的分布散度
	avgProfit := sumProfit / float64(len(profits))
	p.Delta = 9 / avgProfit
	for i, val := range profits {
		profits[i] = p.Log2(val)
	}
	res := utils.KMeansVals(profits, 5)
	groups := res.Clusters
	sort.Slice(groups, func(i, j int) bool {
		return groups[i].Center < groups[j].Center
	})
	var maxList = make([]float64, 0, len(groups))
	for _, gp := range groups {
		if len(gp.Items) > 0 {
			maxList = append(maxList, slices.Max(gp.Items))
		}
	}
	// K-means may yield fewer than 5 non-empty clusters when there are few jobs;
	// skip updating splits rather than indexing out of range.
	// 当job较少时K-means可能产生少于5个非空簇，此时跳过更新而不是越界访问
	if len(maxList) < 4 {
		return
	}
	// Calculate the upper and lower bounds of the rate of return for each group
	// 计算每组的收益率上下界
	p.Splits = &[4]float64{maxList[0], maxList[1], maxList[2], maxList[3]}
	p.LastGpAt = p.OdNum
	// Recalculate the weight of each job
	// 重新计算每个job的权重
	idxList := make([]int, 0, len(perfs))
	var totalAdd, goodNum, bestNum = 0.0, 0, 0
	for i, profit := range profits {
		pf := perfs[i]
		gid := p.FindGID(profit)
		if gid == 0 {
			pf.Score = core.PrefMinRate
			totalAdd += 1
		} else if gid == 1 {
			pf.Score = cfg.BadWeight
			totalAdd += 1 - cfg.BadWeight
		} else if gid == 2 {
			pf.Score = cfg.MidWeight
			totalAdd += 1 - cfg.MidWeight
		} else if gid == 3 {
			pf.Score = 1
			goodNum += 1
		} else if gid == 4 {
			pf.Score = 1
			bestNum += 1
		}
		idxList = append(idxList, gid)
	}
	if totalAdd > 0 {
		// Overlay the weight of losses onto profitable jobs
		// 将亏损的权重，叠加到盈利的job上
		totalWeight := float64(goodNum) + float64(bestNum)*2
		unitAdd := totalAdd / totalWeight
		for i, gid := range idxList {
			if gid < 3 {
				continue
			}
			pf := perfs[i]
			pf.Score += unitAdd * (float64(gid) - 2)
		}
	}
}

// FireOdChangeWithState dispatches an order event through one runtime's
// strategy callbacks. A nil state has no subscribers.
func FireOdChangeWithState(state *State, acc string, od *ormo.InOutOrder, evt int) {
	if state == nil {
		return
	}
	state.orderSubLock.Lock()
	// Registration only appends. Dispatch reads the captured ranges without
	// copying the callbacks or modifying their backing arrays.
	subs := state.AccOdSubs[acc]
	subs2 := state.AccOdSubs["*"]
	state.orderSubLock.Unlock()
	fireOdChange(subs, subs2, acc, od, evt)
}

// OrderEventTime returns the exchange timestamp associated with an order
// callback. Callbacks that need the precise event time should read it from
// the order instead of changing the runtime clock.
func OrderEventTime(od *ormo.InOutOrder, evt int) int64 {
	if od == nil {
		return 0
	}
	switch evt {
	case OdChgEnter:
		if od.Enter != nil {
			return od.Enter.CreateAt
		}
	case OdChgEnterFill:
		if od.Enter != nil {
			return od.Enter.UpdateAt
		}
	case OdChgExit:
		if od.Exit != nil {
			return od.Exit.CreateAt
		}
	case OdChgExitFill:
		if od.Exit != nil {
			return od.Exit.UpdateAt
		}
	}
	return 0
}

func fireOdChange(subs, wildcard []FnOdChange, acc string, od *ormo.InOutOrder, evt int) {
	if od == nil {
		return
	}
	for _, cb := range subs {
		cb(acc, od, evt)
	}
	for _, cb := range wildcard {
		cb(acc, od, evt)
	}
}

func AddStratGroup(group string, items map[string]FuncMakeStrat) {
	stratMakeMu.Lock()
	defer stratMakeMu.Unlock()
	for k, v := range items {
		if v == nil {
			panic("strategy factory must not be nil")
		}
		stratFactories[group+":"+k] = v
	}
}

// RegisterStrategy registers one process-wide strategy definition. Strategy
// definitions are immutable during a Runtime; each State snapshots them.
func RegisterStrategy(name string, factory FuncMakeStrat) {
	if name == "" {
		panic("strategy name must not be empty")
	}
	if factory == nil {
		panic("strategy factory must not be nil")
	}
	stratMakeMu.Lock()
	stratFactories[name] = factory
	stratMakeMu.Unlock()
}

// GetStrategyFactory returns a registered process-wide strategy definition.
func GetStrategyFactory(name string) (FuncMakeStrat, bool) {
	stratMakeMu.RLock()
	factory, ok := lookupStratFactoryLocked(nil, stratFactories, name)
	stratMakeMu.RUnlock()
	return factory, ok
}

// StrategyResolver provides strategy factories for a dynamic name prefix such as
// "js:" whose definitions can appear or change after a Runtime was created.
// Resolve is consulted only when the name is not in the factory table.
// Prepare stamps content fingerprints into pol.More before the cache key
// (pol.ID()+pol.ToYaml()) is computed, so a changed definition never hits a
// stale cached TradeStrat. It must not change pol.ID().
type StrategyResolver struct {
	Resolve func(state *State, name string) (FuncMakeStrat, bool)
	Prepare func(state *State, pol *config.RunPolicyConfig)
}

var stratResolvers = make(map[string]StrategyResolver)

// RegisterStrategyResolver registers (or replaces) the resolver of a name prefix.
func RegisterStrategyResolver(prefix string, r StrategyResolver) {
	if prefix == "" || r.Resolve == nil {
		panic("strategy resolver requires prefix and Resolve")
	}
	stratMakeMu.Lock()
	stratResolvers[prefix] = r
	stratMakeMu.Unlock()
}

// lookupStratFactoryLocked requires stratMakeMu to be held (read or write). state is the State asking: a
// dynamic resolver reads its own wiring from it.
func lookupStratFactoryLocked(state *State, table map[string]FuncMakeStrat, name string) (FuncMakeStrat, bool) {
	if fn, ok := table[name]; ok {
		return fn, true
	}
	for prefix, r := range stratResolvers {
		if strings.HasPrefix(name, prefix) {
			if fn, ok := r.Resolve(state, name); ok && fn != nil {
				return fn, true
			}
		}
	}
	return nil, false
}

func lookupStratFactory(state *State, table map[string]FuncMakeStrat, name string) (FuncMakeStrat, bool) {
	stratMakeMu.RLock()
	defer stratMakeMu.RUnlock()
	return lookupStratFactoryLocked(state, table, name)
}

func prepareStratPolicy(state *State, pol *config.RunPolicyConfig) {
	if pol == nil {
		return
	}
	stratMakeMu.RLock()
	var prepare func(*State, *config.RunPolicyConfig)
	for prefix, r := range stratResolvers {
		if r.Prepare != nil && strings.HasPrefix(pol.Name, prefix) {
			prepare = r.Prepare
			break
		}
	}
	stratMakeMu.RUnlock()
	if prepare != nil {
		prepare(state, pol)
	}
}

// UnregisterStrategy removes a process-wide strategy definition. Runtime
// states retain the construction snapshot they already own.
func UnregisterStrategy(name string) {
	deleteStratFactory(name)
}

func deleteStratFactory(name string) {
	stratMakeMu.Lock()
	delete(stratFactories, name)
	stratMakeMu.Unlock()
}

func snapshotStratFactories() map[string]FuncMakeStrat {
	stratMakeMu.RLock()
	defer stratMakeMu.RUnlock()
	factories := make(map[string]FuncMakeStrat, len(stratFactories))
	for name, makeFn := range stratFactories {
		factories[name] = makeFn
	}
	return factories
}

// SnapshotStrategyFactories returns a detached view of registered strategy
// definitions.
func SnapshotStrategyFactories() map[string]FuncMakeStrat {
	return snapshotStratFactories()
}

func (w Warms) Update(sid int32, tf string, num int) {
	if warms, ok := w[sid]; ok {
		if oldNum, ok := warms[tf]; ok {
			warms[tf] = max(oldNum, num)
		} else {
			warms[tf] = num
		}
	} else {
		w[sid] = map[string]int{tf: num}
	}
}

/*
JobForbidType 0 allow; 1 forbid; 2 forbid & occupy a slot
*/

func jobForbidType(state *State, sid int32, tf, stratID string) int {
	if state == nil {
		return 0
	}
	if jobs, ok := state.forbidJobs[EnvKey{Sid: sid, TF: tf}]; ok {
		hold, ok2 := jobs[stratID]
		if ok2 {
			if hold {
				return 2
			}
			return 1
		}
	}
	return 0
}

/*
GetJobKeys 获取已订阅的所有策略任务记录
return map[pair_tf][stratID]bool
*/

// AddAccFailOpensWithState records a failed-entry reason in one runtime's
// strategy state. A nil state is ignored.
func AddAccFailOpensWithState(state *State, acc, tag string, num int) {
	state.AddAccFailOpens(acc, tag, num)
}

// DumpAccFailOpensWithState returns failed-entry counters owned by a runtime.
func DumpAccFailOpensWithState(state *State) string {
	return dumpAccFailOpens(state)
}

func dumpAccFailOpens(state *State) string {
	if state == nil {
		return ""
	}
	state.failOpenLock.Lock()
	defer state.failOpenLock.Unlock()
	return formatFailOpenCounts(state.AccFailOpens)
}

func formatFailOpenCounts(counts map[string]map[string]int) string {
	var b strings.Builder
	isFirst := true
	for k, v := range counts {
		if isFirst {
			isFirst = false
		} else {
			b.WriteString("\n")
		}
		b.WriteString(k)
		b.WriteString(": ")
		b.WriteString(utils.MapToStr(v, true, 0))
	}
	return b.String()
}

func newAccStratLimitsForState(state *State) (accStratLimits, int) {
	res := make(accStratLimits)
	maxJobNum := 1
	accounts := runtimeAccountsFor(state)
	for acc, cfg := range accounts {
		if cfg == nil || cfg.NoTrade {
			continue
		}
		res[acc] = &stgLimits{
			limit:  cfg.MaxPair,
			strats: make(map[string]int),
		}
		if cfg.MaxPair == 0 {
			maxJobNum = 0
		} else if maxJobNum > 0 && cfg.MaxPair > maxJobNum {
			maxJobNum = cfg.MaxPair
		}
	}
	if maxJobNum == 0 {
		maxJobNum = 999
	}
	return res, maxJobNum
}

/*
尝试对某个策略增加计数
*/
func (l *stgLimits) tryAdd(name string) bool {
	num, _ := l.strats[name]
	if l.limit > 0 && num >= l.limit {
		return false
	}
	l.strats[name] = num + 1
	return true
}

/*
尝试对某个账户的某个策略增加计数
*/
func (a accStratLimits) tryAdd(acc, name string) bool {
	li, ok := a[acc]
	if ok {
		return li.tryAdd(name)
	}
	return true
}

/*
PrintStratGroups
print strategy+timeframe from `core.StgPairTfs`
从core.StgPairTfs输出策略+时间周期的币种信息到控制台
*/

// PrintStratGroupsWithState logs strategy+timeframe groups of the supplied
// strategy/core registries.
func PrintStratGroupsWithState(strategyState *State, coreState *core.State) {
	if strategyState == nil {
		return
	}
	strategyState.ensureMaps()
	if coreState == nil {
		coreState = strategyState.Core
	}
	pairs := make([]string, 0)
	for _, sid := range coreState.AdmissionPairs() {
		pairs = append(pairs, strategyState.pairNameOf(sid))
	}
	log.Info("global pairs", zap.String("res", "\n"+groupPairsForLog(map[string][]string{"Pairs": pairs}, false)))
	for _, acc := range strategyState.Accounts() {
		jobMap := strategyState.JobMapsView(acc)
		allows := make(map[string][]string)
		disables := make(map[string][]string)
		for envKey, stratMap := range jobMap {
			pair, tf := strategyState.pairNameOf(envKey.Sid), envKey.TF
			for stratID := range stratMap {
				key := fmt.Sprintf("%s_%s", stratID, tf)
				if coreState.PairEnabled(envKey.Sid) {
					allows[key] = append(allows[key], pair)
				} else {
					disables[key] = append(disables[key], pair)
				}
			}
		}
		if len(allows) > 0 {
			log.Info("group jobs by strat_tf", zap.String("acc", acc), zap.String("res", "\n"+groupPairsForLog(allows, true)))
		}
		if len(disables) > 0 {
			log.Info("group disable jobs by strat_tf", zap.String("acc", acc), zap.String("res", "\n"+groupPairsForLog(disables, true)))
		}
	}
}

func GetJobInOutNum(job *StratJob) (int, int) {
	snapshot := job.ExecutionSnapshot()
	return len(snapshot.Entrys), len(snapshot.Exits)
}

func CheckJobInOutNum(job *StratJob, tag string, inNum, outNum int) {
	msg := "not support, please call `biz.ProcessJobOrders(s)` manually"
	snapshot := job.ExecutionSnapshot()
	if len(snapshot.Entrys) > inNum {
		log.Warn("OpenOrder "+msg, zap.String("method", tag))
	}
	if len(snapshot.Exits) > outNum {
		log.Warn("CloseOrder "+msg, zap.String("method", tag))
	}
}

// groupPairsForLog renders group -> pairs lines (keys sorted, pairs sorted when sorted is set) for the rotation log.
func groupPairsForLog(groups map[string][]string, sorted bool) string {
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	lines := make([]string, 0, len(keys))
	for _, key := range keys {
		items := slices.Clone(groups[key])
		if sorted {
			slices.Sort(items)
		}
		lines = append(lines, fmt.Sprintf("%s(%d): %s", key, len(items), strings.Join(items, " ")))
	}
	return strings.Join(lines, "\n")
}
