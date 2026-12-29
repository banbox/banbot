package strat

import (
	"errors"
	"fmt"
	"github.com/banbox/banbot/internal/strathooks"
	"runtime"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/registry"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

type FuncMakeStrat = func(pol *config.RunPolicyConfig) *TradeStrat

// stratFactories is the process-wide static strategy registration table
// (code registration, not runtime state). Every State snapshots it at
// construction and owns its own strategy instances and caches.
var stratFactories = registry.New[string, FuncMakeStrat]("strat.factory")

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

func InvokeFactory(makeFn FuncMakeStrat, pol *config.RunPolicyConfig) (stgy *TradeStrat, badParam *config.BadParamError) {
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
//	goloader.RegTypes(symPtr, stgy, stgy.OnStartUp, stgy.OnBar, stgy.OnInfoBar, stgy.OnWsTrades,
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
		CrossedStop:     q.CrossedStop,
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
		DecisionTF:      q.DecisionTF,
		advised:         q.advised,
		adviceEntry:     q.adviceEntry,
		capAmount:       q.capAmount,
		capCost:         q.capCost,
		proposal:        q.proposal,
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
	fields = append(fields, zap.String("strategy", stgName), zap.String("tag", q.Tag),
		zap.String("dirt", dirt))
	if s != nil {
		fields = append(fields, zap.String("account", s.Account),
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
	if q.CrossedStop != 0 {
		fields = append(fields, zap.Float64("crossedTrigger", q.CrossedStop))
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
		DecisionTF: q.DecisionTF,
	}
	return res
}

func (q *ExitReq) GetZapFields(s *StratJob, fields ...zap.Field) []zap.Field {
	stgName := q.StratName
	if stgName == "" && s != nil {
		stgName = s.Strat.Name
	}
	fields = append(fields, zap.String("strategy", stgName), zap.String("tag", q.Tag))
	if s != nil {
		fields = append(fields, zap.String("account", s.Account),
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

func (e JobEngine) UpdateOrders(curOrders []*ormo.InOutOrder) {
	s := e.job
	state := s.executionState()
	state.Mu.Lock()
	defer state.Mu.Unlock()
	s.longOrders = nil
	s.shortOrders = nil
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
				s.shortOrders = append(s.shortOrders, od)
			} else {
				s.longOrders = append(s.longOrders, od)
			}
		}
	}
	s.orderNum = len(s.longOrders) + len(s.shortOrders)
	s.enteredNum = enteredNum
}

func (e JobEngine) InitBar(curOrders []*ormo.InOutOrder) {
	s := e.job
	s.observeBars()
	checkMS := s.NowMS()
	lastBarMS := s.Env.TimeStop
	state := s.executionState()
	state.Mu.Lock()
	s.checkMS = checkMS
	s.lastBarMS = lastBarMS
	isWarmUp := s.warmUp
	orderNum := s.orderNum
	state.Mu.Unlock()
	if s.fin != finNone {
		// a job whose main bar arrives without SetData (OnBar strategies) advances its views here
		s.advanceFin(lastBarMS, isWarmUp)
	}
	if isWarmUp {
		state.Mu.Lock()
		s.longOrders = nil
		s.shortOrders = nil
		state.Mu.Unlock()
	} else if orderNum > 0 || s.IsLive() {
		// 针对实盘，重启后OrderNum状态重置，本地未平仓订单无法更新到StratJob中，这里每次都检查
		e.UpdateOrders(curOrders)
	}
	if s.IsLive() && !isWarmUp {
		// print warning before clear
		enters, exits := e.DrainOrderRequests()
		for i, q := range enters {
			fields := q.GetZapFields(s)
			fields = append(fields, zap.Int("i", i))
			s.rtCore().Log().Warn("ignore unhandle Entry", fields...)
		}
		for i, q := range exits {
			fields := q.GetZapFields(s)
			fields = append(fields, zap.Int("i", i))
			s.rtCore().Log().Warn("ignore unhandle Exit", fields...)
		}
	} else {
		_, _ = e.DrainOrderRequests()
	}
}

func CheckCustomExits(job *StratJob) *errs.Error {
	orders := job.Orders().List(0)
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

// AddStratGroup registers the strategies of a group as "<group>:<name>"; a duplicate name panics (init-time call).
func AddStratGroup(group string, items map[string]FuncMakeStrat) {
	for k, v := range items {
		if v == nil {
			panic("strategy factory must not be nil")
		}
		stratFactories.MustRegister(group+":"+k, v)
	}
}

// RegisterStrategy registers one process-wide strategy definition, normally from an init function. Strategy
// definitions are immutable during a Runtime; each State snapshots them. Registering a name that is already taken
// (a built-in, a group member or another strategy) panics: an author cannot replace or shadow a definition. The
// engine replaces definitions with ReplaceStrategy, which needs the engine token.
func RegisterStrategy(name string, factory FuncMakeStrat) {
	if name == "" {
		panic("strategy name must not be empty")
	}
	if factory == nil {
		panic("strategy factory must not be nil")
	}
	if err := stratFactories.Register(name, factory); err != nil {
		panic(fmt.Sprintf("strat.RegisterStrategy(%q): the name is already registered; a strategy cannot replace another definition (%v)", name, err))
	}
}

// ReplaceStrategy registers name or replaces its definition (tests and embedding applications re-register per
// run). Engine-only: it needs the token.
func ReplaceStrategy(tok strathooks.Token, name string, factory FuncMakeStrat) {
	tok.Require()
	if name == "" || factory == nil {
		panic("strategy name and factory are required")
	}
	if err := stratFactories.Set(name, factory); err != nil {
		panic(err)
	}
}

// GetStrategyFactory returns a registered process-wide strategy definition.
func GetStrategyFactory(name string) (FuncMakeStrat, bool) {
	if fn, ok := stratFactories.Lookup(name); ok {
		return fn, true
	}
	return LookupFactory(nil, nil, name)
}

// StrategyResolver provides strategy factories for a dynamic name prefix such as
// "js:" whose definitions can appear or change after a Runtime was created.
// Resolve is consulted only when the name is not in the factory table.
// Prepare stamps content fingerprints into pol.More before the cache key
// (pol.ID()+pol.ToYaml()) is computed, so a changed definition never hits a
// stale cached TradeStrat. It must not change pol.ID().
type StrategyResolver struct {
	Resolve func(host Host, name string) (FuncMakeStrat, bool)
	Prepare func(host Host, pol *config.RunPolicyConfig)
}

var stratResolvers = registry.New[string, StrategyResolver]("strat.resolver")

// RegisterStrategyResolver registers (or replaces) the resolver of a name prefix. Engine-only: it needs the token.
func RegisterStrategyResolver(tok strathooks.Token, prefix string, r StrategyResolver) {
	tok.Require()
	if prefix == "" || r.Resolve == nil {
		panic("strategy resolver requires prefix and Resolve")
	}
	if err := stratResolvers.Set(prefix, r); err != nil {
		panic(err)
	}
}

// LookupFactory finds a strategy factory in table (a snapshot of the registrations), then asks the resolver whose
// prefix matches. host is the engine asking: a dynamic resolver reads its own wiring from it; nil for the
// process-wide table.
func LookupFactory(host Host, table map[string]FuncMakeStrat, name string) (FuncMakeStrat, bool) {
	if fn, ok := table[name]; ok {
		return fn, true
	}
	for _, prefix := range stratResolvers.Keys() {
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		if r, ok := stratResolvers.Lookup(prefix); ok {
			if fn, ok := r.Resolve(host, name); ok && fn != nil {
				return fn, true
			}
		}
	}
	return nil, false
}

// PrepareStratPolicy lets the dynamic resolver of the policy's name prefix stamp fingerprints into pol.
func PrepareStratPolicy(host Host, pol *config.RunPolicyConfig) {
	if pol == nil {
		return
	}
	var prepare func(Host, *config.RunPolicyConfig)
	for _, prefix := range stratResolvers.Keys() {
		if r, ok := stratResolvers.Lookup(prefix); ok && r.Prepare != nil && strings.HasPrefix(pol.Name, prefix) {
			prepare = r.Prepare
			break
		}
	}
	if prepare != nil {
		prepare(host, pol)
	}
}

// UnregisterStrategy removes a process-wide strategy definition. Runtime
// states retain the construction snapshot they already own. Engine-only: it needs the token.
func UnregisterStrategy(tok strathooks.Token, name string) {
	tok.Require()
	deleteStratFactory(name)
}

func deleteStratFactory(name string) { _ = stratFactories.Unregister(name) }

func snapshotStratFactories() map[string]FuncMakeStrat { return stratFactories.Snapshot() }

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

func GetJobInOutNum(job *StratJob) (int, int) {
	state := job.executionState()
	state.Mu.Lock()
	defer state.Mu.Unlock()
	return len(job.entrys), len(job.exits)
}

func CheckJobInOutNum(job *StratJob, tag string, inNum, outNum int) {
	msg := "not support, please call `biz.ProcessJobOrders(s)` manually"
	state := job.executionState()
	state.Mu.Lock()
	entries, exits := len(job.entrys), len(job.exits)
	state.Mu.Unlock()
	if entries > inNum {
		log.Warn("OpenOrder "+msg, zap.String("method", tag))
	}
	if exits > outNum {
		log.Warn("CloseOrder "+msg, zap.String("method", tag))
	}
	for i := 0; i < entries-inNum+exits-outNum; i++ {
		job.countFunnel(FunnelAuxDropped)
	}
}
