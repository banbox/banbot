package engine

import (
	"fmt"
	"slices"
	"strings"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/pkg/textx"
	jobperf "github.com/banbox/banbot/strat/perf"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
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
		if pol.RefineTF == nil && !stgy.RefineTF.IsZero() {
			pol.RefineTF = stgy.RefineTF.Selector()
		}
	}
	return nil
}

// GetHistOrders filters the in-memory history owned by an explicit
// runtime.
func GetHistOrders(state *ormo.OrderState, args ormo.GetHistOrdersArgs) ([]*ormo.InOutOrder, *errs.Error) {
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

// CalcJobScores updates strategy and performance counters owned by
// one runtime, keeping all hot-path state in the supplied concrete receivers.
func (strategyState *State) CalcJobScores(orderState *ormo.OrderState,
	account string, sid int32, tf, stgy string,
) *errs.Error {
	if strategyState == nil || strategyState.Core == nil || orderState == nil {
		return errs.NewMsg(core.ErrRunTime, "job scores require strategy, core and order state")
	}
	cfg := strategyState.GetStratPerf(sid, stgy)
	if cfg == nil {
		return nil
	}
	orders, err := GetHistOrders(orderState, ormo.GetHistOrdersArgs{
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
	strategyState.Core.WithPerformance(func(jobPerfs map[string]*core.JobPerf, stratPerfSta map[string]*core.PerfSta) {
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
		perf.Score = jobperf.Score(cfg, sta, perf, prefs)
	})
	return nil
}

// FireOdChange dispatches an order event through one runtime's
// strategy callbacks. A nil state has no subscribers.
func (state *State) FireOdChange(acc string, od *ormo.InOutOrder, evt int) {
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

// FireStopEditFailed tells one runtime's subscribers that a stop or take-profit change of an order was finally
// not applied. Subscribers must not block: the order manager may hold its lock.
func (state *State) FireStopEditFailed(acc string, orderID int64, reason string) {
	if state == nil {
		return
	}
	state.orderSubLock.Lock()
	subs := state.stopFailSubs[acc]
	state.orderSubLock.Unlock()
	for _, cb := range subs {
		cb(acc, orderID, reason)
	}
}

func fireOdChange(subs, wildcard []strat.FnOdChange, acc string, od *ormo.InOutOrder, evt int) {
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

/*
JobForbidType 0 allow; 1 forbid; 2 forbid & occupy a slot
*/

func jobForbidType(state *State, sid int32, tf, stratID string) int {
	if state == nil {
		return 0
	}
	if jobs, ok := state.forbidJobs[strat.EnvKey{Sid: sid, TF: tf}]; ok {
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

// DumpAccFailOpens returns failed-entry counters owned by a runtime.
func (state *State) DumpAccFailOpens() string {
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
		b.WriteString(textx.MapToStr(v, true, 0))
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

// PrintStratGroups logs the strategy+timeframe groups of this state and its core admission.
func (strategyState *State) PrintStratGroups() {
	if strategyState == nil {
		return
	}
	strategyState.ensureMaps()
	coreState := strategyState.Core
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
			log.Info("group jobs by strat_tf", zap.String("account", acc), zap.String("res", "\n"+groupPairsForLog(allows, true)))
		}
		if len(disables) > 0 {
			log.Info("group disable jobs by strat_tf", zap.String("account", acc), zap.String("res", "\n"+groupPairsForLog(disables, true)))
		}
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

type accStratLimits map[string]*stgLimits

type stgLimits struct {
	limit  int
	strats map[string]int
}
