package data

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/colls"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// Driver advances the feeders of a provider until the run ends. The back-test driver pops the feeder whose next
// bar is earliest from a heap and runs it (single threaded, so every run is the same); the live driver consumes
// the messages of the spider socket. Both feed the same FeederSet.
type Driver interface {
	Drive() *errs.Error
}

// SeriesFeederOf returns the kline feeder behind a holder, nil for other holders.
func SeriesFeederOf(h IDataFeeder) *SeriesFeeder {
	if feeder, ok := h.(interface{ Base() *SeriesFeeder }); ok {
		return feeder.Base()
	}
	return nil
}

// Base is the kline feeder itself; feeders that embed a SeriesFeeder promote it.
func (f *SeriesFeeder) Base() *SeriesFeeder { return f }

// FeederSet is the part of a provider that does not depend on the run mode: the holders (one feeder per
// instrument), the subscription differences (new instruments, new timeframes, dropped instruments) and the one
// warm-up of the feeders that follows them. A Driver advances the set; a provider is a FeederSet and its Driver.
// An isolated subscription is simply another FeederSet with feeders of its own.
type FeederSet struct {
	Holders     map[int32]IDataFeeder
	holdersMu   sync.RWMutex
	OpMu        sync.Mutex
	NewFeeder   func(ins *orm.Instrument, tfs []string) (IDataFeeder, *errs.Error)
	DirtyVers   chan int
	dirtyLast   int
	ShowLog     bool
	Deps        *RuntimeDeps
	WsSubs      series.WsJobs
	AlignWarmup bool
}

func (p *FeederSet) WsRegistry() series.WsJobs {
	if p == nil {
		return nil
	}
	return p.WsSubs
}

func (p *FeederSet) GetHolder(pair int32) (IDataFeeder, bool) {
	p.holdersMu.RLock()
	hold, ok := p.Holders[pair]
	p.holdersMu.RUnlock()
	return hold, ok
}

func (p *FeederSet) HolderSnapshot() map[int32]IDataFeeder {
	p.holdersMu.RLock()
	holders := maps.Clone(p.Holders)
	p.holdersMu.RUnlock()
	return holders
}

func (p *FeederSet) setHolder(pair int32, hold IDataFeeder) {
	p.holdersMu.Lock()
	p.Holders[pair] = hold
	p.holdersMu.Unlock()
}

func (p *FeederSet) deleteHolder(pair int32) {
	p.holdersMu.Lock()
	delete(p.Holders, pair)
	p.holdersMu.Unlock()
}

func (p *FeederSet) ReplaceHolders(holders map[int32]IDataFeeder) {
	p.holdersMu.Lock()
	p.Holders = holders
	p.holdersMu.Unlock()
}

func (p *FeederSet) UnSubPairs(pairs ...int32) []int32 {
	p.OpMu.Lock()
	defer p.OpMu.Unlock()
	return p.UnSubPairsLocked(pairs...)
}

func (p *FeederSet) UnSubPairsLocked(pairs ...int32) []int32 {
	var removed []int32
	for _, pair := range pairs {
		if _, ok := p.GetHolder(pair); ok {
			p.deleteHolder(pair)
			removed = append(removed, pair)
		}
	}
	return removed
}

func (p *FeederSet) SetDirty() {
	p.dirtyLast += 1
	p.DirtyVers <- p.dirtyLast
}

type WarmJob struct {
	hold    IDataFeeder
	timeMS  int64
	tfWarms map[string]int
}

/*
SubWarmPairs
Add new trading pair subscription from data provider.

items: sid[timeFrame]warmNum
Return the trading pairs with the smallest period change (new/old pairs new period), warm-up tasks
从数据提供者添加新的交易对订阅。

	items: sid[timeFrame]warmNum
	返回最小周期变化的交易对(新增/旧对新周期)、预热任务
*/
func (p *FeederSet) SubWarmPairs(items map[int32]map[string]int, delOther bool, pBar *cliui.StagedPrg) ([]IDataFeeder, map[int32]int64, []int32, *errs.Error) {
	p.OpMu.Lock()
	defer p.OpMu.Unlock()
	return p.SubWarmPairsLocked(items, delOther, pBar)
}

func (p *FeederSet) SubWarmPairsLocked(items map[int32]map[string]int, delOther bool, pBar *cliui.StagedPrg) ([]IDataFeeder, map[int32]int64, []int32, *errs.Error) {
	registry := p.WsRegistry()
	if registry == nil {
		return nil, nil, nil, errs.NewMsg(core.ErrBadConfig, "explicit data provider websocket registry is required")
	}
	registry.Refresh()
	var newHolds []IDataFeeder
	var warmJobs []*WarmJob
	var oldSince = make(map[int32]int64)
	var err *errs.Error
	var symbols *orm.Catalog
	if p.Deps != nil {
		symbols = p.Deps.Symbols
	}
	for _, pair := range SortedSids(symbols, items) {
		tfWarms := items[pair]
		hold, ok := p.GetHolder(pair)
		if !ok {
			var ins *orm.Instrument
			if symbols != nil {
				ins = symbols.BySID(pair)
			}
			if ins == nil {
				return nil, nil, nil, errs.NewMsg(core.ErrInvalidSymbol, "instrument %d not found in runtime symbol state", pair)
			}
			hold, err = p.NewFeeder(ins, SortedTimeframes(tfWarms))
			if err != nil {
				return nil, nil, nil, err
			}
			p.setHolder(pair, hold)
			newHolds = append(newHolds, hold)
			warmJobs = append(warmJobs, &WarmJob{hold: hold, tfWarms: tfWarms})
		} else {
			oldMinTf := hold.GetStates()[0].TimeFrame
			newTfs := hold.SubTfs(SortedTimeframes(tfWarms), delOther)
			curMinTf := hold.GetStates()[0].TimeFrame
			if oldMinTf != curMinTf {
				newHolds = append(newHolds, hold)
			} else {
				since, _ := oldSince[pair]
				oldSince[pair] = max(since, hold.GetStates()[0].SubNextMS)
			}
			if len(newTfs) > 0 {
				warmJobs = append(warmJobs, &WarmJob{
					hold:    hold,
					tfWarms: colls.CutMap(tfWarms, newTfs...),
				})
			}
		}
	}
	var delPairs []int32
	if delOther {
		for _, pair := range SortedSids(symbols, p.HolderSnapshot()) {
			if _, ok := items[pair]; !ok {
				p.deleteHolder(pair)
				delPairs = append(delPairs, pair)
			}
		}
	}
	// 加载数据预热
	sinceMap, err := p.warmJobs(warmJobs, pBar)
	for key, since := range oldSince {
		sinceMap[key] = since
	}
	return newHolds, sinceMap, delPairs, err
}

func SortedTimeframes(items map[string]int) []string {
	timeframes := slices.Sorted(maps.Keys(items))
	slices.SortFunc(timeframes, func(a, b string) int {
		if order := cmp.Compare(utils2.TFToSecs(a), utils2.TFToSecs(b)); order != 0 {
			return order
		}
		return cmp.Compare(a, b)
	})
	return timeframes
}

func (p *FeederSet) warmJobs(warmJobs []*WarmJob, pb *cliui.StagedPrg) (map[int32]int64, *errs.Error) {
	sinceMap := make(map[int32]int64)
	lockMap := sync.Mutex{}
	jobNum := 0
	// 预热所需的必要数据
	for _, job := range warmJobs {
		jobNum += len(job.tfWarms)
	}
	var pBar *cliui.PrgBar
	if p.ShowLog {
		p.Deps.Logger().Info(fmt.Sprintf("warmup for %d pairs, %v jobs", len(warmJobs), jobNum))
		pBar = cliui.NewPrgBar(jobNum*core.StepTotal, "warmup")
		defer pBar.Close()
		if pb != nil {
			pBar.PrgCbs = append(pBar.PrgCbs, func(done int, total int) {
				pb.SetProgress("warmJobs", float64(done)/float64(total))
			})
		}
	}
	skipWarms := make(map[string][2]int)
	startTime := p.Deps.TimeMS()
	replay := p.collectMarketWarmupCallbacks(warmJobs, startTime)
	// 这里不可使用并行预热，因预热过程会读写btime等全局变量，可能导致指标计算时repeat append on Series panic
	for _, job := range warmJobs {
		hold := job.hold
		if job.timeMS == 0 {
			job.timeMS = startTime
		}
		since, skips, err := hold.WarmTfs(job.timeMS, job.tfWarms, pBar)
		lockMap.Lock()
		sinceMap[hold.GetSid()] = since
		for k, v := range skips {
			skipWarms[k] = v
		}
		lockMap.Unlock()
		if err != nil {
			replay(false)
			return sinceMap, err
		}
	}
	replay(true)
	if len(skipWarms) > 0 {
		p.Deps.Logger().Warn("warm lacks", zap.String("items", StrWarmLacks(skipWarms)))
	}
	return sinceMap, nil
}

// Replay separately fetched histories in close order for derived series
// and historical mixed-market references.
func (p *FeederSet) collectMarketWarmupCallbacks(warmJobs []*WarmJob, startTime int64) func(bool) {
	deps := p.Deps
	align := p.AlignWarmup || (deps != nil && deps.HasDerivedSubscriptions())
	if !align && (deps == nil || !deps.IsBacktest() || deps.Symbols == nil || deps.Symbols.Markets().Len() == 0) {
		return func(bool) {}
	}
	hasReference := align || slices.ContainsFunc(warmJobs, func(job *WarmJob) bool {
		hold := SeriesFeederOf(job.hold)
		return hold != nil && hold.Instrument != nil && hold.Kind != "" && deps.IsReference(hold.Instrument)
	})
	if !hasReference {
		return func(bool) {}
	}
	type callbackEvent struct {
		evt  *orm.DataSeries
		call FnDataSeries
	}
	var events []callbackEvent
	callbacks := make(map[*SeriesFeeder]FnDataSeries)
	for _, job := range warmJobs {
		hold := SeriesFeederOf(job.hold)
		if hold == nil || hold.CallBack == nil {
			continue
		}
		if _, exists := callbacks[hold]; exists {
			continue
		}
		call := hold.CallBack
		callbacks[hold] = call
		hold.CallBack = func(evt *orm.DataSeries) {
			events = append(events, callbackEvent{evt: evt, call: call})
		}
	}
	return func(deliver bool) {
		for hold, call := range callbacks {
			hold.CallBack = call
		}
		deps.SetTimeMS(startTime)
		if !deliver {
			return
		}
		slices.SortStableFunc(events, func(a, b callbackEvent) int {
			return cmp.Compare(a.evt.EndMS, b.evt.EndMS)
		})
		for _, event := range events {
			event.call(event.evt)
		}
	}
}
