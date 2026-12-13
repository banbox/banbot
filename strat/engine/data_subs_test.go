package engine

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
)

func TestCollectDataSubsExplicitStateCanonicalizesSymbols(t *testing.T) {
	state := catalog.NewCatalogForVenue("binance")
	if err := state.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		{ID: 2, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	main := state.BySID(1)
	side := state.BySID(2)
	legacyMain := &orm.Instrument{ID: 1, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	legacySide := &orm.Instrument{ID: 2, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"}
	job := &strat.StratJob{
		Ins: legacyMain,
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnPairInfos: func(*strat.StratJob) []*strat.PairSub {
					return []*strat.PairSub{
						{Pair: "_cur_", TimeFrame: "5m"},
						{Pair: "ETH/USDT", TimeFrame: "1h"},
					}
				},
				OnDataSubs: func(*strat.StratJob) []*strat.DataSub {
					return []*strat.DataSub{{Source: "macro", Ins: legacySide, TimeFrame: "1d"}}
				},
			},
		},
	}

	subs := strat.CollectDataSubsWithSymbolState(state, job)
	if len(subs) != 3 {
		t.Fatalf("subscriptions = %+v, want current, ordinary, and data subscriptions", subs)
	}
	if subs[0].Ins != main {
		t.Fatalf("current-pair symbol = %p, want canonical %p", subs[0].Ins, main)
	}
	if subs[1].Ins != side || subs[2].Ins != side {
		t.Fatalf("side symbols = %p/%p, want canonical %p", subs[1].Ins, subs[2].Ins, side)
	}
}

func TestCollectDataSubsExplicitStateSkipsMismatchedSymbols(t *testing.T) {
	state := catalog.NewCatalogForVenue("binance")
	if err := state.SetInstruments([]*orm.Instrument{{
		ID: 1, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
	}}); err != nil {
		t.Fatal(err)
	}
	job := &strat.StratJob{
		Ins: &orm.Instrument{ID: 99, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnPairInfos: func(*strat.StratJob) []*strat.PairSub {
					return []*strat.PairSub{{Pair: "_cur_", TimeFrame: "5m"}}
				},
				OnDataSubs: func(*strat.StratJob) []*strat.DataSub {
					return []*strat.DataSub{
						{Source: "kline", Ins: &orm.Instrument{ID: 99, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}, TimeFrame: "1h"},
						{Source: "kline", Ins: &orm.Instrument{ID: 1, Scope: "okx", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}, TimeFrame: "1h"},
					}
				},
			},
		},
	}
	if subs := strat.CollectDataSubsWithSymbolState(state, job); len(subs) != 0 {
		t.Fatalf("mismatched subscriptions were not skipped: %+v", subs)
	}
}

func TestCollectDataSubsNilStateKeepsLegacySymbols(t *testing.T) {
	legacy := &orm.Instrument{ID: 9, Scope: "legacy", Asset: "index", Symbol: "CPI_US"}
	job := &strat.StratJob{
		Ins: legacy,
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnPairInfos: func(*strat.StratJob) []*strat.PairSub {
					return []*strat.PairSub{{Pair: "_cur_", TimeFrame: "1d"}}
				},
				OnDataSubs: func(*strat.StratJob) []*strat.DataSub {
					return []*strat.DataSub{{Source: "macro", Ins: legacy, TimeFrame: "1d"}}
				},
			},
		},
	}
	subs := strat.CollectDataSubsWithSymbolState(nil, job)
	if len(subs) != 2 || subs[0].Ins != legacy || subs[1].Ins != legacy {
		t.Fatalf("legacy symbols changed: %+v", subs)
	}
}

func TestWsSubJobViewsSerializeWithRotation(t *testing.T) {
	state := NewState()
	registry := state.NewWsSubJobRegistry(nil)
	job := &strat.StratJob{Strat: &strat.TradeStrat{}}
	lockJobsWriteForState(state)
	state.wsSubJobs = map[string]map[int32]map[*strat.StratJob]bool{
		core.WsSubTrade: {1: {job: true}},
	}
	unlockJobsWriteForState(state)
	registry.Refresh()

	const iterations = 1000
	var seen atomic.Int32
	var pairsSeen atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for range iterations {
			for _, pair := range []int32{1, 2} {
				registry.ForEach(core.WsSubTrade, pair, func(*strat.StratJob) {
					seen.Add(1)
					runtime.Gosched()
				})
			}
			if len(registry.Pairs(core.WsSubTrade)) > 0 {
				pairsSeen.Add(1)
			}
			_ = registry.Types()
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < iterations; i++ {
			lockJobsWriteForState(state)
			if i%2 == 0 {
				state.wsSubJobs = map[string]map[int32]map[*strat.StratJob]bool{
					core.WsSubTrade: {1: {job: true}},
				}
			} else {
				state.wsSubJobs = map[string]map[int32]map[*strat.StratJob]bool{
					core.WsSubTrade: {2: {job: true}},
				}
			}
			unlockJobsWriteForState(state)
			registry.Refresh()
		}
	}()
	close(start)
	wg.Wait()
	if seen.Load() == 0 || pairsSeen.Load() == 0 {
		t.Fatalf("websocket job views returned no subscriptions: callbacks=%d pairs=%d", seen.Load(), pairsSeen.Load())
	}
}

func TestWsSubJobRegistriesIsolateRuntimeStates(t *testing.T) {
	state := NewState()

	stateA := catalog.NewCatalog()
	stateB := catalog.NewCatalog()
	jobA := jobWith(&strat.StratJob{}, strat.Runtime{Symbols: stateA})
	jobB := jobWith(&strat.StratJob{}, strat.Runtime{Symbols: stateB})
	legacyJob := &strat.StratJob{}
	lockJobsWriteForState(state)
	state.wsSubJobs = map[string]map[int32]map[*strat.StratJob]bool{
		core.WsSubTrade: {1: {jobA: true, jobB: true, legacyJob: true}},
	}
	unlockJobsWriteForState(state)

	registryA := state.NewWsSubJobRegistry(stateA)
	registryB := state.NewWsSubJobRegistry(stateB)
	legacy := state.NewWsSubJobRegistry(nil)
	other := NewState().NewWsSubJobRegistry(nil)
	assertRegistryJob := func(name string, registry *WsSubJobRegistry, want *strat.StratJob) {
		t.Helper()
		var got []*strat.StratJob
		registry.ForEach(core.WsSubTrade, 1, func(job *strat.StratJob) {
			got = append(got, job)
		})
		if len(got) != 1 || got[0] != want {
			t.Fatalf("%s jobs = %p, want %p", name, got, want)
		}
	}
	assertRegistryJob("runtime A", registryA, jobA)
	assertRegistryJob("runtime B", registryB, jobB)

	var legacyJobs []*strat.StratJob
	legacy.ForEach(core.WsSubTrade, 1, func(job *strat.StratJob) {
		legacyJobs = append(legacyJobs, job)
	})
	if len(legacyJobs) != 3 {
		t.Fatalf("unfiltered jobs = %d, want 3", len(legacyJobs))
	}
	if pairs := other.Pairs(core.WsSubTrade); len(pairs) != 0 {
		t.Fatalf("registry of another strategy state saw pairs %v", pairs)
	}

	lockJobsWriteForState(state)
	state.wsSubJobs = map[string]map[int32]map[*strat.StratJob]bool{
		core.WsSubTrade: {2: {jobB: true}},
	}
	unlockJobsWriteForState(state)
	registryA.Refresh()
	registryB.Refresh()
	if pairs := registryA.Pairs(core.WsSubTrade); len(pairs) != 0 {
		t.Fatalf("runtime A pairs after rotation = %v, want none", pairs)
	}
	if pairs := registryB.Pairs(core.WsSubTrade); len(pairs) != 1 || pairs[0] != 2 {
		t.Fatalf("runtime B pairs after rotation = %v, want ETH/USDT", pairs)
	}
}

func TestRegisterWsJobPublishesRuntimeRegistry(t *testing.T) {
	state := NewState()
	job := &strat.StratJob{
		Ins: &orm.Instrument{ID: 1, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		Strat: &strat.TradeStrat{
			Spec: strat.Spec{
				WsSubs: []strat.WsSub{{Kind: strat.WsTrade}},
			},
			Handlers: strat.Handlers{OnData: func(*strat.StratJob, *strat.DataEvent) {}},
		},
	}
	if err := RegisterWsJob(state, job); err != nil {
		t.Fatal(err)
	}
	registry := state.NewWsSubJobRegistry(nil)
	var got []*strat.StratJob
	registry.ForEach(core.WsSubTrade, 1, func(item *strat.StratJob) { got = append(got, item) })
	if len(got) != 1 || got[0] != job {
		t.Fatalf("registered websocket jobs = %v, want supplied job", got)
	}
}
