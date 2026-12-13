package engine

import (
	"slices"
	"strings"
	"sync"
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	ta "github.com/banbox/banta"
)

// pairUpdateSids are the instruments of the pair-update fixtures (one spot market of venue "runtime").
var pairUpdateSids = map[string]int32{
	"BTC/USDT": 1, "ETH/USDT": 2, "XRP/USDT": 3, "FIRST/USDT": 4, "SECOND/USDT": 5,
	"FIRST-ADDED/USDT": 6, "SECOND-ADDED/USDT": 7, "MISSING/USDT": 8,
}

// pairID returns the sid of a fixture symbol.
func pairID(symbol string) int32 {
	sid, ok := pairUpdateSids[symbol]
	if !ok {
		panic("unknown fixture symbol " + symbol)
	}
	return sid
}

// ek is the EnvKey of a fixture symbol and timeframe.
func ek(symbol, tf string) strat.EnvKey { return strat.EnvKey{Sid: pairID(symbol), TF: tf} }

// pairIns returns the fixture instrument of a symbol.
func pairIns(symbol string) *orm.Instrument {
	base, _, _ := strings.Cut(symbol, "/")
	return &orm.Instrument{ID: pairID(symbol), Scope: "runtime", Kind: orm.KindSpot, Symbol: symbol, Base: base, Quote: "USDT"}
}

// newPairUpdateCatalog lists every fixture instrument.
func newPairUpdateCatalog() *ormCatalog.Catalog {
	symbols := ormCatalog.NewCatalogForVenue("runtime")
	items := make([]*orm.Instrument, 0, len(pairUpdateSids))
	for symbol := range pairUpdateSids {
		items = append(items, pairIns(symbol))
	}
	if err := symbols.SetInstruments(items); err != nil {
		panic(err)
	}
	return symbols
}

// newPairUpdateRuntime builds one explicit runtime for pair-update tests: a core admission state and a strategy
// state bound to it, with the default account registered and the recording test hooks installed.
func newPairUpdateRuntime(t *testing.T) (*core.State, *State) {
	t.Helper()
	coreState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(coreState.Close)
	coreState.EnsureRuntimeMaps()
	state := NewStateWithEnv(&rtenv.Env{Core: coreState, Config: config.WrapSpec(&config.Config{RunTimeframes: []string{"1s"}}, ""), Symbols: newPairUpdateCatalog(), Markets: exgmarket.MarketsOf(&pairUpdateTestExchange{})})
	state.accJobs[config.DefAcc] = map[strat.EnvKey]map[string]*strat.StratJob{}
	state.SetPairUpdateHooks(testPairUpdateHooks())
	return coreState, state
}

func TestUpdatePairs_NoHooks(t *testing.T) {
	stg := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{},
		Spec: strat.Spec{
			Name: "test",
		},
	}
	_, err := UpdatePairs(stg, PairUpdateReq{Add: []string{"BTC/USDT"}})
	if err == nil {
		t.Fatalf("expected error when hooks are not set")
	}
}

func TestAdmissionHelpersSerializeConcurrentAdds(t *testing.T) {
	state, stateErr := core.NewState(nil)
	if stateErr != nil {
		t.Fatal(stateErr)
	}
	t.Cleanup(state.Close)
	other, otherErr := core.NewState(nil)
	if otherErr != nil {
		t.Fatal(otherErr)
	}
	t.Cleanup(other.Close)

	const workers = 8
	const pairsPerWorker = 32
	var wg sync.WaitGroup
	wg.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < pairsPerWorker; i++ {
				enableAdmissionPair(state, int32(worker*pairsPerWorker+i+1))
			}
		}(worker)
	}
	wg.Wait()

	pairs := admissionPairs(state)
	seen := make(map[int32]bool, len(pairs))
	for _, pair := range pairs {
		if seen[pair] {
			t.Fatalf("duplicate admission pair: %d/%v", pair, pairs)
		}
		seen[pair] = true
		if !state.PairEnabled(pair) {
			t.Fatalf("admission pair is not enabled: %d", pair)
		}
	}
	if len(pairs) != workers*pairsPerWorker {
		t.Fatalf("admission pair count = %d, want %d", len(pairs), workers*pairsPerWorker)
	}

	const refreshed, nowhere int32 = 9000, 9001
	active := map[int32]bool{refreshed: true}
	setAdmissionSnapshot(state, active)
	active[refreshed] = false
	if !state.PairEnabled(refreshed) || !slices.Contains(admissionPairs(state), refreshed) {
		t.Fatal("admission snapshot did not publish a newly discovered pair")
	}
	// Admission belongs to one core state; a missing state admits nothing.
	if len(admissionPairs(other)) != 0 || other.PairEnabled(refreshed) {
		t.Fatalf("admission leaked into another core state: %v", admissionPairs(other))
	}
	enableAdmissionPair(nil, nowhere)
	setAdmissionSnapshot(nil, map[int32]bool{nowhere: true})
	if len(admissionPairs(nil)) != 0 || state.PairEnabled(nowhere) || other.PairEnabled(nowhere) {
		t.Fatal("admission without a core state was recorded somewhere")
	}
}

var lastWarmPairs map[int32]map[string]int
var exitCalls int

func testPairUpdateHooks() PairUpdateHooks {
	lastWarmPairs = nil
	exitCalls = 0
	return PairUpdateHooks{
		SubWarmPairs: func(items map[int32]map[string]int, delOther bool) *errs.Error {
			lastWarmPairs = items
			return nil
		},
		ExitOrders: func(acc string, orders []*ormo.InOutOrder, req *strat.ExitReq) *errs.Error {
			exitCalls++
			return nil
		},
	}
}

type pairUpdateTestExchange struct {
	banexg.Venue
}

func TestUpdatePairs_AddCreatesJobs(t *testing.T) {
	coreState, state := newPairUpdateRuntime(t)
	coreState.SetPairs([]int32{pairID("BTC/USDT")}, nil)
	stg := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{RunTimeframes: []string{"1s"}},
		Spec: strat.Spec{
			Name:       "stg",
			WarmupNum:  50,
			MinTfScore: 0.1,
		},
	}
	res, err := UpdatePairs(stg, PairUpdateReq{StrategyState: state, Core: coreState, Add: []string{"BTC/USDT"}})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if len(res.Added) != 1 {
		t.Fatalf("expected 1 add, got %v", res.Added)
	}
	envKey := strat.EnvKey{Sid: pairID("BTC/USDT"), TF: "1s"}
	jobs := state.accJobs[config.DefAcc][envKey]
	if jobs == nil || jobs[stg.Name] == nil {
		t.Fatalf("expected job created for %v", envKey)
	}
	if _, ok := coreState.StrategyTimeFramesSnapshot()[stg.Name][pairID("BTC/USDT")]; !ok {
		t.Fatalf("expected the core strategy timeframes updated")
	}
	if lastWarmPairs[pairID("BTC/USDT")]["1s"] == 0 {
		t.Fatalf("expected SubWarmPairs called with warmup")
	}
}

func TestUpdatePairsRuntimeAdmissionIsIsolated(t *testing.T) {
	first, firstStrategies := newPairUpdateRuntime(t)
	second, secondStrategies := newPairUpdateRuntime(t)
	first.SetPairs([]int32{pairID("FIRST/USDT")}, nil)
	second.SetPairs([]int32{pairID("SECOND/USDT")}, nil)

	stg := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{RunTimeframes: []string{"1s"}},
		Spec: strat.Spec{
			Name:       "isolated",
			WarmupNum:  1,
			MinTfScore: 0.1,
		},
	}
	res, updateErr := UpdatePairs(stg, PairUpdateReq{
		StrategyState: firstStrategies,
		Core:          first,
		Add:           []string{"FIRST-ADDED/USDT"},
		Strat:         stg,
	})
	if updateErr != nil {
		t.Fatalf("unexpected err: %v", updateErr)
	}
	if len(res.Added) != 1 || !first.PairEnabled(pairID("FIRST-ADDED/USDT")) {
		t.Fatalf("first runtime admission = %v/%v", res.Added, first.AdmissionPairs())
	}
	secondRes, secondUpdateErr := UpdatePairs(stg, PairUpdateReq{
		StrategyState: secondStrategies,
		Core:          second,
		Add:           []string{"SECOND-ADDED/USDT"},
		Strat:         stg,
	})
	if secondUpdateErr != nil {
		t.Fatalf("second runtime update failed: %v", secondUpdateErr)
	}
	if len(secondRes.Added) != 1 || !second.PairEnabled(pairID("SECOND-ADDED/USDT")) {
		t.Fatalf("second runtime admission = %v/%v", secondRes.Added, second.AdmissionPairs())
	}
	if first.PairEnabled(pairID("SECOND-ADDED/USDT")) || second.PairEnabled(pairID("FIRST-ADDED/USDT")) {
		t.Fatalf("pair rotation leaked between runtimes: first=%v second=%v", first.AdmissionPairs(), second.AdmissionPairs())
	}
	if len(first.AdmissionPairs()) != 2 || len(second.AdmissionPairs()) != 2 || first.AdmissionPairs()[0] != pairID("FIRST/USDT") || second.AdmissionPairs()[0] != pairID("SECOND/USDT") {
		t.Fatalf("runtime pair snapshots changed unexpectedly: first=%v second=%v", first.AdmissionPairs(), second.AdmissionPairs())
	}
	if firstStrategies.accJobs[config.DefAcc][strat.EnvKey{Sid: pairID("FIRST-ADDED/USDT"), TF: "1s"}][stg.Name] == nil ||
		secondStrategies.accJobs[config.DefAcc][strat.EnvKey{Sid: pairID("SECOND-ADDED/USDT"), TF: "1s"}][stg.Name] == nil ||
		len(firstStrategies.accJobs[config.DefAcc]) != 1 || len(secondStrategies.accJobs[config.DefAcc]) != 1 {
		t.Fatalf("pair rotation jobs leaked between runtimes: first=%v second=%v",
			firstStrategies.accJobs[config.DefAcc], secondStrategies.accJobs[config.DefAcc])
	}
}

func TestUpdatePairsExplicitStrategyStateWinsOverHookState(t *testing.T) {
	firstCore, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	secondCore, err := core.NewState(nil)
	if err != nil {
		firstCore.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		firstCore.Close()
		secondCore.Close()
	})
	firstCore.EnsureRuntimeMaps()
	secondCore.EnsureRuntimeMaps()
	first := NewStateWithEnv(&rtenv.Env{Core: firstCore, Symbols: newPairUpdateCatalog(), Markets: exgmarket.MarketsOf(&pairUpdateTestExchange{})})
	second := NewStateWithEnv(&rtenv.Env{Core: secondCore, Symbols: newPairUpdateCatalog(), Markets: exgmarket.MarketsOf(&pairUpdateTestExchange{})})
	first.accJobs[config.DefAcc] = map[strat.EnvKey]map[string]*strat.StratJob{}
	second.accJobs[config.DefAcc] = map[strat.EnvKey]map[string]*strat.StratJob{}
	// The hooks name another runtime; the request's own state and core win.
	hooks := testPairUpdateHooks()
	hooks.StrategyState = second
	hooks.Core = secondCore
	first.SetPairUpdateHooks(hooks)

	stg := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{RunTimeframes: []string{"1s"}},
		Spec: strat.Spec{
			Name:       "explicit-state-pair-update",
			MinTfScore: 0.1,
		},
	}
	res, updateErr := UpdatePairs(stg, PairUpdateReq{
		Strat:         stg,
		StrategyState: first,
		Core:          firstCore,
		ForceAdd:      true,
		Add:           []string{"FIRST/USDT"},
	})
	if updateErr != nil {
		t.Fatalf("explicit state pair update failed: %v", updateErr)
	}
	if len(res.Added) != 1 {
		t.Fatalf("explicit state pair update added %v", res.Added)
	}
	if first.accJobs[config.DefAcc][strat.EnvKey{Sid: pairID("FIRST/USDT"), TF: "1s"}][stg.Name] == nil {
		t.Fatal("explicit strategy state did not receive the new job")
	}
	if len(second.accJobs[config.DefAcc]) != 0 {
		t.Fatalf("hook strategy state was mutated: %+v", second.accJobs)
	}
	if _, ok := secondCore.StrategyTimeFramesSnapshot()[stg.Name]; ok {
		t.Fatalf("hook core state was mutated: %+v", secondCore.StrategyTimeFramesSnapshot())
	}
}

// Hooks installed on one state are never borrowed by another.
func TestUpdatePairsStrategyStateRequiresItsOwnHooks(t *testing.T) {
	NewState().SetPairUpdateHooks(testPairUpdateHooks())
	state := NewState()
	stg := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{RunTimeframes: []string{"1s"}},
		Spec: strat.Spec{
			Name: "explicit-hooks-required",
		},
	}
	_, updateErr := UpdatePairs(stg, PairUpdateReq{
		Strat:         stg,
		StrategyState: state,
		ForceAdd:      true,
		Add:           []string{"BTC/USDT"},
	})
	if updateErr == nil || updateErr.Code != core.ErrRunTime {
		t.Fatalf("explicit state without hooks error = %v, want ErrRunTime", updateErr)
	}
}

func TestUpdatePairsExplicitRuntimeRequiresExchange(t *testing.T) {
	runtimeState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runtimeState.Close)
	strategyState := NewStateWithEnv(&rtenv.Env{Core: runtimeState, Symbols: newPairUpdateCatalog()})
	strategyState.accJobs[config.DefAcc] = map[strat.EnvKey]map[string]*strat.StratJob{}
	strategyState.SetPairUpdateHooks(testPairUpdateHooks())

	stg := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{RunTimeframes: []string{"1s"}},
		Spec: strat.Spec{
			Name:       "missing-exchange",
			WarmupNum:  1,
			MinTfScore: 0.1,
		},
	}
	_, updateErr := UpdatePairs(stg, PairUpdateReq{
		StrategyState: strategyState,
		Core:          runtimeState,
		Add:           []string{"MISSING/USDT"},
		Strat:         stg,
	})
	if updateErr == nil || updateErr.Code != core.ErrExgNotInit {
		t.Fatalf("missing runtime exchange error = %v, want ErrExgNotInit", updateErr)
	}
}

func TestCallStratSymbolsExplicitRuntimeUsesGivenExchange(t *testing.T) {
	runtimeState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runtimeState.Close)
	otherState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(otherState.Close)
	runtimeState.SetPairs([]int32{1}, nil)
	symbols := ormCatalog.NewCatalogForVenue("runtime")
	symbols.Cache(&orm.Instrument{ID: 1, Scope: "runtime", Kind: orm.KindSpot, Symbol: "BASE/USDT", Base: "BASE", Quote: "USDT"})
	symbols.Cache(&orm.Instrument{ID: 2, Scope: "runtime", Kind: orm.KindSpot, Symbol: "ADDED/USDT", Base: "ADDED", Quote: "USDT"})
	stg := &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "runtime-symbols",
		},
		Handlers: strat.Handlers{
			OnSymbols: func(pairs []string) []string {
				return append(append([]string(nil), pairs...), "ADDED/USDT")
			},
		},
	}

	strategyState := NewStateWithEnv(&rtenv.Env{Core: runtimeState, Config: config.WrapSpec(&config.Config{RunTimeframes: []string{"1s"}}, ""), Symbols: symbols})

	// New symbols must be scored, which needs a venue: neither a market nor the given exchange serves them, and there
	// is no process-wide exchange to fall back to.
	_, missingErr := calcPairTfScoresForRuntime(strategyState, symbols, []*orm.Instrument{symbols.BySID(2)})
	if missingErr == nil || missingErr.Code != core.ErrExgNotInit {
		t.Fatalf("symbol rotation without an exchange: error = %v, want ErrExgNotInit", missingErr)
	}

	// OnSymbols names are resolved through the markets of the catalog.
	venue := marketsJobsVenue("runtime", banexg.MarketSpot, "BASE/USDT", "ADDED/USDT")
	markets := &exgmarket.Markets{}
	markets.AddMarket(&exgmarket.MarketCtx{Label: "spot", Type: banexg.MarketSpot, Accounts: []string{config.DefAcc}}, venue, venue)
	symbols.BindMarkets(markets)

	tfScores := map[int32]map[string]float64{}
	got, callErr := callSymbols(strategyState, runtimeState, symbols, stg, []*orm.Instrument{symbols.BySID(1)}, tfScores)
	if callErr != nil {
		t.Fatalf("explicit exchange lookup failed: %v", callErr)
	}
	if len(got) != 2 || got[1].Symbol != "ADDED/USDT" {
		t.Fatalf("runtime symbol rotation = %+v", got)
	}
	if tfScores[2]["1s"] != 1 {
		t.Fatalf("added symbol was not scored: %v", tfScores)
	}
	if !runtimeState.PairEnabled(2) || otherState.PairEnabled(2) {
		t.Fatalf("runtime admission leaked into another core state: runtime=%v other=%v", runtimeState.AdmissionPairs(), otherState.AdmissionPairs())
	}
}

func TestPairUpdateRejectsAmbiguousReferenceBeforePublishingJob(t *testing.T) {
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	state.SetMode(core.ModeBacktest)
	const exchange, primary, valid, invalid, tf = "runtime", "spot", "ADA/USDT", "ETH/USDT", "1s"
	symbols := ormCatalog.NewCatalogForVenue(exchange)
	// the same symbol in another scope: the historical feed could not tell it from the venue's own BTC/USDT
	ref := &orm.Instrument{ID: 13, Scope: "other", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	if err := symbols.SetInstruments([]*orm.Instrument{
		{ID: 10, Scope: exchange, Kind: orm.KindSpot, Symbol: valid},
		{ID: 11, Scope: exchange, Kind: orm.KindSpot, Symbol: invalid},
		{ID: 12, Scope: exchange, Kind: orm.KindSpot, Symbol: ref.Symbol}, ref,
	}); err != nil {
		t.Fatal(err)
	}
	strategies := NewState()
	strategies.Symbols = symbols
	strategies.Markets = exgmarket.MarketsOf(&pairUpdateTestExchange{})
	strategies.accJobs[config.DefAcc] = map[strat.EnvKey]map[string]*strat.StratJob{}
	warmed := false
	var started, stopped []string
	strategies.SetPairUpdateHooks(PairUpdateHooks{
		Core: state, SymbolState: symbols, StrategyState: strategies,
		SubWarmPairs: func(map[int32]map[string]int, bool) *errs.Error {
			warmed = true
			return nil
		},
	})
	strategy := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{RunTimeframes: []string{tf}},
		Spec: strat.Spec{
			Name: "ambiguous_ref",
		},
		Handlers: strat.Handlers{
			OnStartUp:  func(job *strat.StratJob) { started = append(started, job.Ins.Symbol) },
			OnShutDown: func(job *strat.StratJob) { stopped = append(stopped, job.Ins.Symbol) },
			OnDataSubs: func(job *strat.StratJob) []*strat.DataSub {
				if job.Ins.Symbol != invalid {
					return nil
				}
				return []*strat.DataSub{{Source: orm.SeriesSourceKline, Ins: ref, TimeFrame: tf}}
			},
			OnData: func(*strat.StratJob, *strat.DataEvent) {},
		},
	}
	result, updateErr := UpdatePairs(strategy, PairUpdateReq{
		Core: state, StrategyState: strategies, ForceAdd: true, Add: []string{valid, invalid},
	})
	if updateErr == nil || updateErr.Code != core.ErrInvalidSymbol || result != nil {
		t.Fatalf("ambiguous reference admission returned %v, %v", result, updateErr)
	}
	if !slices.Equal(started, []string{valid, invalid}) || !slices.Equal(stopped, []string{invalid, valid}) {
		t.Fatalf("startup %v, shutdown %v, want each prepared job closed in reverse order", started, stopped)
	}
	for _, pair := range []int32{10, 11} {
		_, hasEnv := strategies.Env(strat.EnvKey{Sid: pair, TF: tf})
		if state.PairEnabled(pair) || warmed || hasEnv || len(strategies.JobMapView(config.DefAcc, strat.EnvKey{Sid: pair, TF: tf})) != 0 {
			t.Fatalf("rejected reference left sid %d active or subscribed to feeds", pair)
		}
	}
}

func TestInitBarEnvUsesSymbolIdentity(t *testing.T) {
	env := (*State)(nil).initBarEnv(&orm.Instrument{
		Scope:  "runtime",
		Kind:   orm.KindPerp,
		Symbol: "RUNTIME/USDT:USDT", Base: "RUNTIME", Quote: "USDT", Settle: "USDT",
	}, "1s")
	if env.Exchange != "runtime" || env.MarketType != "" {
		t.Fatalf("bar env identity = %s/%s, want runtime and no market label", env.Exchange, env.MarketType)
	}
}

func TestUpdatePairs_AddIgnoresPolicyPairs(t *testing.T) {
	coreState, state := newPairUpdateRuntime(t)
	coreState.SetPairs([]int32{pairID("ETH/USDT")}, nil)
	stg := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{RunTimeframes: []string{"1s"}, Pairs: []string{"ETH/USDT"}},
		Spec: strat.Spec{
			Name:       "stg",
			WarmupNum:  50,
			MinTfScore: 0.1,
		},
	}
	res, err := UpdatePairs(stg, PairUpdateReq{StrategyState: state, Core: coreState, Add: []string{"BTC/USDT"}})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if len(res.Added) != 1 || res.Added[0] != "BTC/USDT" {
		t.Fatalf("expected BTC/USDT added, got %v", res.Added)
	}
	envKey := strat.EnvKey{Sid: pairID("BTC/USDT"), TF: "1s"}
	jobs := state.accJobs[config.DefAcc][envKey]
	if jobs == nil || jobs[stg.Name] == nil {
		t.Fatalf("expected job created for %v", envKey)
	}
}

func seedJobWithOrder(coreState *core.State, state *State, pair, tf, stratName string, entered bool) {
	exs := pairIns(pair)
	stg := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{},
		Spec: strat.Spec{
			Name:      stratName,
			WarmupNum: 10,
		},
	}
	job := &strat.StratJob{
		Strat:     stg,
		Ins:       exs,
		TimeFrame: tf,
		Account:   config.DefAcc,
	}
	if entered {
		Of(job).SetProjectedOrders([]*ormo.InOutOrder{{}}, nil)
		Of(job).SetOrderCounts(1, 1)
	}
	state.accJobs[config.DefAcc][strat.Key(exs, tf)] = map[string]*strat.StratJob{stratName: job}
	items, ok := state.pairStrats[exs.ID]
	if !ok {
		items = map[string]*strat.TradeStrat{}
		state.pairStrats[exs.ID] = items
	}
	items[stratName] = stg
	coreState.SetStrategyTimeFrame(stratName, exs.ID, tf)
	coreState.SetAdmissionPair(exs.ID, true)
}

func TestUpdatePairs_RemoveClose(t *testing.T) {
	coreState, state := newPairUpdateRuntime(t)
	seedJobWithOrder(coreState, state, "BTC/USDT", "1s", "stg", true)
	stg := state.pairStrats[pairID("BTC/USDT")]["stg"]
	res, err := UpdatePairs(stg, PairUpdateReq{StrategyState: state, Core: coreState, Remove: []string{"BTC/USDT"}, CloseOnRemove: true})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if len(res.Removed) != 1 {
		t.Fatalf("expected removal")
	}
	job := state.accJobs[config.DefAcc][ek("BTC/USDT", "1s")]["stg"]
	if job == nil || !Of(job).PairRemovalPending() {
		t.Fatalf("non-terminal removal should remain routable: %+v", job)
	}
	if _, ok := coreState.StrategyTimeFramesSnapshot()["stg"][pairID("BTC/USDT")]; !ok {
		t.Fatal("pending pair removal lost its admission mapping before terminal state")
	}
	if exitCalls == 0 {
		t.Fatalf("expected ExitOrders called")
	}
	Of(job).SetProjectedOrders(nil, nil)
	FinalizePairRotation(state)
	if state.accJobs[config.DefAcc][ek("BTC/USDT", "1s")] != nil {
		t.Fatalf("terminal pair-removal job was not finalized")
	}
	if _, ok := coreState.StrategyTimeFramesSnapshot()["stg"][pairID("BTC/USDT")]; ok {
		t.Fatal("terminal pair-removal mapping was not finalized")
	}
	if coreState.PairEnabled(pairID("BTC/USDT")) {
		t.Fatal("terminal pair-removal left the pair admitted")
	}
}

func TestFinalizePairRotationKeepsPendingOrderRoutable(t *testing.T) {
	state := NewState()
	stg := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{},
		Spec: strat.Spec{
			Name: "stg",
		},
	}
	job := &strat.StratJob{
		Strat:     stg,
		Ins:       &orm.Instrument{ID: 1, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		TimeFrame: "1s",
		Account:   config.DefAcc,
	}
	Of(job).SetProjectedOrders(nil, []*ormo.InOutOrder{{
		IOrder: &ormo.IOrder{ID: 1, Status: ormo.InOutStatusInit},
		Enter:  &ormo.ExOrder{Status: ormo.OdStatusInit},
	}})
	Of(job).SetPairRemovalPending(true)
	state.accJobs[config.DefAcc] = map[strat.EnvKey]map[string]*strat.StratJob{ek("BTC/USDT", "1s"): {stg.Name: job}}
	state.pairStrats[pairID("BTC/USDT")] = map[string]*strat.TradeStrat{stg.Name: stg}

	FinalizePairRotation(state)
	if state.accJobs[config.DefAcc][ek("BTC/USDT", "1s")][stg.Name] != job {
		t.Fatal("pending pair-removal job was removed before its order reached terminal state")
	}

	Of(job).ExecutionSnapshot().ShortOrders[0].Status = ormo.InOutStatusFullExit
	Of(job).ExecutionSnapshot().ShortOrders[0].Enter.Status = ormo.OdStatusClosed
	FinalizePairRotation(state)
	if state.accJobs[config.DefAcc][ek("BTC/USDT", "1s")] != nil {
		t.Fatal("terminal pair-removal job was not finalized")
	}
	if state.pairStrats[pairID("BTC/USDT")] != nil {
		t.Fatal("terminal pair-removal strategy mapping was not finalized")
	}
}

func TestUpdatePairs_RemoveHold(t *testing.T) {
	coreState, state := newPairUpdateRuntime(t)
	seedJobWithOrder(coreState, state, "BTC/USDT", "1s", "stg", false)
	stg := state.pairStrats[pairID("BTC/USDT")]["stg"]
	res, err := UpdatePairs(stg, PairUpdateReq{StrategyState: state, Core: coreState, Remove: []string{"BTC/USDT"}, CloseOnRemove: false})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if len(res.Removed) != 1 {
		t.Fatalf("expected removal")
	}
	job := state.accJobs[config.DefAcc][ek("BTC/USDT", "1s")]["stg"]
	if job == nil || Of(job).ExecutionSnapshot().MaxOpenLong != -1 || Of(job).ExecutionSnapshot().MaxOpenShort != -1 {
		t.Fatalf("job should be kept but disabled")
	}
	if exitCalls != 0 {
		t.Fatalf("should not exit orders on hold")
	}
}

func TestUpdatePairs_RebuildsAllWarms(t *testing.T) {
	coreState, state := newPairUpdateRuntime(t)
	coreState.SetPairs([]int32{pairID("BTC/USDT"), pairID("ETH/USDT"), pairID("XRP/USDT")}, nil)
	seedJobWithOrder(coreState, state, "BTC/USDT", "1s", "stg1", false)
	seedJobWithOrder(coreState, state, "ETH/USDT", "5s", "stg1", false)
	stg := state.pairStrats[pairID("BTC/USDT")]["stg1"]
	_, err := UpdatePairs(stg, PairUpdateReq{StrategyState: state, Core: coreState, Add: []string{"XRP/USDT"}})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if lastWarmPairs[pairID("ETH/USDT")]["5s"] == 0 {
		t.Fatalf("expected existing pairs to be included in allWarms")
	}
}

func TestUpdatePairs_RebuildsWarmsFromCurrentDataSubs(t *testing.T) {
	coreState, state := newPairUpdateRuntime(t)
	coreState.SetPairs([]int32{pairID("BTC/USDT"), pairID("ETH/USDT")}, nil)

	job := &strat.StratJob{
		Strat: &strat.TradeStrat{
			Policy: &config.RunPolicyConfig{RunTimeframes: []string{"1s"}},
			Spec: strat.Spec{
				Name:      "stg",
				WarmupNum: 20,
			},
			Handlers: strat.Handlers{
				OnData: func(s *strat.StratJob, data *strat.DataEvent) {
				},
				OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
					return []*strat.DataSub{
						{Source: "kline", TimeFrame: "15m", WarmupNum: 9},
						{Source: "macro", TimeFrame: "1d", WarmupNum: 3},
					}
				},
			},
		},
		Ins:       &orm.Instrument{ID: 1, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		TimeFrame: "1s",
		Account:   config.DefAcc,
	}
	state.accJobs[config.DefAcc][ek("BTC/USDT", "1s")] = map[string]*strat.StratJob{"stg": job}
	state.pairStrats[pairID("BTC/USDT")] = map[string]*strat.TradeStrat{"stg": job.Strat}
	coreState.SetStrategyTimeFrame("stg", pairID("BTC/USDT"), "1s")

	stg := job.Strat
	_, err := UpdatePairs(stg, PairUpdateReq{StrategyState: state, Core: coreState, Add: []string{"ETH/USDT"}})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if lastWarmPairs[pairID("BTC/USDT")]["15m"] != 9 {
		t.Fatalf("expected current-symbol kline side input warmup to be preserved, got %+v", lastWarmPairs[pairID("BTC/USDT")])
	}
	if _, ok := lastWarmPairs[pairID("BTC/USDT")]["1d"]; ok {
		t.Fatalf("non-kline side inputs should not be added to warm kline subscriptions: %+v", lastWarmPairs[pairID("BTC/USDT")])
	}
}

func TestEnsureStratJobAllowsBatchInfoSideSubscription(t *testing.T) {
	state := NewState()
	state.accJobs[config.DefAcc] = map[strat.EnvKey]map[string]*strat.StratJob{}
	state.accInfoJobs[config.DefAcc] = map[string]map[strat.JobKey]*strat.StratJob{}

	exs := &orm.Instrument{ID: 1, Scope: "binance", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"}
	env, err := ta.NewBarEnv(exs.Scope, "", exs.Symbol, "15m")
	if err != nil {
		t.Fatalf("create bar env: %v", err)
	}
	stgy := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{},
		Spec: strat.Spec{
			Name:      "batch-info",
			BatchInfo: true,
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
				return []*strat.DataSub{s.Feeds().Ref("_cur_", "1h", 10)}
			},
			OnBatchInfos: func(string, map[int32]*strat.JobEnv) {},
		},
	}

	state.ensureJob(stgy, "15m", exs, env, core.OdDirtBoth, func(int32, string, int) {}, accStratLimits{})

	job := state.accJobs[config.DefAcc][strat.Key(exs, "15m")][stgy.Name]
	if job == nil {
		t.Fatal("expected main job to be created")
	}
	key := series.DataSubKey(orm.SeriesSourceKline, exs.ID, "1h")
	if state.accInfoJobs[config.DefAcc][key][Of(job).JobKey()] != job {
		t.Fatal("expected batch-info strategy to be registered for its side input")
	}
}

func TestEnsureStratJobWithRuntimeStateUsesBoundCore(t *testing.T) {
	otherCore, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer otherCore.Close()
	otherCore.SetOrderMatchEnabled("other", true)

	runtimeCore, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer runtimeCore.Close()
	strategyState := NewStateWithEnv(&rtenv.Env{Core: runtimeCore})
	strategyState.accJobs[config.DefAcc] = map[strat.EnvKey]map[string]*strat.StratJob{}

	exs := &orm.Instrument{ID: 1, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	env, envErr := ta.NewBarEnv(exs.Scope, "", exs.Symbol, "15m")
	if envErr != nil {
		t.Fatal(envErr)
	}
	stgy := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{},
		Spec: strat.Spec{
			Name: "runtime-match",
		},
	}
	strategyState.ensureJob(stgy, "15m", exs, env, core.OdDirtBoth,
		func(int32, string, int) {}, accStratLimits{})

	if !runtimeCore.OrderMatchTfsSnapshot()["15m"] {
		t.Fatalf("bound runtime core was not updated: %v", runtimeCore.OrderMatchTfsSnapshot())
	}
	if runtimeCore.OrderMatchTfsSnapshot()["other"] || otherCore.OrderMatchTfsSnapshot()["15m"] {
		t.Fatalf("order-match state leaked to the wrong owner: runtime=%v other=%v",
			runtimeCore.OrderMatchTfsSnapshot(), otherCore.OrderMatchTfsSnapshot())
	}
}

func TestEnsureStratJobWithRuntimeStateWithoutCoreTouchesNoCoreState(t *testing.T) {
	otherCore, otherErr := core.NewState(nil)
	if otherErr != nil {
		t.Fatal(otherErr)
	}
	defer otherCore.Close()
	otherCore.SetOrderMatchEnabled("other", true)

	strategyState := NewState()
	strategyState.accJobs[config.DefAcc] = map[strat.EnvKey]map[string]*strat.StratJob{}
	exs := &orm.Instrument{ID: 1, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	env, err := ta.NewBarEnv(exs.Scope, "", exs.Symbol, "15m")
	if err != nil {
		t.Fatal(err)
	}
	stgy := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{},
		Spec: strat.Spec{
			Name: "runtime-without-core",
		},
	}
	strategyState.ensureJob(stgy, "15m", exs, env, core.OdDirtBoth,
		func(int32, string, int) {}, accStratLimits{})

	job := strategyState.accJobs[config.DefAcc][ek("BTC/USDT", "15m")][stgy.Name]
	if job == nil || Of(job).Eng().Runtime().Core != nil {
		t.Fatalf("unbound explicit state job = %+v, want a registered job without a core state", job)
	}
	if got := otherCore.OrderMatchTfsSnapshot(); len(got) != 1 || !got["other"] {
		t.Fatalf("unbound explicit state changed an unrelated order-match state: %v", got)
	}
}

func TestFinalizePairRotationUsesBoundCoreAndDoesNotTouchOtherCore(t *testing.T) {
	otherCore, otherErr := core.NewState(nil)
	if otherErr != nil {
		t.Fatal(otherErr)
	}
	defer otherCore.Close()
	otherCore.SetPairs([]int32{pairID("BTC/USDT")}, nil)
	otherCore.SetStrategyTimeFrame("runtime", pairID("BTC/USDT"), "1s")

	runtimeCore, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer runtimeCore.Close()
	runtimeCore.SetPairs([]int32{pairID("BTC/USDT")}, nil)
	runtimeCore.SetStrategyTimeFrame("runtime", pairID("BTC/USDT"), "1s")
	strategyState := NewStateWithEnv(&rtenv.Env{Core: runtimeCore})
	stgy := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{},
		Spec: strat.Spec{
			Name: "runtime",
		},
	}
	job := &strat.StratJob{
		Strat:     stgy,
		Ins:       &orm.Instrument{ID: 1, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		TimeFrame: "1s",
		Account:   config.DefAcc,
	}
	Of(job).SetPairRemovalPending(true)
	strategyState.accJobs[config.DefAcc] = map[strat.EnvKey]map[string]*strat.StratJob{
		ek("BTC/USDT", "1s"): {stgy.Name: job},
	}
	strategyState.pairStrats[pairID("BTC/USDT")] = map[string]*strat.TradeStrat{stgy.Name: stgy}

	FinalizePairRotation(strategyState)

	if _, ok := runtimeCore.StrategyTimeFramesSnapshot()[stgy.Name][pairID("BTC/USDT")]; ok {
		t.Fatalf("bound runtime mapping was not finalized: %v", runtimeCore.StrategyTimeFramesSnapshot())
	}
	if runtimeCore.PairEnabled(pairID("BTC/USDT")) {
		t.Fatal("finalized runtime pair remains admitted")
	}
	if _, ok := otherCore.StrategyTimeFramesSnapshot()[stgy.Name][pairID("BTC/USDT")]; !ok || !otherCore.PairEnabled(pairID("BTC/USDT")) {
		t.Fatalf("another core state was changed while finalizing runtime pair: stg=%v pairs=%v",
			otherCore.StrategyTimeFramesSnapshot(), otherCore.AdmissionPairs())
	}
}

func TestFinalizePairRotationWithoutCoreTouchesNoCoreState(t *testing.T) {
	otherCore, otherErr := core.NewState(nil)
	if otherErr != nil {
		t.Fatal(otherErr)
	}
	defer otherCore.Close()
	otherCore.SetPairs([]int32{pairID("BTC/USDT")}, nil)
	otherCore.SetStrategyTimeFrame("runtime", pairID("BTC/USDT"), "1s")
	strategyState := NewState()
	stgy := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{},
		Spec: strat.Spec{
			Name: "runtime",
		},
	}
	job := &strat.StratJob{
		Strat:     stgy,
		Ins:       &orm.Instrument{ID: 1, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		TimeFrame: "1s",
		Account:   config.DefAcc,
	}
	Of(job).SetPairRemovalPending(true)
	strategyState.accJobs[config.DefAcc] = map[strat.EnvKey]map[string]*strat.StratJob{
		ek("BTC/USDT", "1s"): {stgy.Name: job},
	}
	strategyState.pairStrats[pairID("BTC/USDT")] = map[string]*strat.TradeStrat{stgy.Name: stgy}

	FinalizePairRotation(strategyState)

	if len(strategyState.accJobs) != 0 || len(strategyState.pairStrats) != 0 {
		t.Fatalf("unbound explicit state kept the finalized job: jobs=%v strats=%v", strategyState.accJobs, strategyState.pairStrats)
	}
	if _, ok := otherCore.StrategyTimeFramesSnapshot()[stgy.Name][pairID("BTC/USDT")]; !ok || !otherCore.PairEnabled(pairID("BTC/USDT")) {
		t.Fatalf("unbound explicit state changed an unrelated core state: stg=%v pairs=%v",
			otherCore.StrategyTimeFramesSnapshot(), otherCore.AdmissionPairs())
	}
}

func TestUpdatePairs_CloseOnRemoveMissingHookHasNoSideEffects(t *testing.T) {
	coreState, state := newPairUpdateRuntime(t)
	state.SetPairUpdateHooks(PairUpdateHooks{})
	seedJobWithOrder(coreState, state, "BTC/USDT", "1s", "stg", true)
	stg := state.pairStrats[pairID("BTC/USDT")]["stg"]
	job := state.accJobs[config.DefAcc][ek("BTC/USDT", "1s")]["stg"]
	before := Of(job).ExecutionSnapshot().MaxOpenLong
	if _, err := UpdatePairs(stg, PairUpdateReq{StrategyState: state, Core: coreState, Remove: []string{"BTC/USDT"}, CloseOnRemove: true}); err == nil {
		t.Fatal("expected error without ExitOrders hook")
	}
	if Of(job).PairRemovalPending() || Of(job).ExecutionSnapshot().MaxOpenLong != before {
		t.Fatalf("failed update left side effects: pending=%v maxLong=%d->%d", Of(job).PairRemovalPending(), before, Of(job).ExecutionSnapshot().MaxOpenLong)
	}
}
