package engine

import (
	"sync"
	"testing"

	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
)

func TestNewCacheUsesCompletePolicyIdentity(t *testing.T) {
	name := "cache_policy_identity_probe"
	t.Cleanup(func() { strat.UnregisterStrategy(name) })

	makeCalls := 0
	strat.RegisterStrategy(name, func(*config.RunPolicyConfig) *strat.TradeStrat {
		makeCalls++
		return &strat.TradeStrat{}
	})
	state := NewState()

	policies := []*config.RunPolicyConfig{
		{Name: name, StopLoss: "2%", Params: map[string]float64{"threshold": 0.0036}},
		{Name: name, StopLoss: "6%", Params: map[string]float64{"threshold": 0.0036}},
		{Name: name, StopLoss: "6%", Params: map[string]float64{"threshold": 0.0047}},
		{Index: 1, Name: name, StopLoss: "6%", Params: map[string]float64{"threshold": 0.0047}},
	}
	seen := make(map[*strat.TradeStrat]bool)
	for _, pol := range policies {
		stgy := state.NewStrategy(pol)
		if seen[stgy] {
			t.Fatalf("distinct policy reused cached strategy: %#v", pol)
		}
		seen[stgy] = true
		if stgy.Policy == nil || stgy.Policy.ToYaml() != pol.ToYaml() || stgy.Policy.ID() != pol.ID() {
			t.Fatal("strategy did not retain its policy")
		}
	}
	if makeCalls != len(policies) {
		t.Fatalf("strategy factory called %d times, want %d", makeCalls, len(policies))
	}
}

func TestNewCacheIsConcurrentSafe(t *testing.T) {
	name := "cache_concurrent_probe"
	t.Cleanup(func() { strat.UnregisterStrategy(name) })

	makeCalls := 0
	strat.RegisterStrategy(name, func(*config.RunPolicyConfig) *strat.TradeStrat {
		makeCalls++
		return &strat.TradeStrat{}
	})
	state := NewState()
	base := &config.RunPolicyConfig{Name: name, StopLoss: "2%", Params: map[string]float64{"threshold": 0.003938123456789}}
	const count = 32
	results := make(chan *strat.TradeStrat, count)
	var wg sync.WaitGroup
	for range count {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- state.NewStrategy(base.Clone())
		}()
	}
	wg.Wait()
	close(results)
	var first *strat.TradeStrat
	for stgy := range results {
		if first == nil {
			first = stgy
		} else if stgy != first {
			t.Fatal("equivalent concurrent policy missed cache")
		}
	}
	if makeCalls != 1 {
		t.Fatalf("strategy factory called %d times, want 1", makeCalls)
	}
}

func TestStatePolicyFiltersAreConcurrentSafe(t *testing.T) {
	// pair filters run on the runtime's core state, catalog and markets
	venue := exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "venue", MarketType: banexg.MarketSpot}})
	markets, symbols := exgmarket.MarketsOf(venue), ormCatalog.NewCatalogForVenue("venue")
	if err := symbols.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "venue", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		{ID: 2, Scope: "venue", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	symbols.BindMarkets(markets)
	state := NewStateWithEnv(&rtenv.Env{Core: &core.State{}, Config: config.WrapSpec(&config.Config{}, ""), Symbols: symbols, Markets: markets})
	pol := &config.RunPolicyConfig{
		Name:    "state-policy-filter-concurrency",
		Filters: []*config.CommonPairFilter{{Name: "ShuffleFilter"}},
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := getPolicyPairs(state, nil, nil, pol, []*orm.Instrument{symbols.BySID(1), symbols.BySID(2)}); err != nil {
				t.Errorf("get policy pairs: %v", err)
			}
		}()
	}
	wg.Wait()
	state.policyMu.Lock()
	cached := len(state.policyFilters[pol.ID()])
	state.policyMu.Unlock()
	if cached != 1 {
		t.Fatalf("state cached %d policy filters, want 1", cached)
	}
	// The filter cache lives in the strategy state: a missing state is rejected.
	if _, err := getPolicyPairs(nil, nil, nil, pol, []*orm.Instrument{symbols.BySID(1)}); err == nil || err.Code != core.ErrRunTime {
		t.Fatalf("policy pairs without an explicit strategy state: error = %v, want ErrRunTime", err)
	}
}

// CheckPolicy is the Runtime-free probe used by optimizers: every call builds
// in its own throwaway state and still reports the declared hyper-parameters
// on the caller's policy.
func TestCheckPolicyKeepsHyperParams(t *testing.T) {
	name := "cache_hit_hyper_probe"
	t.Cleanup(func() { strat.UnregisterStrategy(name) })
	makeCalls := 0
	strat.RegisterStrategy(name, func(pol *config.RunPolicyConfig) *strat.TradeStrat {
		makeCalls++
		pol.Def("zEntry", 1.5, core.PNorm(0.8, 3.0))
		pol.Def("atrMult", 2.5, core.PNorm(1.0, 5.0))
		return &strat.TradeStrat{}
	})
	initPol := &config.RunPolicyConfig{Name: name, RunTimeframes: []string{"1h"}}
	for win := 1; win <= 3; win++ {
		gp := initPol.Clone()
		if err := CheckPolicy(gp); err != nil {
			t.Fatalf("window %d: %v", win, err)
		}
		if n := len(gp.HyperParams()); n != 2 {
			t.Fatalf("window %d: hyper params = %d, want 2", win, n)
		}
	}
	if makeCalls != 3 {
		t.Fatalf("factory calls = %d, want 3 (no process-wide strategy cache)", makeCalls)
	}
}
