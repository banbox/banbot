package engine

import (
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
)

func TestNewStrategyRequireReturnsBadConfigAndDoesNotPolluteCache(t *testing.T) {
	const name = "ts08_require_probe"
	strat.RegisterStrategy(name, func(pol *config.RunPolicyConfig) *strat.TradeStrat {
		fast := pol.DefInt("fast", 10, nil)
		slow := pol.DefInt("slow", 30, nil)
		pol.Require(fast < slow, "fast must be less than slow")
		return &strat.TradeStrat{
			Spec: strat.Spec{
				RunTimeFrames: []string{"1h"},
			},
		}
	})
	t.Cleanup(func() { strat.UnregisterStrategy(name) })

	state := NewState()
	badPol := &config.RunPolicyConfig{
		Name:   name,
		Params: map[string]float64{"fast": 30, "slow": 10},
	}
	if stgy, err := state.NewStrategyChecked(badPol); stgy != nil || err == nil {
		t.Fatalf("NewStrategyChecked(badPol) = (%v, %v), want nil and BadConfig", stgy, err)
	} else if err.Code != core.ErrBadConfig || err.Short() != "[BadConfig] fast must be less than slow" {
		t.Fatalf("NewStrategyChecked error = code %d short %q", err.Code, err.Short())
	}

	if err := CheckPolicy(badPol); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("CheckPolicy(badPol) = %v, want BadConfig", err)
	}

	goodPol := &config.RunPolicyConfig{
		Name:   name,
		Params: map[string]float64{"fast": 10, "slow": 30},
	}
	if stgy, err := state.NewStrategyChecked(goodPol); err != nil || stgy == nil {
		t.Fatalf("NewStrategyChecked(goodPol) = (%v, %v), want valid strategy", stgy, err)
	}
}

func TestNewStrategyExplicitConstructorPanicBecomesBadConfig(t *testing.T) {
	const name = "ts08_explicit_panic_probe"
	strat.RegisterStrategy(name, func(pol *config.RunPolicyConfig) *strat.TradeStrat {
		fast := pol.DefInt("fast", 10, nil)
		slow := pol.DefInt("slow", 30, nil)
		if fast >= slow {
			panic("require fast < slow")
		}
		return &strat.TradeStrat{
			Spec: strat.Spec{
				RunTimeFrames: []string{"1h"},
			},
		}
	})
	t.Cleanup(func() { strat.UnregisterStrategy(name) })

	state := NewState()
	pol := &config.RunPolicyConfig{
		Name:   name,
		Params: map[string]float64{"fast": 20, "slow": 20},
	}
	stgy, err := state.NewStrategyChecked(pol)
	if stgy != nil || err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("NewStrategyChecked = (%v, %v), want BadConfig", stgy, err)
	}
	if err.Short() != "[BadConfig] require fast < slow" {
		t.Fatalf("Short() = %q, want %q", err.Short(), "[BadConfig] require fast < slow")
	}
}

func TestUnknownStrategyReturnsBadConfigDuringPairScoring(t *testing.T) {
	const name = "ma:demo"
	cfg := &config.Config{Policies: []*config.RunPolicyConfig{{Name: name, RunTimeframes: []string{"1h"}}}}
	state := NewState()
	if _, err := calcPairTfScoresWithConfig(state, cfg, nil, 0, []*orm.Instrument{{ID: 1, Symbol: "BTC/USDT:USDT"}}); err == nil ||
		err.Code != core.ErrBadConfig || !strings.Contains(err.Short(), "strategy not found: "+name) {
		t.Fatalf("pair scoring error = %v, want BadConfig for %s", err, name)
	}
	if err := CheckPolicy(cfg.Policies[0]); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("policy check error = %v, want BadConfig", err)
	}
}

func TestRuntimeErrorsInConstructorAreNeverClassifiedAsBadConfig(t *testing.T) {
	cases := []struct {
		name string
		fn   strat.FuncMakeStrat
	}{
		{
			name: "nil_pointer_dereference",
			fn: func(*config.RunPolicyConfig) *strat.TradeStrat {
				var ptr *int
				_ = *ptr
				return &strat.TradeStrat{
					Spec: strat.Spec{
						RunTimeFrames: []string{"1h"},
					},
				}
			},
		},
		{
			name: "index_out_of_range",
			fn: func(*config.RunPolicyConfig) *strat.TradeStrat {
				items := []int{1}
				_ = items[3]
				return &strat.TradeStrat{
					Spec: strat.Spec{
						RunTimeFrames: []string{"1h"},
					},
				}
			},
		},
		{
			name: "divide_by_zero",
			fn: func(pol *config.RunPolicyConfig) *strat.TradeStrat {
				zero := pol.DefInt("z", 0, nil)
				_ = 100 / zero
				return &strat.TradeStrat{
					Spec: strat.Spec{
						RunTimeFrames: []string{"1h"},
					},
				}
			},
		},
		{
			name: "type_assertion",
			fn: func(*config.RunPolicyConfig) *strat.TradeStrat {
				var v any = 42
				_ = v.(string)
				return &strat.TradeStrat{
					Spec: strat.Spec{
						RunTimeFrames: []string{"1h"},
					},
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stratName := "ts08_rtbug_" + tc.name
			strat.RegisterStrategy(stratName, tc.fn)
			t.Cleanup(func() { strat.UnregisterStrategy(stratName) })

			state := NewState()
			pol := &config.RunPolicyConfig{Name: stratName}

			for _, label := range []string{"NewStrategyChecked", "NewChecked"} {
				var recovered any
				func() {
					defer func() { recovered = recover() }()
					if label == "NewStrategyChecked" {
						_, _ = state.NewStrategyChecked(pol)
					} else {
						_ = CheckPolicy(pol)
					}
				}()
				if recovered == nil {
					t.Fatalf("%s swallowed genuine runtime panic %s", label, tc.name)
				}
				if _, isBad := config.AsBadParamError(recovered); isBad {
					t.Fatalf("%s misclassified %s as BadParamError: %v", label, tc.name, recovered)
				}
				if _, isRuntime := recovered.(runtime.Error); !isRuntime {
					t.Fatalf("%s recovered %T (%v), want runtime.Error", label, recovered, recovered)
				}
			}
		})
	}
}

func TestLoadStratJobsAndCalcPairTfScoresPropagateBadConfigAndReleaseLocks(t *testing.T) {
	const name = "ts08_load_jobs_bad_config"
	strat.RegisterStrategy(name, func(pol *config.RunPolicyConfig) *strat.TradeStrat {
		fast := pol.DefInt("fast", 10, nil)
		slow := pol.DefInt("slow", 30, nil)
		pol.Requiref(fast < slow, "require fast < slow (got %d >= %d)", fast, slow)
		return &strat.TradeStrat{
			Spec: strat.Spec{
				RunTimeFrames: []string{"1h"},
			},
		}
	})
	t.Cleanup(func() { strat.UnregisterStrategy(name) })

	runtimeCore, coreErr := core.NewState(nil)
	if coreErr != nil {
		t.Fatal(coreErr)
	}
	defer runtimeCore.Close()
	runtimeCore.SetMode(core.ModeBacktest)
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(1_700_000_000_000)

	symbols := catalog.NewCatalogForVenue("binance")
	if err := symbols.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "binance", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT", ListMs: 1_600_000_000_000},
		{ID: 2, Scope: "binance", Kind: orm.KindPerp, Symbol: "ETH/USDT:USDT", Base: "ETH", Quote: "USDT", Settle: "USDT", ListMs: 1_600_000_000_000},
	}); err != nil {
		t.Fatal(err)
	}

	t.Run("policy level Require failure", func(t *testing.T) {
		cfg := &config.Config{
			Markets:       config.SingleMarket("crypto", "binance", "linear"),
			BaseCurrency:  "USDT",
			RunTimeframes: []string{"1h"},
			Pairs:         []string{"BTC/USDT:USDT"},
			Accounts:      map[string]*config.AccountConfig{"default": {}},
			Policies: []*config.RunPolicyConfig{{
				Name:   name,
				Params: map[string]float64{"fast": 40, "slow": 20},
			}},
		}
		strategyState := NewStateWithEnv(&rtenv.Env{Core: runtimeCore, Clock: clock, Config: config.WrapSpec(cfg, ""), Symbols: symbols})
		orders := ormo.NewOrderState()
		strategyState.BindRuntimeOrders(orders)

		if _, err := strategyState.CalcPairTfScores(pairsOf(symbols, cfg.Pairs)); err == nil ||
			err.Code != core.ErrBadConfig || !strings.Contains(err.Short(), "[BadConfig] require fast < slow") {
			t.Fatalf("CalcPairTfScores error = %v, want BadConfig", err)
		}

		tfScores := map[int32]map[string]float64{1: {"1h": 1}}
		_, _, err := strategyState.LoadJobs(pairsOf(symbols, cfg.Pairs), tfScores, orders)
		if err == nil || err.Code != core.ErrBadConfig || !strings.Contains(err.Short(), "[BadConfig] require fast < slow (got 40 >= 20)") {
			t.Fatalf("LoadStratJobs error = %v, want BadConfig", err)
		}

		done := make(chan struct{})
		go func() {
			strategyState.Reset()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("LoadStratJobs left jobs lock held after BadConfig")
		}
	})

	t.Run("pair_params override Require failure", func(t *testing.T) {
		cfg := &config.Config{
			Markets:       config.SingleMarket("crypto", "binance", "linear"),
			BaseCurrency:  "USDT",
			RunTimeframes: []string{"1h"},
			Pairs:         []string{"BTC/USDT:USDT", "ETH/USDT:USDT"},
			Accounts:      map[string]*config.AccountConfig{"default": {}},
			Policies: []*config.RunPolicyConfig{{
				Name:   name,
				Params: map[string]float64{"fast": 10, "slow": 30},
				PairParams: map[string]map[string]float64{
					"ETH/USDT:USDT": {"fast": 50, "slow": 25},
				},
			}},
		}
		strategyState := NewStateWithEnv(&rtenv.Env{Core: runtimeCore, Clock: clock, Config: config.WrapSpec(cfg, ""), Symbols: symbols})
		orders := ormo.NewOrderState()
		strategyState.BindRuntimeOrders(orders)

		tfScores := map[int32]map[string]float64{1: {"1h": 1}, 2: {"1h": 1}}
		_, _, err := strategyState.LoadJobs(pairsOf(symbols, cfg.Pairs), tfScores, orders)
		if err == nil || err.Code != core.ErrBadConfig || !strings.Contains(err.Short(), "[BadConfig] require fast < slow (got 50 >= 25)") {
			t.Fatalf("pair_params LoadStratJobs error = %v, want BadConfig", err)
		}
	})
}

// pairsOf resolves symbol names to the catalog's instruments.
func pairsOf(symbols *catalog.Catalog, names []string) []*orm.Instrument {
	items := make([]*orm.Instrument, 0, len(names))
	for _, name := range names {
		ins, err := symbols.Lookup(name)
		if err != nil {
			panic(err)
		}
		items = append(items, ins)
	}
	return items
}
