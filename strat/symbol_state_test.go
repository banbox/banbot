package strat

import (
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
)

// bindSpotMarket gives the catalog one spot market on the venue of its instruments, so names resolve through it.
func bindSpotMarket(symbols *catalog.Catalog, venueID string, symbolNames ...string) {
	venue := marketsJobsVenue(venueID, banexg.MarketSpot, symbolNames...)
	markets := &exgmarket.Markets{}
	markets.AddMarket(&exgmarket.MarketCtx{Label: "spot", Type: banexg.MarketSpot, Accounts: []string{"default"}}, venue, venue)
	symbols.BindMarkets(markets)
}

func TestCallStratSymbolsUsesOnlyGivenSymbolState(t *testing.T) {
	const exgName, market = "state-test", "spot"

	explicit := catalog.NewCatalogForVenue(exgName)
	explicit.Cache(&orm.Instrument{
		ID: 2, Scope: exgName, Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
	})
	other := catalog.NewCatalogForVenue(exgName)
	other.Cache(&orm.Instrument{
		ID: 7, Scope: exgName, Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
	})
	bindSpotMarket(explicit, exgName, "BTC/USDT")
	bindSpotMarket(other, exgName, "BTC/USDT")

	for wantID, symbols := range map[int32]*catalog.Catalog{2: explicit, 7: other} {
		stgy := &TradeStrat{
			Handlers: Handlers{
				OnSymbols: func(names []string) []string { return append(names, "BTC/USDT") },
			},
		}
		got, callErr := callSymbols(nil, nil, symbols, stgy, nil, map[int32]map[string]float64{wantID: {}})
		if callErr != nil {
			t.Fatalf("explicit lookup failed: %v", callErr)
		}
		if len(got) != 1 || got[0].ID != wantID {
			t.Fatalf("explicit lookup returned %+v, want sid %d", got, wantID)
		}
	}

	// Without a symbol state there is nothing to resolve against: the process-local catalog (sid 1) is not consulted.
	stgy := &TradeStrat{
		Handlers: Handlers{
			OnSymbols: func(names []string) []string { return append(names, "BTC/USDT") },
		},
	}
	missing, missingErr := callSymbols(nil, nil, nil, stgy, nil, map[int32]map[string]float64{})
	if missingErr == nil || len(missing) != 0 {
		t.Fatalf("lookup without a symbol state returned %+v, %v; want an error", missing, missingErr)
	}
}

func TestCollectDataSubsResolvesOnlyThroughGivenSymbolState(t *testing.T) {
	const exgName, market = "state-test", "spot"

	other := catalog.NewCatalog()
	other.Cache(&orm.Instrument{
		ID: 3, Scope: exgName, Kind: orm.KindSpot, Symbol: "SIDE/USDT", Base: "SIDE", Quote: "USDT",
	})

	explicit := catalog.NewCatalog()
	explicit.Cache(&orm.Instrument{
		ID: 4, Scope: exgName, Kind: orm.KindSpot, Symbol: "SIDE/USDT", Base: "SIDE", Quote: "USDT",
	})
	job := &StratJob{
		Ins: &orm.Instrument{ID: 5, Scope: exgName, Kind: orm.KindSpot, Symbol: "MAIN/USDT", Base: "MAIN", Quote: "USDT"},
		Strat: &TradeStrat{
			Handlers: Handlers{
				OnPairInfos: func(*StratJob) []*PairSub {
					return []*PairSub{{Pair: "SIDE/USDT", TimeFrame: "1h"}}
				},
			},
		},
	}

	explicitSubs := CollectDataSubsWithSymbolState(explicit, job)
	if len(explicitSubs) != 1 || explicitSubs[0].Ins.ID != 4 {
		t.Fatalf("explicit subscription returned %+v, want sid 4", explicitSubs)
	}
	otherSubs := CollectDataSubsWithSymbolState(other, job)
	if len(otherSubs) != 1 || otherSubs[0].Ins.ID != 3 {
		t.Fatalf("second state subscription returned %+v, want sid 3", otherSubs)
	}
	// A job without a symbol state has no catalog to resolve the side pair against.
	if unbound := CollectDataSubs(job); len(unbound) != 0 {
		t.Fatalf("unbound job resolved %+v without a symbol state", unbound)
	}
}

func TestBoundStratJobUsesExplicitSymbolStateForSubsAndSetData(t *testing.T) {
	const exgName, market = "state-bound-test", "spot"

	explicit := catalog.NewCatalog()
	explicit.Cache(&orm.Instrument{
		ID: 4, Scope: exgName, Kind: orm.KindSpot, Symbol: "SIDE/USDT", Base: "SIDE", Quote: "USDT",
	})
	job := &StratJob{rt: &jobRuntime{symbols: explicit},

		Ins:       &orm.Instrument{ID: 5, Scope: exgName, Kind: orm.KindSpot, Symbol: "MAIN/USDT", Base: "MAIN", Quote: "USDT"},
		TimeFrame: "1m",
		Strat: &TradeStrat{
			Handlers: Handlers{
				OnPairInfos: func(*StratJob) []*PairSub {
					return []*PairSub{{Pair: "SIDE/USDT", TimeFrame: "1h"}}
				},
			},
		},
	}

	subs := CollectDataSubs(job)
	if len(subs) != 1 || subs[0].Ins.ID != 4 {
		t.Fatalf("bound subscription returned %+v, want sid 4", subs)
	}
	job.Eng().SetData(&orm.DataSeries{
		Source: orm.SeriesSourceKline, Sid: job.Ins.ID, TimeMS: 100, EndMS: 200,
		TimeFrame: "1m", Values: map[string]any{"close": 1.0},
	})
	if job.DataHub.Get("1h", orm.SeriesSourceKline, 4) == nil {
		t.Fatal("SetData did not configure the explicit side-input symbol")
	}
	if job.DataHub.Get("1h", orm.SeriesSourceKline, 3) != nil {
		t.Fatal("SetData configured the legacy side-input symbol")
	}
}
