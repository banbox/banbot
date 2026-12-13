package engine

import (
	"testing"

	"github.com/banbox/banbot/btime"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
)

// scoringStateForTest binds a backtest strategy state whose clock is valid, so
// K-line scoring options come only from this runtime's config.
func scoringStateForTest(cfg *config.Config, symbols *catalog.Catalog, exchange banexg.BanExchange) *State {
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(1_700_000_000_000)
	return NewStateWithEnv(&rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: clock, Config: config.WrapSpec(cfg, ""), Symbols: symbols, Markets: exgmarket.MarketsOf(exchange)})
}

func TestCalcPairTfScoresDoesNotSkipDiscoveryForFrozenStaticPairs(t *testing.T) {
	state := scoringStateForTest(&config.Config{
		BTStrict: true, BTNoKlineDownload: true, RunTimeframes: []string{"15m", "1h"},
		PairMgr: &config.PairMgrConfig{},
	}, nil, nil)

	// A nil exchange proves strict static pairs still reach K-line discovery.
	_, err := state.CalcPairTfScores([]*orm.Instrument{{ID: 1, Symbol: "BTC/USDT:USDT"}, {ID: 2, Symbol: "ETH/USDT:USDT"}})
	if err == nil {
		t.Fatal("CalcPairTfScores unexpectedly skipped K-line discovery")
	}
}

func TestCalcPairTfScoresWithStateRequiresExplicitExchange(t *testing.T) {
	symbols := catalog.NewCatalogForVenue("runtime")
	state := scoringStateForTest(&config.Config{BTNoKlineDownload: true, RunTimeframes: []string{"15m"}}, symbols, nil)

	_, err := state.CalcPairTfScores([]*orm.Instrument{{ID: 1, Scope: "binance", Symbol: "BTC/USDT:USDT"}})
	if err == nil || err.Code != core.ErrExgNotInit {
		t.Fatalf("explicit scoring fallback error = %v, want ErrExgNotInit", err)
	}
	// there is no process-wide strategy state to fall back to
	if _, nilErr := (*State)(nil).CalcPairTfScores([]*orm.Instrument{{ID: 1, Scope: "binance", Symbol: "BTC/USDT:USDT"}}); nilErr == nil || nilErr.Code != core.ErrRunTime {
		t.Fatalf("scoring without a strategy state: error = %v, want ErrRunTime", nilErr)
	}
}
