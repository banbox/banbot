package strat

import (
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/rtenv"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// scoringStateForTest binds a backtest strategy state whose clock is valid, so
// K-line scoring options come only from this runtime's config.
func scoringStateForTest(cfg *config.Config, symbols *orm.Catalog, exchange banexg.BanExchange) *State {
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(1_700_000_000_000)
	return NewStateWithEnv(&rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: clock, Config: config.WrapSnapshot(cfg, ""), Symbols: symbols, Markets: exg.MarketsOf(exchange)})
}

func TestCalcPairTfScoresDoesNotSkipDiscoveryForFrozenStaticPairs(t *testing.T) {
	state := scoringStateForTest(&config.Config{
		BTStrict: true, BTNoKlineDownload: true, RunTimeframes: []string{"15m", "1h"},
		PairMgr: &config.PairMgrConfig{},
	}, nil, nil)

	// A nil exchange proves strict static pairs still reach K-line discovery.
	_, err := CalcPairTfScoresWithState(state, nil, nil, []*orm.Instrument{{ID: 1, Symbol: "BTC/USDT:USDT"}, {ID: 2, Symbol: "ETH/USDT:USDT"}})
	if err == nil {
		t.Fatal("CalcPairTfScoresWithState unexpectedly skipped K-line discovery")
	}
}

func TestCalcPairTfScoresWithStateRequiresExplicitExchange(t *testing.T) {
	symbols := orm.NewCatalogForVenue("runtime")
	state := scoringStateForTest(&config.Config{BTNoKlineDownload: true, RunTimeframes: []string{"15m"}}, symbols, nil)

	_, err := CalcPairTfScoresWithState(state, symbols, nil, []*orm.Instrument{{ID: 1, Scope: "binance", Symbol: "BTC/USDT:USDT"}})
	if err == nil || err.Code != core.ErrExgNotInit {
		t.Fatalf("explicit scoring fallback error = %v, want ErrExgNotInit", err)
	}
	// there is no process-wide strategy state to fall back to
	if _, nilErr := CalcPairTfScoresWithState(nil, symbols, nil, []*orm.Instrument{{ID: 1, Scope: "binance", Symbol: "BTC/USDT:USDT"}}); nilErr == nil || nilErr.Code != core.ErrRunTime {
		t.Fatalf("scoring without a strategy state: error = %v, want ErrRunTime", nilErr)
	}
}

// noMarketExchange is a stub exchange that knows no market: symbol resolution fails with an error instead of
// dereferencing the nil embedded interface, and the calls prove which exchange was consulted.
type noMarketExchange struct {
	banexg.BanExchange
	getMarketCalls int
	infoCalls      int
}

func (e *noMarketExchange) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	e.getMarketCalls++
	return nil, errs.NewMsg(errs.CodeSymbolInvalid, "unknown %s", symbol)
}

func (e *noMarketExchange) Info() *banexg.ExgInfo {
	e.infoCalls++
	return &banexg.ExgInfo{ID: "binance", MarketType: "linear"}
}

// A scoring run uses the exchange it is given. Without download (bt_no_kline_download, non-strict) it reads
// the library: it gets as far as resolving the symbol through that exchange and fails there, not with a
// "download is disabled" error.
func TestCalcPairTfScoresUsesGivenExchange(t *testing.T) {
	stub := &noMarketExchange{}
	symbols := orm.NewCatalogForVenue("binance")
	state := scoringStateForTest(&config.Config{BTNoKlineDownload: true, RunTimeframes: []string{"15m"}}, symbols, nil)

	_, err := CalcPairTfScoresWithState(state, symbols, stub, []*orm.Instrument{{ID: 1, Scope: "binance", Symbol: "BTC/USDT:USDT"}})
	if err == nil || err.Code == errs.CodeNotSupport {
		t.Fatalf("scoring error = %v, want a symbol resolution error (no download-disabled rejection)", err)
	}
	// the catalog resolves a symbol on the venue the given exchange names (it no longer asks it for the market)
	if stub.getMarketCalls+stub.infoCalls == 0 {
		t.Fatal("the given exchange was not consulted")
	}
	// there is no process-wide exchange to fall back to
	if _, nilErr := CalcPairTfScoresWithState(state, symbols, nil, []*orm.Instrument{{ID: 1, Scope: "binance", Symbol: "BTC/USDT:USDT"}}); nilErr == nil || nilErr.Code != core.ErrExgNotInit {
		t.Fatalf("scoring without an exchange: error = %v, want ErrExgNotInit", nilErr)
	}
}
