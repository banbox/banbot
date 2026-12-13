package orm

import (
	"context"
	exgmarket "github.com/banbox/banbot/exg/market"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type localReadExchange struct {
	banexg.BanExchange
	info   *banexg.ExgInfo
	market *banexg.Market
}

func (e *localReadExchange) Info() *banexg.ExgInfo { return e.info }

func (e *localReadExchange) GetMarket(string) (*banexg.Market, *errs.Error) {
	return e.market, nil
}

func (e *localReadExchange) HasApi(string, string) bool { return false }

func TestFastBulkOHLCVNoDownloadStillReadsLocalRows(t *testing.T) {
	testutil.RequireIntegration(t)
	storage := openIntegrationPg(t)

	const (
		symbol = "LOCAL/USDT"
		tf     = "1m"
	)
	sid := int32(time.Now().UnixNano()%1_000_000 + 4_000_000)
	// A minute-aligned bar label: the query window is aligned to the bar grid, so an off-grid label is never read.
	startMS := int64(1_700_000_040_000)
	exs := &Instrument{ID: sid, Scope: "local", Kind: KindSpot, Symbol: symbol, ListMs: 1}
	integrationSymbols.Cache(exs)
	exchange := &localReadExchange{
		info:   &banexg.ExgInfo{ID: exs.Scope, MarketType: exgmarket.MarketTypeOf(exs.Kind, exs.Inverse)},
		market: &banexg.Market{Symbol: symbol, Type: exgmarket.MarketTypeOf(exs.Kind, exs.Inverse), Spot: true},
	}
	q, conn, err := integrationConn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	defer q.db.Exec(context.Background(), `DELETE FROM `+exs.BarTable(tf)+` WHERE sid = $1`, sid)
	if _, err := q.InsertKLines(tf, sid, []*banexg.Kline{{Time: startMS, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 3}}); err != nil {
		t.Fatal(err)
	}

	// A private strict-replay configuration: the back-test options clip every proof against this coverage.
	cfg := config.Config{BTStrict: true, BTNoKlineDownload: true}
	cfg.HistoricalCoverage = &config.HistoricalCoverageConfig{
		BaselineEndMS: startMS + 60_000,
		Bars: map[string]map[string][]config.HistoricalCoverageRange{
			symbol: {tf: {{StartMS: startMS, StopMS: startMS + 60_000}}},
		},
	}
	options := NewKlineRuntimeOptions(core.NewStateWith(core.WithMode(core.ModeBacktest)), &cfg, time.Now().UnixMilli(), storage)
	var got []*banexg.Kline
	err = FastBulkOHLCVWithSymbolStateAndOptions(integrationSymbols, exchange, []string{symbol}, tf, startMS, startMS+60_000, 0,
		func(_, _ string, rows []*banexg.Kline, _ []*AdjInfo) { got = rows }, options)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Time != startMS || got[0].Close != 1.5 {
		t.Fatalf("expected prefetched local row, got %+v", got)
	}
}
