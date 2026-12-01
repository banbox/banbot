package biz

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

// Stored funding is bounded by the backtest window: a settlement after TimeRange.EndMS was not observable.
func TestStoredFundingStopsAtBacktestCutoff(t *testing.T) {
	const symbol = "FUNDCUT/USDT:USDT"
	const endMS = int64(1_700_006_400_000)
	const stepMS = int64(8 * 3600 * 1000)
	mgr := setupLocalCleanupTest(t, true, false)
	mgr.walletDeps.Config = config.NewSnapshotWithDirs(&config.Config{
		TimeRange: &config.TimeTuple{StartMS: endMS - 2*stepMS, EndMS: endMS},
	}, t.TempDir(), "")
	mgr.runtimeCore.SetRunMode(core.RunModeBackTest)
	mgr.symbols = orm.NewSymbolStateWithAllocatorAndIdentity(orm.NewSIDAllocator(), "binance", banexg.MarketLinear)
	if err := mgr.symbols.CacheExSymbolChecked(&orm.ExSymbol{
		ID: 1, Exchange: "binance", Market: banexg.MarketLinear, Symbol: symbol,
	}); err != nil {
		t.Fatal(err)
	}
	row := func(openMS, settleMS int64) *orm.DataRecord {
		return &orm.DataRecord{Sid: 1, TimeMS: openMS, EndMS: settleMS, Closed: true, Values: map[string]any{"rate": 0.001}}
	}
	mgr.fundingRepo = &stubBizFundingRepo{rows: map[int32][]*orm.DataRecord{1: {
		row(endMS-2*stepMS, endMS-stepMS),
		row(endMS-stepMS, endMS),
		// Opens inside the window but settles after it.
		row(endMS-1, endMS+stepMS-1),
		row(endMS, endMS+stepMS),
	}}}
	points, ok := mgr.symbolFundingPoints(symbol)
	if !ok || len(points) != 2 || points[0].AtMS != endMS-stepMS || points[1].AtMS != endMS {
		t.Fatalf("funding points = %+v", points)
	}
}
