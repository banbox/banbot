package trader

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
)

// Stored funding is bounded by the backtest window: a settlement after TimeRange.EndMS was not observable.
func TestStoredFundingStopsAtBacktestCutoff(t *testing.T) {
	const symbol = "FUNDCUT/USDT:USDT"
	const endMS = int64(1_700_006_400_000)
	const stepMS = int64(8 * 3600 * 1000)
	mgr := setupLocalCleanupTest(t, true, false)
	mgr.WalletDeps.Config = config.NewSpecWithDirs(&config.Config{
		TimeRange: &config.TimeTuple{StartMS: endMS - 2*stepMS, EndMS: endMS},
	}, t.TempDir(), "")
	mgr.RuntimeCore.SetMode(core.ModeBacktest)
	mgr.Symbols = catalog.NewCatalogWithAllocatorForVenue(catalog.NewSIDAllocator(), "binance")
	if err := mgr.Symbols.CacheChecked(&orm.Instrument{
		ID: 1, Scope: "binance", Kind: orm.KindPerp, Symbol: symbol,
	}); err != nil {
		t.Fatal(err)
	}
	row := func(openMS, settleMS int64) *orm.DataRecord {
		return &orm.DataRecord{Sid: 1, TimeMS: openMS, EndMS: settleMS, Closed: true, Values: map[string]any{"rate": 0.001}}
	}
	mgr.FundingRepo = &stubBizFundingRepo{rows: map[int32][]*orm.DataRecord{1: {
		row(endMS-2*stepMS, endMS-stepMS),
		row(endMS-stepMS, endMS),
		// Opens inside the window but settles after it.
		row(endMS-1, endMS+stepMS-1),
		row(endMS, endMS+stepMS),
	}}}
	points, ok := mgr.SymbolFundingPoints(1)
	if !ok || len(points) != 2 || points[0].AtMS != endMS-stepMS || points[1].AtMS != endMS {
		t.Fatalf("funding points = %+v", points)
	}
}
