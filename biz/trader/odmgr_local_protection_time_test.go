package trader

import (
	"testing"

	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type protectionTimeExchange struct{ cleanupTestExchange }

func (*protectionTimeExchange) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	return &banexg.Market{Symbol: symbol, Type: banexg.MarketLinear}, nil
}

func (*protectionTimeExchange) PrecPrice(_ *banexg.Market, v float64) (float64, *errs.Error) {
	return v, nil
}

func (*protectionTimeExchange) PrecCost(_ *banexg.Market, v float64) (float64, *errs.Error) {
	return v, nil
}

func (*protectionTimeExchange) CalcMaintMargin(string, float64) (float64, *errs.Error) { return 0, nil }

// A protection hit later in the entry bar is matched on the remainder of that bar; its time must be mapped back to
// the whole bar and never precede the entry.
func TestProtectionFillAfterMidBarEntryIsNotBackdated(t *testing.T) {
	const startMS = int64(1_700_000_040_000)
	const symbol = "OHLC/USDT:USDT"
	for _, legacy := range []bool{false, true} {
		mgr := setupLocalCleanupTest(t, true, false)
		mgr.RuntimeCfg.LegacyIntrabar = legacy
		if err := mgr.Symbols.SetInstruments([]*orm.Instrument{ledgerInsForTest(1, symbol, orm.KindPerp)}); err != nil {
			t.Fatal(err)
		}
		rebindExchangeForTest(mgr, &protectionTimeExchange{})
		mgr.WalletsForOrder().SetWallets(map[string]float64{"USDT": 1000})
		mgr.Clock.SetTimeMS(startMS + 60_000)
		od := cleanupPendingExit(1, symbol)
		od.Sid, od.Exit, od.ExitTag, od.Leverage, od.Status = 1, nil, "", 1, ormo.InOutStatusInit
		od.Enter.Symbol, od.Enter.CreateAt, od.Enter.Price, od.Enter.Average = symbol, startMS, 0, 0
		od.Enter.Filled, od.Enter.Status = 0, ormo.OdStatusInit
		mgr.OrderState().SetTask(mgr.Account, &ormo.BotTask{ID: 1})
		od.TaskID = 1
		od.BindState(mgr.OrderState())
		od.SetInfo(ormo.OdInfoStopLoss, &ormo.TriggerState{ExitTrigger: &ormo.ExitTrigger{Price: 92, Tag: "sl"}})
		mgr.CallBack = func(*ormo.InOutOrder, bool) {}
		mgr.Prices.SetBarPriceAt(mgr.Clock.TimeMS(), insForTest(t, mgr.Symbols, symbol, 0), 100)
		event := orm.NewDataSeriesFromKline(&orm.Instrument{ID: 1, Symbol: symbol}, "1m",
			&banexg.Kline{Time: startMS, Open: 100, High: 110, Low: 90, Close: 105, Volume: 1}, nil, false, true)
		if _, err := mgr.FillPendingOrders([]*ormo.InOutOrder{od}, event); err != nil {
			t.Fatal(err)
		}
		if od.Exit == nil || od.Status != ormo.InOutStatusFullExit {
			t.Fatalf("legacy=%v: stop did not fill, status=%d", legacy, od.Status)
		}
		if od.Enter.UpdateAt != startMS+15_000 || od.Exit.UpdateAt < od.Enter.UpdateAt || od.Exit.UpdateAt > startMS+60_000 {
			t.Fatalf("legacy=%v: entry at +%dms, exit at +%dms", legacy, od.Enter.UpdateAt-startMS, od.Exit.UpdateAt-startMS)
		}
	}
}

// rebindExchangeForTest makes exchange the venue of the manager's (linear) market: manager, catalog and wallet
// resolve instruments to it.
func rebindExchangeForTest(mgr *orders.SimBroker, exchange banexg.BanExchange) {
	markets := marketsTyped(exchange, banexg.MarketLinear)
	mgr.Markets = markets
	mgr.Symbols.BindMarkets(markets)
	mgr.WalletsForOrder().RuntimeMarkets = markets
}
