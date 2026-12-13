package trader

import (
	"math"
	"strings"
	"testing"

	orderspkg "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
)

// These constants come from the existing TS profile, rather than another
// implementation of its algorithm. Keep the two historical paths distinct.
func TestOHLCProfileFixedNumericalBehavior(t *testing.T) {
	for _, test := range []struct {
		name                      string
		legacy                    bool
		close, price, triggerRate float64
	}{
		{"legacy rising", true, 105, 96.5, 5.0 / 35},
		{"current rising", false, 105, 101.75, 11.0 / 42.5},
		{"legacy falling", true, 95, 103.5, 25.0 / 35},
		{"current falling", false, 95, 98.25, 31.0 / 42.5},
	} {
		t.Run(test.name, func(t *testing.T) {
			bar := &orm.SeriesOHLCV{Time: 1000, Open: 100, High: 110, Low: 90, Close: test.close, Volume: 10, Quote: 1000, TradeNum: 7}
			if got := orderspkg.SimMarketPriceWithLegacy(bar, .1, test.legacy); math.Abs(got-test.price) > 1e-12 {
				t.Fatalf("market price %.17g, want %.17g", got, test.price)
			}
			if got := orderspkg.SimMarketRateWithLegacy(bar, 95, true, true, 0, test.legacy); math.Abs(got-test.triggerRate) > 1e-12 {
				t.Fatalf("trigger rate %.17g, want %.17g", got, test.triggerRate)
			}
			cut := orderspkg.CutSeriesFromRateWithLegacy(bar, 60_000, .1, test.legacy)
			if cut.Time != 7000 || cut.Volume != 9 || cut.Quote != 1000 || cut.TradeNum != 7 || cut.Close != test.close || math.Abs(cut.Open-test.price) > 1e-12 {
				t.Fatalf("cut metadata or price changed: %+v", cut)
			}
		})
	}
	flat := &orm.SeriesOHLCV{Open: 100, High: 100, Low: 100, Close: 100}
	for _, legacy := range []bool{true, false} {
		if orderspkg.SimMarketPriceWithLegacy(flat, .5, legacy) != 100 || orderspkg.SimMarketRateWithLegacy(flat, 100, true, true, 0, legacy) != .5 {
			t.Fatal("flat-bar historical behavior changed")
		}
		if orderspkg.SimMarketRateWithLegacy(nil, 100, true, true, .7, legacy) != .7 || orderspkg.SimMarketRateWithLegacy(flat, 110, true, true, .7, legacy) != .7 {
			t.Fatal("missing-bar/gap trigger behavior changed")
		}
	}
}

func TestOHLCProfilePendingExitFixedReplay(t *testing.T) {
	const startMS = int64(1_700_000_040_000)
	for _, test := range []struct {
		name, orderType, side string
		legacy                bool
		limit, wantPrice      float64
		wantOffset            int64
		wantCount             int
	}{
		{"legacy market", banexg.OdTypeMarket, banexg.OdSideSell, true, 0, 91.25, 15_000, 1},
		{"current market", banexg.OdTypeMarket, banexg.OdSideSell, false, 0, 95.375, 15_000, 1},
		{"legacy buy limit", banexg.OdTypeLimit, banexg.OdSideBuy, true, 95, 95, 8_000, 1},
		{"current buy limit", banexg.OdTypeLimit, banexg.OdSideBuy, false, 95, 95, 15_000, 1},
		{"legacy sell limit", banexg.OdTypeLimit, banexg.OdSideSell, true, 105, 105, 42_000, 1},
		{"current sell limit", banexg.OdTypeLimit, banexg.OdSideSell, false, 105, 105, 43_000, 1},
		{"buy price improvement", banexg.OdTypeLimit, banexg.OdSideBuy, true, 105, 100, 0, 1},
		{"sell price improvement", banexg.OdTypeLimit, banexg.OdSideSell, false, 95, 100, 0, 1},
		{"unfilled buy", banexg.OdTypeLimit, banexg.OdSideBuy, true, 85, 0, 0, 0},
		{"unfilled sell", banexg.OdTypeLimit, banexg.OdSideSell, false, 115, 0, 0, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			mgr := setupLocalCleanupTest(t, true, false)
			mgr.RuntimeCfg.LegacyIntrabar = test.legacy
			mgr.Clock.SetTimeMS(startMS + 60_000)
			od := cleanupPendingExit(1, "OHLC/USDT:USDT")
			od.Exit.CreateAt, od.Exit.OrderType, od.Exit.Side, od.Exit.Price = startMS, test.orderType, test.side, test.limit
			od.BindState(mgr.OrderState())
			seedLedgerOrdersForTest(t, mgr, od)
			callbacks := 0
			mgr.CallBack = func(*ormo.InOutOrder, bool) {
				callbacks++
				mgr.RuntimeCore.AddSimOrder()
			}
			event := orm.NewDataSeriesFromKline(&orm.Instrument{ID: 1, Symbol: od.Symbol}, "1m", &banexg.Kline{Time: startMS, Open: 100, High: 110, Low: 90, Close: 105}, nil, true, true)
			event.Values["custom"] = int64(17)
			count, newCount, err := mgr.FillPendingOrdersPass([]*ormo.InOutOrder{od}, event)
			if err != nil {
				t.Fatal(err)
			}
			if count != test.wantCount || callbacks != test.wantCount || newCount != test.wantCount {
				t.Fatalf("count/callback/new = %d/%d/%d", count, callbacks, newCount)
			}
			mgr.RuntimeCore.AddSimOrder()
			if mgr.RuntimeCore.NewSimOrderCount() != newCount {
				t.Fatal("matching pass remained active after callback completion")
			}
			if count != 0 && (od.Exit.Average != test.wantPrice || od.Exit.UpdateAt != startMS+test.wantOffset || od.Exit.Filled != 1 || od.Status != ormo.InOutStatusFullExit) {
				t.Fatalf("fill = %+v, expected price=%g at offset=%d", od.Exit, test.wantPrice, test.wantOffset)
			}
			if event.Values["custom"] != int64(17) {
				t.Fatal("custom series value changed")
			}
		})
	}
}

func TestOHLCProfileRejectsNonFinitePendingFill(t *testing.T) {
	const startMS int64 = 1_700_000_040_000
	const symbol = "OHLC/USDT:USDT"
	for _, test := range []struct {
		name        string
		enter, stop bool
		ocoGroup    string
	}{
		{name: "entry NaN", enter: true},
		{name: "exit NaN"},
		{name: "stop entry infinity", stop: true},
		{name: "OCO stop entry infinity", stop: true, ocoGroup: "group"},
	} {
		t.Run(test.name, func(t *testing.T) {
			mgr := setupLocalCleanupTest(t, true, false)
			mgr.Clock.SetTimeMS(startMS + 60_000)
			mgr.CallBack = func(*ormo.InOutOrder, bool) {
				t.Error("fill callback ran for a non-finite price")
			}
			od := cleanupPendingExit(1, symbol)
			order := od.Exit
			if test.enter || test.stop {
				od.Status, od.ExitTag, od.Exit = ormo.InOutStatusInit, "", nil
				order = od.Enter
				order.Price, order.Filled, order.Status = 0, 0, ormo.OdStatusInit
			}
			order.CreateAt = startMS
			bar := &banexg.Kline{Time: startMS, Open: math.NaN(), High: 110, Low: 90, Close: 105}
			if test.stop {
				bar.Open, bar.High = 100, math.Inf(1)
				od.Stop, od.OCOGroup = math.Inf(1), test.ocoGroup
			}
			event := orm.NewDataSeriesFromKline(&orm.Instrument{ID: 1, Symbol: symbol}, "1m", bar, nil, false, true)
			beforeOrder, beforeStatus, beforeStop := *order, od.Status, od.Stop
			count, _, err := mgr.FillPendingOrdersPass([]*ormo.InOutOrder{od}, event)
			if count != 0 || *order != beforeOrder || od.Status != beforeStatus || od.Stop != beforeStop || od.ExitAt != 0 {
				t.Errorf("rejected fill changed order state: count=%d order=%+v status=%d stop=%v exitAt=%d", count, order, od.Status, od.Stop, od.ExitAt)
			}
			if err == nil || err.Code != core.ErrInvalidCost {
				t.Fatalf("expected invalid fill price error, got %v", err)
			}
			for _, context := range []string{"non-finite", symbol, "bar_time=1700000040000", "open=", "high=", "low=90", "close=105", "fill_rate="} {
				if !strings.Contains(err.Error(), context) {
					t.Errorf("error missing %q: %v", context, err)
				}
			}
		})
	}
}

func TestOHLCProfileOCORejectsInvalidCandidateInEitherOrder(t *testing.T) {
	const startMS int64 = 1_700_000_040_000
	exs := &orm.Instrument{ID: 1, Symbol: "OHLC/USDT:USDT", Base: "OHLC", Quote: "USDT", Settle: "USDT"}
	for _, name := range []string{"finite first", "invalid first"} {
		t.Run(name, func(t *testing.T) {
			mgr := setupLocalCleanupTest(t, true, false)
			mgr.Clock.SetTimeMS(startMS + 60_000)
			finite := ohlcPendingEntry(1, exs.Symbol, startMS)
			finite.Stop, finite.OCOGroup = 95, "group"
			invalid := ohlcPendingEntry(2, exs.Symbol, startMS)
			invalid.OCOGroup = finite.OCOGroup
			orders := []*ormo.InOutOrder{finite, invalid}
			if name == "invalid first" {
				orders[0], orders[1] = orders[1], orders[0]
			}
			event := orm.NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
				Time: startMS, Open: 100, High: math.Inf(1), Low: 90, Close: 105,
			}, nil, false, true)

			count, _, err := mgr.FillPendingOrdersPass(orders, event)
			if count != 0 || finite.Stop != 95 || finite.Status != ormo.InOutStatusInit || invalid.Status != ormo.InOutStatusInit {
				t.Errorf("invalid OCO group changed order state: count=%d finite stop=%v statuses=%d/%d",
					count, finite.Stop, finite.Status, invalid.Status)
			}
			if err == nil || err.Code != core.ErrInvalidCost || !strings.Contains(err.Error(), "price=NaN") {
				t.Fatalf("expected diagnostic for invalid candidate, got %v", err)
			}
		})
	}
}

func TestOHLCProfileRejectedFillKeepsLaterStopArmed(t *testing.T) {
	const startMS int64 = 1_700_000_040_000
	exs := &orm.Instrument{ID: 1, Symbol: "OHLC/USDT:USDT", Base: "OHLC", Quote: "USDT", Settle: "USDT"}
	mgr := setupLocalCleanupTest(t, true, false)
	mgr.Clock.SetTimeMS(startMS + 60_000)
	mgr.RuntimeCfg.SlippageBps = 100

	// On the flat bar, the market fill at rate 0.25 overflows with slippage.
	// The stop-limit matches at rate 0.5 with a finite price and no slippage.
	barPrice := math.MaxFloat64
	later := ohlcPendingEntry(1, exs.Symbol, startMS)
	later.Stop, later.Enter.Price, later.Enter.OrderType = barPrice, barPrice, banexg.OdTypeLimit
	earlier := ohlcPendingEntry(2, exs.Symbol, startMS)
	event := orm.NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
		Time: startMS, Open: barPrice, High: barPrice, Low: barPrice, Close: barPrice,
	}, nil, false, true)

	count, _, err := mgr.FillPendingOrdersPass([]*ormo.InOutOrder{later, earlier}, event)
	if count != 0 || later.Stop != barPrice || later.Status != ormo.InOutStatusInit {
		t.Errorf("later stop changed before its action executed: count=%d stop=%v status=%d", count, later.Stop, later.Status)
	}
	if err == nil || err.Code != core.ErrInvalidCost || !strings.Contains(err.Error(), "fill_rate=0.25") {
		t.Fatalf("expected diagnostic for earlier market fill, got %v", err)
	}
}

func ohlcPendingEntry(id int64, symbol string, createAt int64) *ormo.InOutOrder {
	return &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: id, Symbol: symbol, Timeframe: "1m", Status: ormo.InOutStatusInit},
		Enter: &ormo.ExOrder{
			Enter: true, OrderType: banexg.OdTypeMarket, Side: banexg.OdSideBuy, CreateAt: createAt,
		},
	}
}

func TestOHLCProfileProtectiveExitPreservesTSCallbacks(t *testing.T) {
	const startMS = int64(1_700_000_040_000)
	for _, test := range []struct {
		name             string
		slLimit, tpLimit float64
		wantPrice        float64
		wantOffset       int64
		wantTag          string
		callbacks        int
	}{
		{"SL wins both hits", 0, 0, 95, 8_572, "fixed_sl", 1},
		{"SL limit retains maker", 100, 0, 100, 34_286, "fixed_sl", 1},
		{"blocked SL suppresses TP", 115, 0, 0, 0, "", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			mgr := setupLocalCleanupTest(t, true, false)
			mgr.RuntimeCfg.LegacyIntrabar = true
			mgr.Clock.SetTimeMS(startMS + 60_000)
			od := cleanupPendingExit(1, "OHLC/USDT:USDT")
			od.Exit, od.ExitTag, od.Leverage = nil, "", 1
			od.Enter.Symbol = od.Symbol
			mgr.OrderState().SetTask(mgr.Account, &ormo.BotTask{ID: 1})
			od.TaskID = 1
			od.BindState(mgr.OrderState())
			od.SetInfo(ormo.OdInfoStopLoss, &ormo.TriggerState{ExitTrigger: &ormo.ExitTrigger{Price: 95, Limit: test.slLimit, Tag: "fixed_sl"}})
			od.SetInfo(ormo.OdInfoTakeProfit, &ormo.TriggerState{ExitTrigger: &ormo.ExitTrigger{Price: 105, Limit: test.tpLimit, Tag: "fixed_tp"}})
			seedLedgerOrdersForTest(t, mgr, od)
			callbacks := 0
			mgr.CallBack = func(callbackOrder *ormo.InOutOrder, isEnter bool) {
				callbacks++
				if callbackOrder != od || isEnter || callbackOrder.Status != ormo.InOutStatusFullExit {
					t.Fatal("callback saw wrong order/phase")
				}
			}
			bar := &orm.SeriesOHLCV{Time: startMS, Open: 100, High: 110, Low: 90, Close: 105}
			if err := mgr.TryFillTriggers(od, bar, "1m", 0); err != nil {
				t.Fatal(err)
			}
			if callbacks != test.callbacks || !od.GetStopLoss().Hit || !od.GetTakeProfit().Hit || od.ExitTag != test.wantTag {
				t.Fatalf("callbacks=%d tag=%s", callbacks, od.ExitTag)
			}
			if callbacks > 0 {
				if math.Abs(od.Exit.Average-test.wantPrice) > 1e-12 || od.ExitAt != startMS+test.wantOffset || od.GetInfoString(ormo.OdInfoSLTP) != "yes" {
					t.Fatalf("protection exit=%+v at=%d", od.Exit, od.ExitAt)
				}
				wantType := banexg.OdTypeMarket
				if test.slLimit > 0 {
					wantType = core.OdTypeLimitMaker
				}
				if od.Exit.OrderType != wantType {
					t.Fatalf("order type=%s, want %s", od.Exit.OrderType, wantType)
				}
			}
		})
	}
}

func BenchmarkTSOHLCProfile(b *testing.B) {
	bar := &orm.SeriesOHLCV{Open: 100, High: 110, Low: 90, Close: 105}
	var result float64
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		rate := orderspkg.SimMarketRateWithLegacy(bar, 95, true, true, .1, i&1 == 0)
		result += orderspkg.SimMarketPriceWithLegacy(bar, rate, i&1 == 0)
	}
	if result == 0 {
		b.Fatal("profile not evaluated")
	}
}

// A stop without its own tag is labelled by the price result at the candidate price minus entry/exit fees
// (v0.9.7); accumulated funding must not flip the sign.
func TestStopExitTagIgnoresFunding(t *testing.T) {
	const startMS = int64(1_700_000_040_000)
	for _, test := range []struct {
		name     string
		slPrice  float64
		funding  float64
		enterFee float64
		wantTag  string
	}{
		{"losing stop, positive funding", 95, 1000, 0, core.ExitTagStopLoss},
		{"price gain but fee loss, positive funding", 100.5, 1000, 1, core.ExitTagStopLoss},
		{"net gain, negative funding", 105, -1000, 0, core.ExitTagSLTake},
	} {
		t.Run(test.name, func(t *testing.T) {
			mgr := setupLocalCleanupTest(t, true, false)
			mgr.RuntimeCfg.LegacyIntrabar = true
			mgr.Clock.SetTimeMS(startMS + 60_000)
			od := cleanupPendingExit(1, "OHLC/USDT:USDT")
			od.Exit, od.ExitTag, od.Leverage = nil, "", 1
			od.Enter.Symbol = od.Symbol
			od.Enter.Price, od.Enter.Average = 100, 100
			od.Enter.FeeQuote = test.enterFee
			mgr.OrderState().SetTask(mgr.Account, &ormo.BotTask{ID: 1})
			od.TaskID = 1
			od.BindState(mgr.OrderState())
			od.SetLedger(&ormo.OrderLedger{Funding: test.funding})
			od.SetInfo(ormo.OdInfoStopLoss, &ormo.TriggerState{ExitTrigger: &ormo.ExitTrigger{Price: test.slPrice, Limit: test.slPrice}})
			seedLedgerOrdersForTest(t, mgr, od)
			bar := &orm.SeriesOHLCV{Time: startMS, Open: 106, High: 110, Low: 90, Close: 100}
			if err := mgr.TryFillTriggers(od, bar, "1m", 0); err != nil {
				t.Fatal(err)
			}
			if od.ExitTag != test.wantTag {
				t.Fatalf("exit tag=%q want %q (exit=%+v)", od.ExitTag, test.wantTag, od.Exit)
			}
		})
	}
}
