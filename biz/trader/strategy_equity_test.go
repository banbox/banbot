package trader

import (
	"context"
	"math"
	"testing"

	"github.com/banbox/banbot/opt/metrics"
	"github.com/banbox/banbot/orm/ormo"
)

const (
	seHour  = int64(3600000)
	seStart = int64(1700006400000) // 2023-11-15 00:00 UTC
)

func seOrder(id int64, strat, sym string, enterH, exitH int64, profit float64) *ormo.InOutOrder {
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id, TaskID: 1, Symbol: sym, Strategy: strat, Profit: profit,
		EnterAt: seStart + enterH*seHour, Status: ormo.InOutStatusFullEnter},
		Enter: &ormo.ExOrder{Enter: true, Filled: 1, Average: 1, Status: ormo.OdStatusClosed}}
	if exitH > 0 {
		od.ExitAt, od.Status = seStart+exitH*seHour, ormo.InOutStatusFullExit
		od.Exit = &ormo.ExOrder{Filled: 1, Average: 1, Status: ormo.OdStatusClosed}
	}
	return od
}

// rowsFor writes an hourly bot curve: base + closed profit + the open profit given by open(h).
func rowsFor(base float64, hours int64, orders []*ormo.InOutOrder, open func(h int64) float64) []*ormo.EquitySnapshot {
	var rows []*ormo.EquitySnapshot
	for h := int64(1); h <= hours; h++ {
		ts := seStart + h*seHour
		pnl := open(h)
		for _, od := range orders {
			if od.Status == ormo.InOutStatusFullExit && od.ExitAt <= ts {
				pnl += od.Profit
			}
		}
		rows = append(rows, &ormo.EquitySnapshot{TaskID: 1, TsMS: ts, BotPnL: pnl, BotEquity: base + pnl, Currency: "USDT"})
	}
	return rows
}

func seMarket(sym string) string {
	if sym == "600000" {
		return "cn_stock"
	}
	return "crypto_main"
}

func seCheck(t *testing.T, se *metrics.StrategyEquity) {
	t.Helper()
	for i := range se.Dates {
		for name, dim := range map[string]*metrics.EquityDim{"strategies": &se.Strategies, "markets": &se.Markets} {
			if got := se.SumDim(dim, i); math.Abs(got-se.Equity[i]) > 1e-9 {
				t.Fatalf("%s[%d]: initial + series + unattributed = %v, equity %v", name, i, got, se.Equity[i])
			}
		}
	}
}

func seWant(t *testing.T, name string, got, want []float64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s = %v, want %v", name, got, want)
	}
	for i := range want {
		if math.Abs(got[i]-want[i]) > 1e-9 {
			t.Fatalf("%s = %v, want %v", name, got, want)
		}
	}
}

// Closed orders are exact per day; an open order of a day is deduced exactly when it is the only open lot of that
// day, so the series sum to the bot equity with nothing left unattributed.
func TestBuildStrategyEquityDeducesSingleOpenGroup(t *testing.T) {
	orders := []*ormo.InOutOrder{
		seOrder(1, "trend", "BTC/USDT", 2, 30, 10), // closes on day 2
		seOrder(2, "revert", "600000", 5, 60, 4),   // closes on day 3
		seOrder(3, "trend", "BTC/USDT", 70, 0, 2),  // open at the end
	}
	// day 1: orders 1 and 2 open with 6 and 1 -> two groups open, unknown without a valuer
	open := func(h int64) float64 {
		switch {
		case h < 30:
			return 7
		case h < 60:
			return 1.5
		case h >= 70:
			return 2
		}
		return 0
	}
	rows := rowsFor(1000, 72, orders, open)
	se := BuildStrategyEquity(rows, 1000, "USDT", orders, StrategyEquityArgs{MarketOf: seMarket})
	seCheck(t, se)
	if len(se.Dates) != 3 || se.Dates[0] != seStart+24*seHour {
		t.Fatalf("dates %v", se.Dates)
	}
	// day 1 (h24): two strategies open -> 7 unattributed. day 2 (h48): order 1 closed (10), order 2 open (1.5, the
	// only open group) -> deduced to revert. day 3 (h72): all closed but order 3 open (2): deduced to trend.
	seWant(t, "trend", se.Strategies.Series["trend"], []float64{0, 10, 12})
	seWant(t, "revert", se.Strategies.Series["revert"], []float64{0, 1.5, 4})
	seWant(t, "unattributed", se.Strategies.Unattributed, []float64{7, 0, 0})
	seWant(t, "cn_stock", se.Markets.Series["cn_stock"], []float64{0, 1.5, 4})
	seWant(t, "crypto_main", se.Markets.Series["crypto_main"], []float64{0, 10, 12})
}

// With a valuer the open lots of a past day are attributed per order and nothing is left over.
func TestBuildStrategyEquityValuerAttributesOpenLots(t *testing.T) {
	orders := []*ormo.InOutOrder{seOrder(1, "trend", "BTC/USDT", 2, 30, 10), seOrder(2, "revert", "600000", 5, 60, 4)}
	rows := rowsFor(1000, 72, orders, func(h int64) float64 {
		if h < 30 {
			return 7 // 6 + 1
		}
		if h < 60 {
			return 1.5
		}
		return 0
	})
	valuer := func(o metrics.AttrOrder, at int64) (float64, bool) {
		if o.Strategy == "trend" {
			return 6, true
		}
		return map[bool]float64{true: 1, false: 1.5}[at < seStart+30*seHour], true
	}
	se := BuildStrategyEquity(rows, 1000, "USDT", orders, StrategyEquityArgs{MarketOf: seMarket, OpenValue: valuer})
	seCheck(t, se)
	seWant(t, "trend", se.Strategies.Series["trend"], []float64{6, 10, 10})
	seWant(t, "revert", se.Strategies.Series["revert"], []float64{1, 1.5, 4})
	seWant(t, "unattributed", se.Strategies.Unattributed, []float64{0, 0, 0})
	seWant(t, "unattributed markets", se.Markets.Unattributed, []float64{0, 0, 0})
}

// The live end counts open orders at their current Profit, like the bot curve; a flow the orders do not carry
// stays in unattributed and the rule holds.
func TestBuildStrategyEquityLiveEnd(t *testing.T) {
	orders := []*ormo.InOutOrder{seOrder(1, "trend", "BTC/USDT", 2, 30, 10), seOrder(2, "revert", "600000", 40, 0, -3)}
	rows := rowsFor(1000, 30, orders, func(h int64) float64 { return 0 })
	now := seStart + 50*seHour
	se := BuildStrategyEquity(rows, 1000, "USDT", orders, StrategyEquityArgs{MarketOf: seMarket, NowMS: now, NowBotPnL: 7 + 0.5})
	seCheck(t, se)
	last := len(se.Dates) - 1
	if se.Dates[last] != now || se.Equity[last] != 1007.5 {
		t.Fatalf("live point %v %v", se.Dates[last], se.Equity[last])
	}
	if se.Strategies.Series["revert"][last] != -3 || se.Strategies.Series["trend"][last] != 10 {
		t.Fatalf("live contributions %v", se.Strategies.Series)
	}
	if got := se.Strategies.Unattributed[last]; math.Abs(got-0.5) > 1e-9 { // 7.5 - (10 - 3)
		t.Fatalf("unattributed %v", got)
	}
}

// ReadStrategyEquity reads the snapshots and orders of a task from the persisted order database.
func TestReadStrategyEquityFromDatabase(t *testing.T) {
	_, state, task, _, _ := equityRecorderFixture(t)
	state.SetLive(true)
	ctx := context.Background()
	orders := []*ormo.InOutOrder{seOrder(1, "trend", "BTC/USDT", 2, 30, 10), seOrder(2, "revert", "600000", 5, 60, 4)}
	for _, od := range orders {
		od.TaskID, od.ID, od.Enter.TaskID = task, 0, task
		if od.Exit != nil {
			od.Exit.TaskID = task
		}
		od.BindState(state)
		od.DirtyMain, od.DirtyEnter, od.DirtyExit = true, true, od.Exit != nil
		if err := od.Save(ctx); err != nil {
			t.Fatal(err)
		}
	}
	rows := rowsFor(1000, 72, orders, func(h int64) float64 { return 0 })
	_, conn, err := state.Conn(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	_ = ormo.EnsureEquitySnapshotTable(ctx, conn)
	for _, r := range rows {
		r.TaskID = task
		if err := ormo.InsertEquitySnapshot(ctx, conn, r); err != nil {
			t.Fatal(err)
		}
	}
	conn.Close()
	_, rconn, err := state.ReadConn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rconn.Close()
	se, err := ReadStrategyEquity(ctx, rconn, task, StrategyEquityArgs{MarketOf: seMarket})
	if err != nil {
		t.Fatal(err)
	}
	seCheck(t, se)
	if len(se.Dates) != 3 || se.Initial != 1000 || se.Currency != "USDT" {
		t.Fatalf("block %+v", se)
	}
	seWant(t, "trend", se.Strategies.Series["trend"], []float64{0, 10, 10})
	seWant(t, "revert", se.Strategies.Series["revert"], []float64{0, 0, 4})
	seWant(t, "unattributed", se.Strategies.Unattributed, []float64{0, 0, 0})
}
