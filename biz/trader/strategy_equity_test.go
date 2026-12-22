package trader

import (
	"context"
	"math"
	"testing"

	"github.com/banbox/banbot/opt/metrics"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/sasha-s/go-deadlock"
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

// attrScenario is four overlapping orders of three strategies in two markets over four days, marked to market
// every hour: A (trend, crypto) h2-h60 shows 0.1*h, final 6; B (revert, cn) h10-h80 shows 0.1*(h-10), final 7;
// C (carry, crypto) h30-h90 shows -0.05*(h-30), final -3; D (trend, cn) h40- open, shows 0.1*(h-40).
// The hourly rows are built with the recorder's own sumOpenProfit, so the stored split is what a live bot writes.
type attrOd struct {
	od               *ormo.InOutOrder
	enter, exit      int64
	per, from, final float64
}

func attrScenario() (orders []*ormo.InOutOrder, rows []*ormo.EquitySnapshot) {
	defs := []attrOd{
		{od: seOrder(1, "trend", "BTC/USDT", 2, 60, 6), enter: 2, exit: 60, per: 0.1, from: 0, final: 6},
		{od: seOrder(2, "revert", "600000", 10, 80, 7), enter: 10, exit: 80, per: 0.1, from: 10, final: 7},
		{od: seOrder(3, "carry", "ETH/USDT", 30, 90, -3), enter: 30, exit: 90, per: -0.05, from: 30, final: -3},
		{od: seOrder(4, "trend", "600000", 40, 0, 0), enter: 40, exit: 0, per: 0.1, from: 40},
	}
	for _, d := range defs {
		orders = append(orders, d.od)
	}
	var lock deadlock.Mutex
	for h := int64(1); h <= 96; h++ {
		open := map[int64]*ormo.InOutOrder{}
		closed := 0.0
		for _, d := range defs {
			switch {
			case d.exit > 0 && d.exit <= h:
				closed += d.final
			case d.enter <= h:
				d.od.Profit = d.per * float64(h-int64(d.from))
				d.od.Status = ormo.InOutStatusFullEnter
				open[d.od.ID] = d.od
			}
		}
		pnl, n, attr := sumOpenProfit(open, &lock, seMarket)
		rows = append(rows, &ormo.EquitySnapshot{TaskID: 1, TsMS: seStart + h*seHour, BotPnL: closed + pnl,
			BotEquity: 1000 + closed + pnl, Currency: "USDT", OpenOrders: n, OpenAttr: attr})
	}
	// the orders as the database holds them at the end: the open one at its current Profit
	for _, d := range defs {
		if d.exit > 0 {
			d.od.Profit, d.od.Status = d.final, ormo.InOutStatusFullExit
		} else {
			d.od.Profit = d.per * float64(96-int64(d.from))
		}
	}
	return orders, rows
}

// Open lots of every past day go to their own strategy and market from the stored split: nothing is unattributed.
func TestBuildStrategyEquityUsesStoredOpenSplit(t *testing.T) {
	orders, rows := attrScenario()
	se := BuildStrategyEquity(rows, 1000, "USDT", orders, StrategyEquityArgs{MarketOf: seMarket})
	seCheck(t, se)
	if len(se.Dates) != 4 {
		t.Fatalf("dates %v", se.Dates)
	}
	// h24: A 2.4, B 1.4. h48: A 4.8, B 3.8, C -0.9, D 0.8. h72: A 6 closed, B 6.2, C -2.1, D 3.2. h96: A 6, B 7, C -3, D 5.6.
	seWant(t, "trend", se.Strategies.Series["trend"], []float64{2.4, 5.6, 9.2, 11.6})
	seWant(t, "revert", se.Strategies.Series["revert"], []float64{1.4, 3.8, 6.2, 7})
	seWant(t, "carry", se.Strategies.Series["carry"], []float64{0, -0.9, -2.1, -3})
	seWant(t, "crypto", se.Markets.Series["crypto_main"], []float64{2.4, 3.9, 3.9, 3})
	seWant(t, "cn", se.Markets.Series["cn_stock"], []float64{1.4, 4.6, 9.4, 12.6})
	seWant(t, "strategy unattributed", se.Strategies.Unattributed, []float64{0, 0, 0, 0})
	seWant(t, "market unattributed", se.Markets.Unattributed, []float64{0, 0, 0, 0})
}

// Rows written before the split existed carry the open profit of a multi-group day in unattributed (a single open
// group is still deduced); rows with the split next to them are attributed exactly.
func TestBuildStrategyEquityOldRowsStayUnattributed(t *testing.T) {
	orders, rows := attrScenario()
	for _, r := range rows {
		if r.TsMS <= seStart+72*seHour { // history from before the change
			r.OpenAttr = nil
		}
	}
	se := BuildStrategyEquity(rows, 1000, "USDT", orders, StrategyEquityArgs{MarketOf: seMarket})
	seCheck(t, se)
	// old days: h24 two groups open (2.4 + 1.4), h48 four groups (4.8+3.8-0.9+0.8), h72 B, C and D open (6.2-2.1+3.2),
	// A (closed, 6) is exact.
	seWant(t, "strategy unattributed", se.Strategies.Unattributed, []float64{3.8, 8.5, 7.3, 0})
	seWant(t, "market unattributed", se.Markets.Unattributed, []float64{3.8, 8.5, 7.3, 0})
	seWant(t, "trend", se.Strategies.Series["trend"], []float64{0, 0, 6, 11.6})
	seWant(t, "crypto", se.Markets.Series["crypto_main"], []float64{0, 0, 6, 3})
	seWant(t, "cn", se.Markets.Series["cn_stock"], []float64{0, 0, 0, 12.6})
}

// A snapshot read at 23:55 closes the day: an order that exited between that instant and the day end (still open in
// the snapshot) is counted open, not twice.
func TestBuildStrategyEquityClosesOrdersAtSnapshotInstant(t *testing.T) {
	od := seOrder(1, "trend", "BTC/USDT", 2, 23, 5) // exits at 23:00 of day 1
	od.ExitAt = seStart + 23*seHour + 58*60000
	rows := []*ormo.EquitySnapshot{
		{TaskID: 1, TsMS: seStart + 23*seHour + 55*60000, BotPnL: 4, BotEquity: 1004, Currency: "USDT", OpenOrders: 1,
			OpenAttr: &ormo.OpenAttr{Strategies: map[string]float64{"trend": 4}, Markets: map[string]float64{"crypto_main": 4}}},
		{TaskID: 1, TsMS: seStart + 24*seHour + 5*60000, BotPnL: 5, BotEquity: 1005, Currency: "USDT", OpenAttr: &ormo.OpenAttr{}},
	}
	se := BuildStrategyEquity(rows, 1000, "USDT", []*ormo.InOutOrder{od}, StrategyEquityArgs{MarketOf: seMarket})
	seCheck(t, se)
	seWant(t, "trend", se.Strategies.Series["trend"], []float64{4, 5})
	seWant(t, "unattributed", se.Strategies.Unattributed, []float64{0, 0})
}

// SQLite round trip: the recorder-built rows and the orders go through the order database and the reader.
func TestReadStrategyEquityStoredSplitRoundTrip(t *testing.T) {
	_, state, task, _, _ := equityRecorderFixture(t)
	state.SetLive(true)
	ctx := context.Background()
	orders, rows := attrScenario()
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
	_, conn, err := state.Conn(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := ormo.EnsureEquitySnapshotTable(ctx, conn); err != nil {
		t.Fatal(err)
	}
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
	seWant(t, "trend", se.Strategies.Series["trend"], []float64{2.4, 5.6, 9.2, 11.6})
	seWant(t, "carry", se.Strategies.Series["carry"], []float64{0, -0.9, -2.1, -3})
	seWant(t, "cn", se.Markets.Series["cn_stock"], []float64{1.4, 4.6, 9.4, 12.6})
	seWant(t, "strategy unattributed", se.Strategies.Unattributed, []float64{0, 0, 0, 0})
	seWant(t, "market unattributed", se.Markets.Unattributed, []float64{0, 0, 0, 0})
}

// sumOpenProfit (the recorder's pass) splits the open Profit per strategy and market, skips closed orders, names the
// ownerless group "unknown", and its split sums to the open pnl it returns.
func TestSumOpenProfitSplitsPerStrategyAndMarket(t *testing.T) {
	var lock deadlock.Mutex
	noOwner := seOrder(4, "", "BTC/USDT", 1, 0, 0.25)
	closed := seOrder(5, "trend", "BTC/USDT", 1, 5, 99)
	open := map[int64]*ormo.InOutOrder{}
	for _, od := range []*ormo.InOutOrder{seOrder(1, "trend", "BTC/USDT", 1, 0, 1.5), seOrder(2, "trend", "600000", 1, 0, 2),
		seOrder(3, "revert", "600000", 1, 0, -0.5), noOwner, closed} {
		open[od.ID] = od
	}
	pnl, n, attr := sumOpenProfit(open, &lock, seMarket)
	if pnl != 3.25 || n != 4 {
		t.Fatalf("pnl %v n %d", pnl, n)
	}
	seWant(t, "strategies", []float64{attr.Strategies["trend"], attr.Strategies["revert"], attr.Strategies[metrics.UnknownDim]}, []float64{3.5, -0.5, 0.25})
	seWant(t, "markets", []float64{attr.Markets["crypto_main"], attr.Markets["cn_stock"]}, []float64{1.75, 1.5})
	if _, _, flat := sumOpenProfit(nil, &lock, nil); flat == nil || len(flat.Strategies) != 0 {
		t.Fatalf("a flat account still carries a (known, empty) split: %+v", flat)
	}
}

// An execution account stores no open orders: the live point takes the open split collected from memory.
func TestBuildStrategyEquityLiveOpenSplitWithoutStoredOpenOrders(t *testing.T) {
	now := int64(1_700_000_000_000)
	se := BuildStrategyEquity(nil, 1000, "USDT", nil, StrategyEquityArgs{NowMS: now, NowBotPnL: -3,
		NowOpen: &ormo.OpenAttr{Strategies: map[string]float64{"hold": -3}, Markets: map[string]float64{"crypto": -3}}})
	got := se.Strategies.Series["hold"]
	if len(got) != 1 || got[0] != -3 || se.Strategies.Unattributed[0] != 0 || se.Markets.Series["crypto"][0] != -3 {
		t.Fatalf("live point = %+v / %+v", se.Strategies, se.Markets)
	}
}
