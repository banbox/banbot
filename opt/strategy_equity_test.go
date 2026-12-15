package opt

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/opt/metrics"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
)

const seDay = int64(86400000)

// strategyEquityRig is a two-market, three-strategy account driven through logState hour by hour. The wallet is
// kept at initial + the profit of the orders (+ deposit) so that the account equity equals what the orders say.
type strategyEquityRig struct {
	t       testing.TB
	r       *BTResult
	deps    *ReportDeps
	wallet  *account.VenueBalances
	start   int64
	initial float64
	deposit float64
	done    []*ormo.InOutOrder
	// openProfit, when set, gives the Profit an order shows at hour h while it is open (native currency); an
	// order's Profit is its final value from the hour it exits.
	openProfit func(h int64, od *ormo.InOutOrder) float64
}

func newStrategyEquityRig(t testing.TB) *strategyEquityRig {
	t.Helper()
	deps := replayReportDepsForTest(&config.Config{FxRates: map[string]float64{"CNY/USDT": 0.5}})
	start := int64(1700006400000) // 2023-11-15 00:00 UTC
	deps.Clock.SetTimeMS(start)
	deps.Market.Prices.SetCcyPricesAt(start, map[string]float64{"USDT": 1, "CNY": 0.5}, "")
	if err := deps.Symbols.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "cx", Asset: "crypto", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
		{ID: 2, Scope: "sx", Asset: "stock", Kind: orm.KindSpot, Symbol: "600000", Base: "600000", Quote: "CNY", Settle: "CNY"},
	}); err != nil {
		t.Fatal(err)
	}
	markets := &market.Markets{}
	markets.AddMarket(&market.MarketCtx{Label: "crypto_main"}, dimsVenue{id: "cx"}, nil)
	markets.AddMarket(&market.MarketCtx{Label: "cn_stock"}, dimsVenue{id: "sx"}, nil)
	deps.Symbols.BindMarkets(markets)
	wallet := biz.InitFakeWallets(deps.bizRuntimeDeps())
	wallet.Items = map[string]*account.ItemWallet{"USDT": {Coin: "USDT", Available: 1000}}
	r := NewBTResult()
	r.reportDeps = deps
	r.TotalInvest = 1000
	r.StartMS = start
	r.PlotEvery = 1 << 30
	return &strategyEquityRig{t: t, r: r, deps: deps, wallet: wallet, start: start, initial: 1000}
}

func (g *strategyEquityRig) order(id, sid int64, strat string, enterH, exitH int64, profit float64) *ormo.InOutOrder {
	sym := map[int64]string{1: "BTC/USDT", 2: "600000"}[sid]
	cur := map[int64]string{1: "USDT", 2: "CNY"}[sid]
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id, Sid: sid, Symbol: sym, Strategy: strat, Leverage: 1, Profit: profit,
		EnterAt: g.start + enterH*3600000, ExitAt: g.start + exitH*3600000, Status: ormo.InOutStatusFullEnter},
		Enter: &ormo.ExOrder{Filled: 1, Average: 1}, Exit: &ormo.ExOrder{}}
	od.SetInfo(ormo.OdInfoLedger, &ormo.OrderLedger{Currency: cur})
	return od
}

// run logs hours 1..hours; closing(h) lists the orders whose exit lands on hour h, openAt(h) the orders open then.
func (g *strategyEquityRig) run(hours int64, orders []*ormo.InOutOrder) {
	g.t.Helper()
	openMap, lock := g.deps.Orders.GetOpenODs(g.deps.account())
	var histPft float64
	finals := map[int64]float64{}
	for _, od := range orders {
		finals[od.ID] = od.Profit
	}
	for h := int64(1); h <= hours; h++ {
		now := g.start + h*3600000
		g.deps.Clock.SetTimeMS(now)
		lock.Lock()
		for _, od := range orders {
			if od.ExitAt == now {
				od.Profit = finals[od.ID]
				od.Status = ormo.InOutStatusFullExit
				delete(openMap, od.ID)
				g.deps.Orders.AddHistoricalOrder(od)
				histPft += od.Profit * rateOf(od)
			}
			if od.EnterAt == now && od.ExitAt > now {
				openMap[od.ID] = od
			}
		}
		var openPft float64
		for _, od := range openMap {
			if g.openProfit != nil {
				od.Profit = g.openProfit(h, od)
			}
			openPft += od.Profit * rateOf(od)
		}
		lock.Unlock()
		g.wallet.Items["USDT"].Available = g.initial + g.deposit + histPft + openPft
		g.r.TimeNum++
		g.r.logState(g.start, now, len(openMap))
	}
	g.r.EndMS = g.start + hours*3600000
}

func rateOf(od *ormo.InOutOrder) float64 {
	if od.Currency() == "CNY" {
		return 0.5
	}
	return 1
}

// finish runs the end-of-run collection like Collect does, after all orders are settled in the wallet.
func (g *strategyEquityRig) finish() *metrics.StrategyEquity {
	g.t.Helper()
	g.r.collectUlcer()
	g.r.collectStrategyEquity()
	return g.r.StrategyEquity
}

// checkSumRule asserts the documented rule for both dimensions on every grid day, and that both dimensions share
// the account grid of dailyEquity.
func checkSumRule(t *testing.T, r *BTResult, se *metrics.StrategyEquity) {
	t.Helper()
	if len(se.Dates) != len(r.DailyEquity) || len(se.Equity) != len(r.DailyEquity) {
		t.Fatalf("grid %d/%d rows vs dailyEquity %d", len(se.Dates), len(se.Equity), len(r.DailyEquity))
	}
	for i, row := range r.DailyEquity {
		if float64(se.Dates[i]) != row[0] || se.Equity[i] != row[1] {
			t.Fatalf("row %d: %d/%v vs dailyEquity %v", i, se.Dates[i], se.Equity[i], row)
		}
		for name, dim := range map[string]*metrics.EquityDim{"strategies": &se.Strategies, "markets": &se.Markets} {
			if got := se.SumDim(dim, i); math.Abs(got-se.Equity[i]) > 1e-9 {
				t.Fatalf("%s row %d: initial + series + unattributed = %v, equity %v", name, i, got, se.Equity[i])
			}
		}
	}
}

func closeTo(t *testing.T, name string, got, want []float64) {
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

// Several strategies in two markets and two currencies: closed profits, open lots at day ends, a partial day.
// Day grid: [start, d1, d2, d3, tail] (72 hours = 3 days).
func TestStrategyEquitySumsToAccountEquity(t *testing.T) {
	g := newStrategyEquityRig(t)
	orders := []*ormo.InOutOrder{
		g.order(1, 1, "trend", 2, 30, 10),  // closes on day 2
		g.order(2, 2, "revert", 5, 60, 4),  // CNY order (rate 0.5): closes on day 3
		g.order(3, 1, "trend", 20, 100, 3), // still open at the end of the run window (not closed in 72h)
		g.order(4, 1, "carry", 26, 47, -6), // opens on day 2, closes on day 2
	}
	g.run(72, orders)
	se := g.finish()
	checkSumRule(t, g.r, se)
	if len(se.Dates) != 4 { // start row + 3 day closes; the end is the third close
		t.Fatalf("dates %v", se.Dates)
	}
	// the open profit of order 3 (3) is already valued while it is open
	closeTo(t, "trend", se.Strategies.Series["trend"], []float64{0, 13, 13, 13})
	closeTo(t, "revert", se.Strategies.Series["revert"], []float64{0, 2, 2, 2})
	closeTo(t, "carry", se.Strategies.Series["carry"], []float64{0, 0, -6, -6})
	closeTo(t, "crypto_main", se.Markets.Series["crypto_main"], []float64{0, 13, 7, 7})
	closeTo(t, "cn_stock", se.Markets.Series["cn_stock"], []float64{0, 2, 2, 2})
	closeTo(t, "strategy unattributed", se.Strategies.Unattributed, []float64{0, 0, 0, 0})
	closeTo(t, "market unattributed", se.Markets.Unattributed, []float64{0, 0, 0, 0})
	if se.Initial != 1000 || se.Currency != "USDT" || se.SchemaVersion != 1 {
		t.Fatalf("header %+v", se)
	}
}

// A deposit, interest or any cash that no order carries is not hidden: it is the unattributed series, and the sum
// rule still holds exactly.
func TestStrategyEquityUnattributedHoldsNonOrderCash(t *testing.T) {
	g := newStrategyEquityRig(t)
	g.deposit = 250 // transfer in from the start: equity = 1000 + 250 + order profit
	orders := []*ormo.InOutOrder{g.order(1, 1, "trend", 2, 30, 10), g.order(2, 1, "revert", 3, 50, -4)}
	g.run(72, orders)
	se := g.finish()
	checkSumRule(t, g.r, se)
	closeTo(t, "trend", se.Strategies.Series["trend"], []float64{0, 10, 10, 10})
	closeTo(t, "revert", se.Strategies.Series["revert"], []float64{0, -4, -4, -4})
	closeTo(t, "unattributed", se.Strategies.Unattributed, []float64{0, 250, 250, 250})
	closeTo(t, "unattributed markets", se.Markets.Unattributed, []float64{0, 250, 250, 250})
}

// Fees and funding are inside the order's profit (net), so a strategy is charged for its own fees: a strategy that
// only loses fees shows a negative contribution and the account still reconciles.
func TestStrategyEquityFeesAndFundingStayWithTheOrder(t *testing.T) {
	g := newStrategyEquityRig(t)
	short := g.order(1, 1, "funding", 2, 40, -1.5) // fee 1.0 + funding 0.5 paid, flat price
	short.Short = true
	orders := []*ormo.InOutOrder{short, g.order(2, 1, "plain", 3, 45, 7.25)}
	g.run(72, orders)
	se := g.finish()
	checkSumRule(t, g.r, se)
	closeTo(t, "funding", se.Strategies.Series["funding"], []float64{0, -1.5, -1.5, -1.5})
	closeTo(t, "unattributed", se.Strategies.Unattributed, []float64{0, 0, 0, 0})
}

// The per-bar cost is one due() check; snapshots happen once per day. The last log of a UTC day is the day close
// whatever the step, and the first log of a run is always taken until the step is known.
func TestStrategyEquityDueOncePerDay(t *testing.T) {
	var tr strategyEquityTracker
	start := int64(1700006400000)
	taken := 0
	for h := int64(1); h <= 72; h++ {
		if tr.due(start+h*3600000, start) {
			taken++
		}
	}
	if taken < 3 || taken > 4 { // 3 day closes + the first call (step unknown)
		t.Fatalf("snapshots %d for 72 hourly logs", taken)
	}
	if tr.stepMS != 3600000 {
		t.Fatalf("step %d", tr.stepMS)
	}
	var daily strategyEquityTracker
	for d := int64(1); d <= 5; d++ {
		if !daily.due(start+d*dayMS, start) {
			t.Fatalf("a daily step must snapshot every log (day %d)", d)
		}
	}
}

// A day whose logs were all skipped (a gap in the data) carries the previous snapshot, like dailyEquity carries its
// close; the sum rule keeps holding because unattributed absorbs any difference.
func TestStrategyEquityGapDayCarriesPreviousSnapshot(t *testing.T) {
	g := newStrategyEquityRig(t)
	orders := []*ormo.InOutOrder{g.order(1, 1, "trend", 2, 30, 10)}
	g.run(24, orders)
	// jump 3 days: no logs on days 2 and 3
	g.deps.Clock.SetTimeMS(g.start + 96*3600000)
	g.wallet.Items["USDT"].Available = 1010
	g.r.TimeNum++
	g.r.logState(g.start, g.start+96*3600000, 0)
	g.r.EndMS = g.start + 96*3600000
	se := g.finish()
	checkSumRule(t, g.r, se)
	if len(se.Dates) != 5 {
		t.Fatalf("dates %v", se.Dates)
	}
	closeTo(t, "trend", se.Strategies.Series["trend"], []float64{0, 10, 10, 10, 10})
}

func TestStrategyEquityJSONRoundTrip(t *testing.T) {
	g := newStrategyEquityRig(t)
	g.run(48, []*ormo.InOutOrder{g.order(1, 1, "trend", 2, 30, 10)})
	se := g.finish()
	raw, err := json.Marshal(g.r)
	if err != nil {
		t.Fatal(err)
	}
	var back struct {
		StrategyEquity *metrics.StrategyEquity `json:"strategyEquity"`
	}
	if err := json.Unmarshal(raw, &back); err != nil || back.StrategyEquity == nil {
		t.Fatalf("round trip: %v %v", err, back.StrategyEquity)
	}
	checkSumRule(t, g.r, back.StrategyEquity)
	if len(back.StrategyEquity.Dates) != len(se.Dates) {
		t.Fatal("grid changed in the round trip")
	}
}

// The block is a stable contract (schema_version 1): pin its exact JSON.
func TestStrategyEquityGoldenShape(t *testing.T) {
	g := newStrategyEquityRig(t)
	g.deposit = 5
	g.run(72, []*ormo.InOutOrder{
		g.order(1, 1, "trend", 2, 30, 10), g.order(2, 2, "revert", 5, 60, 4), g.order(3, 1, "carry", 26, 47, -6),
	})
	raw, err := json.MarshalIndent(g.finish(), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	compareGolden(t, "strategy_equity.json", append(raw, '\n'))
}

// Four orders of three strategies in two markets and two currencies overlap across four days and mark to market
// every hour: each day's series carries the open lots' profit of its own strategy and market (marked at the
// instant the account equity is read), so nothing is left unattributed.
func TestStrategyEquityOpenLotsAttributedPerDay(t *testing.T) {
	g := newStrategyEquityRig(t)
	slope := map[int64]struct{ enter, per float64 }{1: {0, 0.1}, 2: {10, 0.2}, 3: {30, -0.05}, 4: {40, 0.1}}
	g.openProfit = func(h int64, od *ormo.InOutOrder) float64 {
		s := slope[od.ID]
		return s.per * (float64(h) - s.enter)
	}
	// A (trend, BTC) h2-h60 shows 0.1*h, final 6; B (revert, CNY) h10-h80 final 14 CNY = 7; C (carry, BTC) h30-h90 final -3;
	// D (trend, CNY) h40- never closes.
	orders := []*ormo.InOutOrder{
		g.order(1, 1, "trend", 2, 60, 6), g.order(2, 2, "revert", 10, 80, 14),
		g.order(3, 1, "carry", 30, 90, -3), g.order(4, 2, "trend", 40, 1000, 0),
	}
	g.run(96, orders)
	se := g.finish()
	checkSumRule(t, g.r, se)
	if len(se.Dates) != 5 {
		t.Fatalf("dates %v", se.Dates)
	}
	// d1 (h24): A 2.4, B 0.2*14=2.8 CNY=1.4. d2 (h48): A 4.8, B 7.6 CNY=3.8, C -0.9, D 0.8 CNY=0.4.
	// d3 (h72): A closed 6, B 12.4 CNY=6.2, C -2.1, D 3.2 CNY=1.6. d4 (h96): A 6, B closed 7, C closed -3, D 5.6 CNY=2.8.
	closeTo(t, "trend", se.Strategies.Series["trend"], []float64{0, 2.4, 5.2, 7.6, 8.8})
	closeTo(t, "revert", se.Strategies.Series["revert"], []float64{0, 1.4, 3.8, 6.2, 7})
	closeTo(t, "carry", se.Strategies.Series["carry"], []float64{0, 0, -0.9, -2.1, -3})
	closeTo(t, "crypto_main", se.Markets.Series["crypto_main"], []float64{0, 2.4, 3.9, 3.9, 3})
	closeTo(t, "cn_stock", se.Markets.Series["cn_stock"], []float64{0, 1.4, 4.2, 7.8, 9.8})
	closeTo(t, "strategy unattributed", se.Strategies.Unattributed, []float64{0, 0, 0, 0, 0})
	closeTo(t, "market unattributed", se.Markets.Unattributed, []float64{0, 0, 0, 0, 0})
}
