package opt

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
)

// goldenResult builds a fully populated BTResult from fixed inputs, so every report writer has deterministic input.
// The group measures use a stub (no market data); the plots, drawdowns and tag curves are fixed by hand.
func goldenResult(t *testing.T) *BTResult {
	t.Helper()
	previous := calcMeasureByOrdersFn
	t.Cleanup(func() { calcMeasureByOrdersFn = previous })
	calcMeasureByOrdersFn = func(orders []*ormo.InOutOrder, _ *ReportDeps) (float64, float64, *errs.Error) {
		return 1.25 + float64(len(orders)), 0.5, nil
	}
	// the display timezone is part of the input: the default is the host timezone, which would shift the date labels
	deps := replayReportDepsForTest(&config.Config{DisplayTimezone: "UTC"})
	const hour = int64(3600_000)
	base := int64(1_700_000_000_000)
	var orders []*ormo.InOutOrder
	specs := []struct {
		sym, tag, exit string
		short          bool
		profit         float64
	}{
		{"BTC/USDT", "ma_up", "tp", false, 12.5}, {"ETH/USDT", "ma_dn", "sl", true, -4.25},
		{"BTC/USDT", "ma_up", "tp", false, 7.75}, {"SOL/USDT", "brk", "timeout", false, -1.5},
		{"ETH/USDT", "ma_dn", "tp", true, 3.125}, {"BTC/USDT", "brk", "sl", false, -6},
		{"SOL/USDT", "ma_up", "tp", true, 9.5}, {"ETH/USDT", "brk", "timeout", false, 0.5},
	}
	for i, s := range specs {
		enter := base + int64(i)*5*hour
		od := &ormo.InOutOrder{
			IOrder: &ormo.IOrder{ID: int64(i + 1), Sid: int64(i%3 + 1), Symbol: s.sym, Timeframe: "1h", Short: s.short, Leverage: 1,
				EnterAt: enter, ExitAt: enter + 3*hour, EnterTag: s.tag, ExitTag: s.exit, Strategy: "demo", Profit: s.profit,
				ProfitRate: s.profit / 100, MaxPftRate: 0.0123, MaxDrawDown: -0.0045},
			Enter: &ormo.ExOrder{Price: 100, Average: 100 + float64(i), Filled: 1, Amount: 1, FeeQuote: 0.1},
			Exit:  &ormo.ExOrder{Price: 101, Average: 101 + float64(i), Filled: 1, Amount: 1, FeeQuote: 0.2},
		}
		orders = append(orders, od)
		deps.Orders.AddHistoricalOrder(od)
	}
	r := NewBTResult()
	r.reportDeps = deps
	r.OutDir = t.TempDir()
	r.CreateMS = 1_700_100_000_000
	r.StartMS, r.EndMS = base, base+60*hour
	r.TotalInvest = 1000
	r.BarNum, r.TimeNum, r.MaxOpenOrders = 480, 60, 3
	r.MaxReal, r.MinReal = 1021.5, 990.25
	r.MaxDrawDownPct, r.MaxDrawDownVal, r.ShowDrawDownPct, r.ShowDrawDownVal = 1.5, 15.5, 1.25, 12.5
	r.MaxFundOccup, r.MaxOccupForPair = 300, 120
	r.TotProfit, r.TotProfitPct, r.TotFee, r.TotCost = 21.125, 2.1125, 2.4, 800
	r.WinRatePct, r.FinBalance, r.SharpeRatio, r.SortinoRatio = 62.5, 1021.125, 1.75, 2.5
	r.TfHits = map[string]int{"1h": 8}
	r.AnnualDays, r.AnnualDaysSource = 365, AnnualSourceCalendar
	r.OrderNum = len(orders)
	ulcer, upi := 1.5, 3.25
	r.UlcerIndex, r.UlcerPerformanceIndex, r.UlcerSource = &ulcer, &upi, "daily_equity"
	r.DailyEquity = [][2]float64{{1.6999776e12, 1000}, {1.7000640e12, 1010.5}}
	r.Plots = &PlotData{
		Labels: []string{"2023-11-14 22:13", "2023-11-15 02:13", "2023-11-15 06:13", "2023-11-15 10:13"},
		OdNum:  []int{0, 1, 2, 1}, JobNum: []int{3, 3, 3, 3},
		Real:      []float64{1000, 1012.5, 1008.25, 1021.125},
		Available: []float64{1000, 990, 985.5, 1021.125},
		Profit:    []float64{0, 12.5, 8.25, 21.125}, UnrealizedPOL: []float64{0, 1.5, -2.25, 0}, WithDraw: []float64{0, 0, 0, 0},
	}
	if err := r.groupByPairs(orders); err != nil {
		t.Fatal(err)
	}
	r.groupByDates(orders)
	r.groupByProfits(orders)
	if err := r.groupByEnters(orders); err != nil {
		t.Fatal(err)
	}
	if err := r.groupByExits(orders); err != nil {
		t.Fatal(err)
	}
	if err := r.groupByDims(orders); err != nil {
		t.Fatal(err)
	}
	r.EntLabels = []string{"d1", "d2", "d3"}
	r.EntDatasets = []*report.ChartDs{{Label: "demo:ma_up", Data: []float64{0, 12.5, 20.25}}, {Label: "demo:brk", Data: []float64{0, -6, -5.5}}}
	r.DrawDowns = []*core.TimeValueRange{{StartMS: base, StopMS: base + 5*hour, StartValue: 1012.5, StopValue: 1008.25, ValueChg: -4.25}}
	return r
}

func compareGolden(t *testing.T, name string, got []byte) {
	t.Helper()
	path := filepath.Join("testdata", "golden", name)
	if os.Getenv("UPDATE_GOLDEN") != "" {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("golden %s: %v (run with UPDATE_GOLDEN=1)", name, err)
	}
	if string(want) != string(got) {
		t.Fatalf("%s differs from golden (run with UPDATE_GOLDEN=1 to inspect)\n--- got ---\n%.2000s", name, got)
	}
}

func TestReportOutputsAreByteStable(t *testing.T) {
	r := goldenResult(t)
	orders := r.historyOrders()
	compareGolden(t, "report.txt", []byte(r.cmdReports(orders)))
	if err := r.dumpBtFiles(false); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"orders.csv", "detail.json", "card.json", "assets.html", "enters.html"} {
		data, err := os.ReadFile(filepath.Join(r.OutDir, name))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		// the output directory is a temp path: it is embedded in detail.json
		compareGolden(t, name, bytes.ReplaceAll(data, []byte(r.OutDir), []byte("<out>")))
	}
}

// The chart pages follow the run's language, and the caller's names for entry tags reach only the legend: the
// embedded dataset labels stay the raw ones other readers parse.
func TestReportChartsAreLocalised(t *testing.T) {
	r := goldenResult(t)
	r.ReportLang = "zh-CN"
	r.TagNames = map[string]string{"ma_up": "均线上穿", "demo:brk": "突破入场"}
	r.DumpCharts()
	for _, name := range []string{"assets", "enters"} {
		data, err := os.ReadFile(filepath.Join(r.OutDir, name+".html"))
		if err != nil {
			t.Fatal(err)
		}
		compareGolden(t, name+"_zh.html", data)
	}
	names := tagLabelNames([]*report.ChartDs{{Label: "a:b:ma_up"}, {Label: "demo:other"}}, r.TagNames)
	if len(names) != 1 || names["a:b:ma_up"] != "a:b:均线上穿" {
		t.Fatalf("names %v", names)
	}
}
