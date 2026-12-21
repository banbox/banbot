package opt

import (
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz/account"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/pkg/stats"
)

func TestReportUlcerDoesNotDoubleCountWithdrawals(t *testing.T) {
	deps := replayReportDepsForTest(nil)
	start := int64(1700006400000)
	deps.Clock.SetTimeMS(start)
	deps.Market.Prices.SetCcyPricesAt(start, map[string]float64{"USDT": 1}, "")
	wallet := biz.InitFakeWallets(deps.bizRuntimeDeps())
	wallet.Items = map[string]*account.ItemWallet{"USDT": {Coin: "USDT", Available: 100}}
	r := NewBTResult()
	r.reportDeps = deps
	r.TotalInvest = 100
	r.StartMS = start
	r.EndMS = start + 86400000
	r.logPlot(wallet, start, 0, -1)
	wallet.Items["USDT"].Available = 60
	wallet.Items["USDT"].Withdraw = 40
	r.logPlot(wallet, start+86400000, 0, -1)
	r.collectUlcer()
	if r.UlcerIndex == nil || *r.UlcerIndex != 0 || r.UlcerPerformanceIndex != nil || r.Pending() != 100 {
		t.Fatalf("withdrawal changed metrics %+v", r)
	}
}

func TestReportUlcerDailySamplingAndBaseline(t *testing.T) {
	const day = int64(86400000)
	start := int64(1700006400000)
	r := NewBTResult()
	r.TotalInvest = 100
	r.StartMS = start
	r.EndMS = start + 3*day
	r.recordUlcer(start+1, 105)
	r.recordUlcer(start+2, 90)
	r.recordUlcer(start+day+1, 95)
	r.recordUlcer(start+2*day+1, 105)
	r.recordUlcer(start+3*day, 105)
	r.Plots.Real = []float64{100, 105} // chart decimation hides both drawdowns
	r.collectUlcer()
	wantUI, wantUPI, _ := stats.CalcUlcerPerformance([]float64{100, 90, 95, 105}, 3.0/stats.UlcerYearDays, 0)
	if r.UlcerIndex == nil || r.UlcerPerformanceIndex == nil || math.Abs(*r.UlcerIndex-*wantUI) > 1e-10 || math.Abs(*r.UlcerPerformanceIndex-*wantUPI) > 1e-8 || r.UlcerSource != "daily_equity" {
		t.Fatalf("metrics %+v", r)
	}
	// 052: the full daily series (baseline + one close per day) is kept, never decimated
	wantEq := []float64{100, 90, 95, 105}
	if len(r.DailyEquity) != len(wantEq) {
		t.Fatalf("daily equity %v", r.DailyEquity)
	}
	for i, v := range wantEq {
		if r.DailyEquity[i][1] != v {
			t.Fatalf("daily equity[%d]=%v want %v", i, r.DailyEquity[i], v)
		}
	}
}

func TestReportUlcerCarriesMissingDays(t *testing.T) {
	const day = int64(86400000)
	start := int64(1700006400000)
	r := NewBTResult()
	r.TotalInvest = 100
	r.StartMS = start
	r.EndMS = start + 3*day
	r.recordUlcer(start+1, 90)
	r.recordUlcer(start+3*day, 100)
	r.collectUlcer()
	want, _, _ := stats.CalcUlcerPerformance([]float64{100, 90, 90, 100}, 3.0/stats.UlcerYearDays, 0)
	if r.UlcerIndex == nil || math.Abs(*r.UlcerIndex-*want) > 1e-10 {
		t.Fatalf("missing day UI=%v", r.UlcerIndex)
	}
}

func TestReportUlcerDoesNotEstimateHistoricalCharts(t *testing.T) {
	r := NewBTResult()
	r.TotalInvest = 100
	r.StartMS = 1700006400000
	r.EndMS = r.StartMS + 86400000
	r.Plots.Real = []float64{100, 90, 105}
	r.collectUlcer()
	if r.UlcerIndex != nil || r.UlcerPerformanceIndex != nil {
		t.Fatal("historical charts should not invent full-resolution metrics")
	}
}

func TestReportUlcerJSONAndOptimizationRoundTrip(t *testing.T) {
	ui, upi, _ := stats.CalcUlcerPerformance([]float64{100, 90, 95, 105}, 1, 0)
	r := &BTResult{UlcerIndex: ui, UlcerPerformanceIndex: upi}
	data, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"ulcerIndex":`) {
		t.Fatal(string(data))
	}
	var parsed BTResult
	if err = json.Unmarshal(data, &parsed); err != nil {
		t.Fatal(err)
	}
	// the structured trial row keeps the ulcer metrics of an evaluation
	metrics := trialMetrics(&parsed)
	opt := trialToOptInfo(&WorkbenchTrial{Metrics: metrics})
	if opt.UlcerIndex == nil || opt.UlcerPerformanceIndex == nil || math.Abs(*opt.UlcerIndex-*ui) > .001 || math.Abs(*opt.UlcerPerformanceIndex-*upi) > .001 {
		t.Fatalf("roundtrip %+v", opt)
	}
	old := trialToOptInfo(&WorkbenchTrial{Metrics: &TrialMetrics{Sharpe: new(float64), Orders: 12}})
	if old.UlcerIndex != nil || old.UlcerPerformanceIndex != nil {
		t.Fatal("old metrics must remain missing")
	}
	undefined := trialToOptInfo(&WorkbenchTrial{Metrics: trialMetrics(&BTResult{UlcerIndex: new(float64)})})
	if undefined.UlcerIndex == nil || undefined.UlcerPerformanceIndex != nil {
		t.Fatal("zero UI is defined, UPI is not")
	}
}

// An interim Collect (the 5-minute status dump in cronDumpBtStatus runs it while the backtest is still feeding bars)
// used to append the open day's tail row to DailyEquity; the next day close then appended the same day key again.
func TestInterimCollectUlcerKeepsDailyEquityKeysUnique(t *testing.T) {
	const day = int64(86400000)
	start := int64(1700006400000)
	build := func(interim bool) *BTResult {
		r := NewBTResult()
		r.TotalInvest = 100
		r.StartMS = start
		r.recordUlcer(start+1, 105)
		r.recordUlcer(start+day+1, 95)
		if interim {
			r.EndMS = start + day + 1
			r.collectUlcer()
		}
		r.recordUlcer(start+2*day+1, 105)
		r.recordUlcer(start+3*day, 110)
		r.EndMS = start + 3*day
		r.collectUlcer()
		return r
	}
	ref, got := build(false), build(true)
	for i := 1; i < len(got.DailyEquity); i++ {
		if got.DailyEquity[i][0] <= got.DailyEquity[i-1][0] {
			t.Fatalf("non-increasing day key: %v", got.DailyEquity)
		}
	}
	if len(ref.DailyEquity) != len(got.DailyEquity) {
		t.Fatalf("interim collect changed rows: %v vs %v", ref.DailyEquity, got.DailyEquity)
	}
	for i := range ref.DailyEquity {
		if ref.DailyEquity[i] != got.DailyEquity[i] {
			t.Fatalf("row %d: %v vs %v", i, ref.DailyEquity[i], got.DailyEquity[i])
		}
	}
	if *ref.UlcerIndex != *got.UlcerIndex {
		t.Fatalf("ulcer changed %v vs %v", *ref.UlcerIndex, *got.UlcerIndex)
	}
}

// The status-dump timer goroutine calls Collect while the feed goroutine calls logState: both must be serialised on
// the result (run with -race).
func TestCollectRacesWithLogState(t *testing.T) {
	const day = int64(86400000)
	start := int64(1700006400000)
	deps := replayReportDepsForTest(nil)
	deps.Clock.SetTimeMS(start)
	deps.Market.Prices.SetCcyPricesAt(start, map[string]float64{"USDT": 1}, "")
	wallet := biz.InitFakeWallets(deps.bizRuntimeDeps())
	wallet.Items = map[string]*account.ItemWallet{"USDT": {Coin: "USDT", Available: 100}}
	r := NewBTResult()
	r.reportDeps = deps
	r.TotalInvest = 100
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := int64(0); i < 300; i++ {
			r.logState(start, start+i*day/3, 0)
		}
	}()
	for i := 0; i < 300; i++ {
		_ = r.Collect()
	}
	<-done
	for i := 1; i < len(r.DailyEquity); i++ {
		if r.DailyEquity[i][0] <= r.DailyEquity[i-1][0] {
			t.Fatalf("non-increasing day key at %d: %v", i, r.DailyEquity[i-1:i+1])
		}
	}
}

// Collect reports the Steady score of the bar-level equity: a wallet that grows every bar scores close to the top
// of the scale, the same growth with one bar 40% under water keeps (1-0.4)^2 of it, and the key is in detail.json.
func TestCollectReportsSteadyScore(t *testing.T) {
	const hour = int64(3600000)
	start := int64(1700006400000)
	run := func(dipAt int) *BTResult {
		deps := replayReportDepsForTest(nil)
		deps.Clock.SetTimeMS(start)
		deps.Market.Prices.SetCcyPricesAt(start, map[string]float64{"USDT": 1}, "")
		wallet := biz.InitFakeWallets(deps.bizRuntimeDeps())
		item := &account.ItemWallet{Coin: "USDT", Available: 1000}
		wallet.Items = map[string]*account.ItemWallet{"USDT": item}
		r := NewBTResult()
		r.reportDeps = deps
		r.TotalInvest = 1000
		r.StartMS, r.EndMS = start, start+600*hour
		for i := 1; i <= 600; i++ {
			item.Available = 1000 * (1 + 0.001*float64(i))
			if i == dipAt {
				item.Available *= 0.6
			}
			ts := start + int64(i)*hour
			deps.Clock.SetTimeMS(ts)
			r.observeIntrabar(&orm.DataSeries{TimeFrame: "1h"}, ts+hour)
			r.logState(start, ts, 0)
		}
		item.Available = 1000 * 1.6
		if err := r.Collect(); err != nil {
			t.Fatal(err)
		}
		return r
	}
	steady, dipped := run(-1), run(300)
	if steady.SteadyScore == nil || *steady.SteadyScore < 0.85 || *steady.SteadyScore >= 1 {
		t.Fatalf("steady growth scores %v", steady.SteadyScore)
	}
	if dipped.SteadyScore == nil || dipped.MaxDrawDownIntrabarPct < 39 {
		t.Fatalf("dip: score %v, bar-level drawdown %v", dipped.SteadyScore, dipped.MaxDrawDownIntrabarPct)
	}
	if ratio := *dipped.SteadyScore / *steady.SteadyScore; ratio < 0.3 || ratio > 0.4 {
		t.Fatalf("a 40%% dip keeps %v of the score, want about 0.36", ratio)
	}
	raw, err := json.Marshal(steady)
	if err != nil || !strings.Contains(string(raw), `"steadyScore":0.`) {
		t.Fatalf("detail has no steadyScore: %v", err)
	}
	if line := steady.BriefLine(); !strings.Contains(line, "steady: 0.") {
		t.Fatalf("brief line: %s", line)
	}
}
