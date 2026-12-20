package research

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
)

const (
	day     = int64(24 * 3600 * 1000)
	layerT0 = int64(1_700_000_000_000)
)

func num(v float64) fcore.Numeric { return fcore.Numeric{Value: v, Validity: fcore.Valid} }

func layerNear(t *testing.T, name string, got float64, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-9 {
		t.Fatalf("%s = %.12f, want %.12f", name, got, want)
	}
}

func nearPtr(t *testing.T, name string, got *float64, want float64) {
	t.Helper()
	if got == nil {
		t.Fatalf("%s = nil, want %v", name, want)
	}
	layerNear(t, name, *got, want)
}

// layerSpec: label "L" begins at the decision and lasts horizon.
func layerSpec(decision, horizon int64, quantiles int, cost float64) EvaluationSpec {
	return EvaluationSpec{Quantiles: quantiles, CostRate: cost, Layers: nil,
		layerSpans: map[string]layerSpan{"L": {Decision: decision, Begin: decision, End: decision + horizon, Horizon: horizon}}}
}

// step runs one decision: sids ascending in factor order with their label returns.
func step(book *LayerBook, decision, horizon int64, quantiles int, cost float64, sids []int32, rets map[int32]float64) *LayerSection {
	spec := layerSpec(decision, horizon, quantiles, cost)
	spec.Layers = book
	ordered := make([]pair, len(sids))
	for i, s := range sids {
		ordered[i] = pair{sid: s, x: float64(i)}
	}
	returns := map[int32]fcore.Numeric{}
	for s, r := range rets {
		returns[s] = num(r)
	}
	return book.section("f", "L", ordered, returns, spec)
}

func reportOf(decision int64, sec *LayerSection) Report {
	return Report{DecisionTime: decision, Columns: map[string]ColumnMetrics{"f": {Labels: map[string]LabelMetrics{"L": {Layers: sec}}}}}
}

// Three rebalances, 2 quantiles, cost rate .01, horizon 20 days = decision spacing.
// R1 sids 1,2 | 3,4; r = .1,-.1 | .2,0. q1: gross 0, dw 1 (first buy), turnover .5, cost .01; drift v=(.55,.45)/1 -> (.55,.45).
//
//	q2: gross .1, dw 1; v=(.6,.5)/1.1 -> (6/11,5/11).
//
// R2 same members; r = .2,-.2 | .1,.1. q1: dw |.5-.55|+|.5-.45| = .1, turnover .05, cost .001, gross 0; v=(.6,.4).
//
//	q2: dw 1/22+1/22 = 1/11, turnover 1/22, cost .01/11, gross .1; v=(.55,.55)/1.1 -> (.5,.5).
//
// R3 members q1={1,3}, q2={2,4}; r1=.1 r3=.3 r2=-.2 r4=.2. q1: gross .2, dw .1+.5+.4 = 1; q2: gross 0, dw 0+.5+.5 = 1.
func TestLayeredThreeRebalances(t *testing.T) {
	book := NewLayerBook()
	h := 20 * day
	s1 := step(book, layerT0, h, 2, .01, []int32{1, 2, 3, 4}, map[int32]float64{1: .1, 2: -.1, 3: .2, 4: 0})
	s2 := step(book, layerT0+h, h, 2, .01, []int32{1, 2, 3, 4}, map[int32]float64{1: .2, 2: -.2, 3: .1, 4: .1})
	s3 := step(book, layerT0+2*h, h, 2, .01, []int32{1, 3, 2, 4}, map[int32]float64{1: .1, 3: .3, 2: -.2, 4: .2})
	want := [][]LayerQuantile{
		{{2, 0, 0, .5, .01}, {2, 0, .1, .5, .01}},
		{{2, 0, 0, .05, .001}, {2, 0, .1, 1. / 22, .01 / 11}},
		{{2, 0, .2, .5, .01}, {2, 0, 0, .5, .01}},
	}
	for i, sec := range []*LayerSection{s1, s2, s3} {
		if sec == nil {
			t.Fatalf("rebalance %d is nil", i+1)
		}
		for q := 0; q < 2; q++ {
			g, w := sec.Quantiles[q], want[i][q]
			if g.Members != w.Members || g.Missing != w.Missing {
				t.Fatalf("rebalance %d q%d counts %+v", i+1, q+1, g)
			}
			layerNear(t, "gross", g.Gross, w.Gross)
			layerNear(t, "turnover", g.OneWayTurnover, w.OneWayTurnover)
			layerNear(t, "cost", g.Cost, w.Cost)
		}
	}
	if s1.BeginAt != layerT0 || s1.EndAt != layerT0+h {
		t.Fatalf("period %d-%d", s1.BeginAt, s1.EndAt)
	}

	reports := []Report{reportOf(layerT0+2*h, s3), reportOf(layerT0, s1), reportOf(layerT0+h, s2)} // unordered on purpose
	lb := buildLayers(reports, "f", "L")
	if lb == nil || lb.Periods != 3 || lb.Quantiles != 2 || len(lb.Layers) != 3 {
		t.Fatalf("backtest %+v", lb)
	}
	if lb.DecisionTimes[0] != layerT0 || lb.EndTimes[2] != layerT0+3*h {
		t.Fatalf("axis %v %v", lb.DecisionTimes, lb.EndTimes)
	}
	// q1 net returns -.01, -.001, .19: net nav .99, .98901, 1.1769219; gross nav 1, 1, 1.2
	q1 := lb.Layers[0]
	if q1.Layer != "q1" {
		t.Fatal(q1.Layer)
	}
	for i, w := range []float64{.99, .98901, 1.1769219} {
		layerNear(t, "q1 net nav", q1.NetNav[i], w)
	}
	for i, w := range []float64{1, 1, 1.2} {
		layerNear(t, "q1 gross nav", q1.GrossNav[i], w)
	}
	nearPtr(t, "total", q1.TotalReturn, .1769219)
	nearPtr(t, "mean turnover", q1.MeanTurnover, (.5+.05+.5)/3)
	layerNear(t, "cost", q1.TotalCost, .021)
	nearPtr(t, "win", q1.WinRate, 1./3)
	nearPtr(t, "pl", q1.ProfitLossRatio, .19/.0055)
	nearPtr(t, "mdd", q1.MaxDrawdown, 1-.98901/1) // peak stays 1 (nav 1 start), trough .98901 -> .01099
	// 60 days elapsed: years 60/365; std(ddof1) of the returns .1129616, mean .0596667, 3 periods
	nearPtr(t, "annual", q1.AnnualReturn, 1.6939001986889397) // 1.1769219^(365/60)-1
	nearPtr(t, "vol", q1.AnnualVolatility, 0.48257236072254833)
	nearPtr(t, "sharpe", q1.Sharpe, 2.2564837012966263)
	nearPtr(t, "sortino", q1.Sortino, 43.93019703143979) // dd = sqrt((.01^2+.001^2)/3)
	nearPtr(t, "calmar", q1.Calmar, 154.13104628652695)
	// q2 net returns .09, .1-.01/11, -.01
	q2 := lb.Layers[1]
	layerNear(t, "q2 nav1", q2.NetNav[0], 1.09)
	layerNear(t, "q2 nav3", q2.NetNav[2], 1.186029)
	// long-short: gross .5*(hi-lo) = .05,.05,-.1; cost .5*(c1+c2) = .01, .5*(.001+.01/11), .01
	ls := lb.Layers[2]
	if ls.Layer != "long_short" {
		t.Fatal(ls.Layer)
	}
	layerNear(t, "ls gross nav", ls.GrossNav[2], 1.05*1.05*.9)
	layerNear(t, "ls net nav", ls.NetNav[2], 0.9709964727272729)
	nearPtr(t, "ls total", ls.TotalReturn, -0.029003527272727148)
	nearPtr(t, "ls annual", ls.AnnualReturn, -0.16393370057206447)
	nearPtr(t, "ls sharpe", ls.Sharpe, -0.3340406568595865)
	nearPtr(t, "ls turnover", ls.MeanTurnover, ((.5+.5)/2+(.05+1./22)/2+(.5+.5)/2)/3)
}

func TestLayeredOverlappingLabelsRebalanceOnlyAfterHorizon(t *testing.T) {
	book := NewLayerBook()
	sids := []int32{1, 2}
	rets := map[int32]float64{1: .1, 2: .2}
	h := 20 * day
	var got []bool
	// decisions every 10 days with a 20 day horizon: rebalance at 0, 20, 40; skipped at 10, 30
	for i := int64(0); i < 5; i++ {
		got = append(got, step(book, layerT0+i*10*day, h, 2, .01, sids, rets) != nil)
	}
	if want := []bool{true, false, true, false, true}; !equalBools(got, want) {
		t.Fatalf("rebalances %v, want %v", got, want)
	}
	// the skipped decision did not touch the holdings: the third rebalance has the same members and the drifted
	// weights (1 name per quantile): no turnover
	s := step(NewLayerBook(), layerT0, h, 2, .01, sids, rets)
	layerNear(t, "first turnover", s.Quantiles[0].OneWayTurnover, .5)
	book2 := NewLayerBook()
	step(book2, layerT0, h, 2, .01, sids, rets)
	if step(book2, layerT0+h-1, h, 2, .01, sids, rets) != nil {
		t.Fatal("rebalanced before the horizon elapsed")
	}
	s = step(book2, layerT0+h, h, 2, .01, sids, rets)
	if s == nil || s.Quantiles[0].OneWayTurnover != 0 || s.Quantiles[0].Cost != 0 {
		t.Fatalf("%+v", s)
	}
	// horizon == spacing rebalances at every decision
	book3 := NewLayerBook()
	for i := int64(0); i < 4; i++ {
		if step(book3, layerT0+i*h, h, 2, 0, sids, rets) == nil {
			t.Fatalf("decision %d skipped", i)
		}
	}
}

func equalBools(a, b []bool) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestLayeredWipedOutLayer(t *testing.T) {
	book := NewLayerBook()
	h := 20 * day
	// the first quantile loses everything in period 1, so period 2 is a full buy again (dw 1, not a drift of 0)
	s1 := step(book, layerT0, h, 2, .01, []int32{1, 2, 3, 4}, map[int32]float64{1: -1, 2: -1, 3: .1, 4: .1})
	s2 := step(book, layerT0+h, h, 2, .01, []int32{1, 2, 3, 4}, map[int32]float64{1: .5, 2: .5, 3: .1, 4: .1})
	layerNear(t, "gross1", s1.Quantiles[0].Gross, -1)
	layerNear(t, "dw2", s2.Quantiles[0].Cost, .01)
	layerNear(t, "turnover2", s2.Quantiles[0].OneWayTurnover, .5)
	s3 := step(book, layerT0+2*h, h, 2, .01, []int32{1, 2, 3, 4}, map[int32]float64{1: .5, 2: .5, 3: .1, 4: .1})
	lb := buildLayers([]Report{reportOf(layerT0, s1), reportOf(layerT0+h, s2), reportOf(layerT0+2*h, s3)}, "f", "L")
	q1 := lb.Layers[0]
	// period 1 net -1.01 clamps to -1: the nav is 0 and stays 0
	for i, v := range q1.NetNav {
		if v != 0 {
			t.Fatalf("nav[%d] = %v", i, v)
		}
	}
	nearPtr(t, "total", q1.TotalReturn, -1)
	nearPtr(t, "mdd", q1.MaxDrawdown, 1)
	if q1.AnnualReturn != nil || q1.Calmar != nil {
		t.Fatalf("annual %v calmar %v, want null", q1.AnnualReturn, q1.Calmar)
	}
	for _, l := range lb.Layers {
		for _, v := range append(append([]float64{}, l.NetNav...), l.GrossNav...) {
			if math.IsNaN(v) || math.IsInf(v, 0) {
				t.Fatal("non finite nav")
			}
		}
	}
}

func TestLayeredNegatingTheFactorSwapsLayers(t *testing.T) {
	h := 20 * day
	rets := []map[int32]float64{{1: .1, 2: -.05, 3: .2, 4: .0, 5: .3, 6: -.1}, {1: -.1, 2: .05, 3: .1, 4: .2, 5: -.3, 6: .1}, {1: .0, 2: .1, 3: -.2, 4: .1, 5: .1, 6: .2}}
	orders := [][]int32{{1, 2, 3, 4, 5, 6}, {2, 1, 3, 5, 4, 6}, {6, 5, 4, 3, 2, 1}}
	run := func(neg bool) *LayeredBacktest {
		book := NewLayerBook()
		var reports []Report
		for i := range rets {
			sids := append([]int32{}, orders[i]...)
			if neg {
				for a, b := 0, len(sids)-1; a < b; a, b = a+1, b-1 {
					sids[a], sids[b] = sids[b], sids[a]
				}
			}
			d := layerT0 + int64(i)*h
			reports = append(reports, reportOf(d, step(book, d, h, 3, 0, sids, rets[i])))
		}
		return buildLayers(reports, "f", "L")
	}
	a, b := run(false), run(true)
	for i, v := range a.Layers[0].NetNav {
		layerNear(t, "q1 vs negated q3", v, b.Layers[2].NetNav[i])
		layerNear(t, "q3 vs negated q1", a.Layers[2].NetNav[i], b.Layers[0].NetNav[i])
		layerNear(t, "q2", a.Layers[1].NetNav[i], b.Layers[1].NetNav[i])
	}
	// long-short returns negate (no costs): compare through the compounding of 1/(1+r)
	la, lb := a.Layers[3], b.Layers[3]
	prevA, prevB := 1.0, 1.0
	for i := range la.NetNav {
		ra, rb := la.NetNav[i]/prevA-1, lb.NetNav[i]/prevB-1
		layerNear(t, "ls return", ra, -rb)
		prevA, prevB = la.NetNav[i], lb.NetNav[i]
	}
}

func TestLayeredEmptyQuantileAndMissingLabels(t *testing.T) {
	book := NewLayerBook()
	h := 20 * day
	// 2 names, 4 quantiles: buckets 0*4/2=0, 1*4/2=2; quantiles 2 and 4 are cash
	s1 := step(book, layerT0, h, 4, .01, []int32{1, 2}, map[int32]float64{1: .1, 2: .2})
	for q, want := range []int{1, 0, 1, 0} {
		if s1.Quantiles[q].Members != want {
			t.Fatalf("members %v", s1.Quantiles)
		}
	}
	if c := s1.Quantiles[1]; c.Gross != 0 || c.Cost != 0 || c.OneWayTurnover != 0 {
		t.Fatalf("cash quantile %+v", c)
	}
	// the names now fall into quantiles 1 and 4: quantile 3 sells its holding (dw 1), quantile 4 buys (dw 1);
	// name 2 has no label return: held flat and counted
	s2 := step(book, layerT0+h, h, 4, .01, []int32{2, 1, 3}, map[int32]float64{1: .1})
	// n=3, 4 buckets: i*4/3 = 0,1,2 -> quantiles 1,2,3
	if s2.Quantiles[0].Members != 1 || s2.Quantiles[0].Missing != 1 || s2.Quantiles[0].Gross != 0 {
		t.Fatalf("%+v", s2.Quantiles[0])
	}
	if s2.Quantiles[3].Members != 0 {
		t.Fatalf("%+v", s2.Quantiles[3])
	}
	// quantile 3 held name 2 (drifted weight 1) and now holds name 3: dw = 1 + 1
	layerNear(t, "swap cost", s2.Quantiles[2].Cost, .02)
	lb := buildLayers([]Report{reportOf(layerT0, s1), reportOf(layerT0+h, s2)}, "f", "L")
	if lb.Layers[1].EmptyPeriods != 1 || lb.Layers[3].EmptyPeriods != 2 || lb.Layers[0].MissingReturns != 1 || lb.Layers[0].EmptyPeriods != 0 {
		t.Fatalf("%+v", lb.Layers)
	}
	// a decision without valid factor values does not rebalance
	if step(book, layerT0+2*h, h, 4, .01, nil, nil) != nil {
		t.Fatal("empty decision rebalanced")
	}
}

func TestLayeredNilBookAndOldEvents(t *testing.T) {
	var book *LayerBook
	spec := layerSpec(layerT0, day, 2, 0)
	if book.section("f", "L", []pair{{sid: 1}}, map[int32]fcore.Numeric{1: num(.1)}, spec) != nil {
		t.Fatal("nil book returned a section")
	}
	if buildLayers([]Report{reportOf(layerT0, nil)}, "f", "L") != nil || buildLayers(nil, "f", "L") != nil {
		t.Fatal("old events produced a backtest")
	}
	// a book without label time data (spec not filled by Evaluate) does nothing
	if NewLayerBook().section("f", "L", []pair{{sid: 1}}, nil, EvaluationSpec{Quantiles: 2}) != nil {
		t.Fatal("section without spans")
	}
}

func TestLayeredShortSpanHasNoAnnualFigures(t *testing.T) {
	book := NewLayerBook()
	h := day
	var reports []Report
	for i := int64(0); i < 3; i++ {
		reports = append(reports, reportOf(layerT0+i*h, step(book, layerT0+i*h, h, 2, 0, []int32{1, 2}, map[int32]float64{1: -.01, 2: .02})))
	}
	q2 := buildLayers(reports, "f", "L").Layers[1]
	if q2.AnnualReturn != nil || q2.AnnualVolatility != nil || q2.Sharpe != nil || q2.Sortino != nil || q2.Calmar != nil {
		t.Fatalf("%+v", q2)
	}
	nearPtr(t, "total", q2.TotalReturn, 1.02*1.02*1.02-1)
	if q2.Sortino != nil || q2.ProfitLossRatio != nil {
		t.Fatal("no losses: ratios are null")
	}
}

// Evaluate fills the label time data from the visible labels only when layers are enabled.
func TestEvaluateFillsLayerSpans(t *testing.T) {
	labels := []Label{
		{Name: "L", SID: 1, Kind: ExecutableReturn, DecisionTime: 100, BeginAt: 101, EndAt: 111, MatureAt: 111, AvailableAt: 111, Value: num(.1), Resolved: true},
		{Name: "L", SID: 2, Kind: ExecutableReturn, DecisionTime: 100, BeginAt: 102, EndAt: 113, MatureAt: 113, AvailableAt: 113, Value: num(.1), Resolved: true},
		{Name: "L", SID: 3, Kind: ExecutableReturn, DecisionTime: 100, BeginAt: 101, EndAt: 150, MatureAt: 150, AvailableAt: 150, Value: num(.1), Resolved: true}, // not yet visible
		{Name: "L", SID: 1, Kind: ExecutableReturn, DecisionTime: 90, BeginAt: 91, EndAt: 99, MatureAt: 99, AvailableAt: 99, Value: num(.1), Resolved: true},      // another decision
	}
	got := layerSpans(100, labels, EvaluationSpec{AsOf: 120})["L"]
	if got != (layerSpan{Decision: 100, Begin: 101, End: 113, Horizon: 11}) {
		t.Fatalf("%+v", got)
	}
}

func TestLayerNavStaysFinite(t *testing.T) {
	s := newLayerSeries(400)
	for range 400 {
		s.add(50, 0, 0, 0, false)
	}
	if _, err := json.Marshal(s.stats("q1", 1)); err != nil {
		t.Fatal(err)
	}
}

// The event form must give back exactly what Evaluate produced, costs included, and repeat nothing per quantile.
func TestLayerSectionJSONRoundTrip(t *testing.T) {
	book := NewLayerBook()
	h := 20 * day
	step(book, layerT0, h, 2, .0013, []int32{1, 2, 3, 4}, map[int32]float64{1: .1, 2: -.1, 3: .2, 4: 0})
	full := step(book, layerT0+h, h, 2, .0013, []int32{3, 1, 4, 2}, map[int32]float64{1: .2, 2: -.2, 3: .1, 4: .1})
	missing := step(book, layerT0+2*h, h, 2, .0013, []int32{1, 3, 2, 4}, map[int32]float64{1: .1, 3: .3, 2: -.2})
	for i, sec := range []*LayerSection{full, missing} {
		raw, err := json.Marshal(sec)
		if err != nil {
			t.Fatal(err)
		}
		var back LayerSection
		if err := json.Unmarshal(raw, &back); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(*sec, back) {
			t.Fatalf("%+v became %+v", *sec, back)
		}
		if has := strings.Contains(string(raw), "Missing"); has != (i == 1) {
			t.Fatalf("missing counts in %s", raw)
		}
	}
	if err := json.Unmarshal([]byte(`{"Members":[1,2],"Gross":[0],"OneWayTurnover":[0,0]}`), new(LayerSection)); err == nil {
		t.Fatal("ragged arrays accepted")
	}
}

// A constant series has a standard deviation of rounding size: its ratio is undefined, not a huge number.
func TestRunningRatioOfConstantSeries(t *testing.T) {
	var s running
	for _, v := range []float64{.1 + .2, .3, .1 + .2, .3} {
		s.add(v)
	}
	if r := s.ir(); valid(r) {
		t.Fatalf("ir = %v", r.Value)
	}
	s.add(.4)
	if !valid(s.ir()) {
		t.Fatal("a varying series has a ratio")
	}
}

// A section with one value for every instrument has no order: bucketing it would backtest the instrument ids.
func TestLayeredSkipsConstantSection(t *testing.T) {
	ordered := []pair{{sid: 1, x: 2}, {sid: 2, x: 2}, {sid: 3, x: 2}}
	returns := map[int32]fcore.Numeric{1: num(.1), 2: num(.2), 3: num(.3)}
	spec := EvaluationSpec{Quantiles: 2, layerSpans: map[string]layerSpan{"l": {Decision: 1, Begin: 2, End: 3, Horizon: 1}}}
	if sec := NewLayerBook().section("f", "l", ordered, returns, spec); sec != nil {
		t.Fatalf("%+v", sec)
	}
	ordered[2].x = 3
	if NewLayerBook().section("f", "l", ordered, returns, spec) == nil {
		t.Fatal("two distinct values are enough")
	}
}
