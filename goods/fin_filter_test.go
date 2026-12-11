package goods

import (
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
)

// valuationRows are daily valuation snapshots of one instrument: published at pub, describing the day before.
func valuationRow(sid int32, pubMS int64, items map[string]float64) *orm.FinRow {
	return &orm.FinRow{Sid: sid, PubMS: pubMS, PeriodEnd: pubMS - refDay, Period: orm.FinPeriodDaily, Currency: "CNY", Items: items}
}

func pinFin(t *testing.T, refs *RefData, statement, period string, fields []string, rows ...*orm.FinRow) {
	t.Helper()
	bySid := make(map[int32][]*orm.FinRow)
	for _, row := range rows {
		bySid[row.Sid] = append(bySid[row.Sid], row)
	}
	lines := make(map[int32]*orm.FinTimeline, len(bySid))
	for sid, list := range bySid {
		line, err := orm.BuildFinTimeline(sid, statement, period, fields, list)
		if err != nil {
			t.Fatal(err)
		}
		lines[sid] = line
	}
	refs.SetFinTimelines(statement, period, lines)
}

func capRefs(t *testing.T) *RefData {
	refs := NewRefData()
	pinFin(t, refs, orm.FinValuation, "", []string{"market_cap", "pe_ttm"},
		valuationRow(101, 90*refDay, map[string]float64{"market_cap": 1e9, "pe_ttm": 12}),
		valuationRow(101, 100*refDay, map[string]float64{"market_cap": 10e9, "pe_ttm": 15}), // crosses 5e9 at day 100
		valuationRow(102, 90*refDay, map[string]float64{"market_cap": 8e9, "pe_ttm": -3}),
		valuationRow(102, 100*refDay, map[string]float64{"market_cap": 8e9, "pe_ttm": 55}),
		valuationRow(103, 90*refDay, map[string]float64{"market_cap": 6e9, "pe_ttm": 0}),
		valuationRow(104, 95*refDay, map[string]float64{"pe_ttm": 20}), // market cap not stated
	)
	return refs
}

var capSids = map[string]int32{"A.SH": 101, "B.SH": 102, "C.SH": 103, "D.SH": 104, "E.SH": 105}

// A report published after the evaluation time does not exist yet for it.
func TestFundamentalFilterRangeHasNoLookAhead(t *testing.T) {
	deps := refDeps(refCatalog(t, capSids), capRefs(t))
	all := []string{"E.SH", "D.SH", "C.SH", "B.SH", "A.SH"}
	big := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, map[string]interface{}{
		"statement": "valuation", "field": "market_cap", "min": 5e9})

	got, err := big.FilterWithRuntimeDeps(deps, all, 89*refDay)
	wantPairs(t, "before any snapshot", got, err)
	// one millisecond before A's 10e9 snapshot is published, A still has the 1e9 one
	got, err = big.FilterWithRuntimeDeps(deps, all, 100*refDay-1)
	wantPairs(t, "before the publication", got, err, "C.SH", "B.SH")
	got, err = big.FilterWithRuntimeDeps(deps, all, 100*refDay)
	wantPairs(t, "at the publication", got, err, "C.SH", "B.SH", "A.SH")

	capped := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, map[string]interface{}{
		"statement": "valuation", "period": "daily", "field": "market_cap", "min": 5e9, "max": 9e9})
	got, err = capped.FilterWithRuntimeDeps(deps, all, 100*refDay)
	wantPairs(t, "range with both bounds", got, err, "C.SH", "B.SH")

	// a written bound of zero is a bound: losses (negative P/E) are out, zero is in
	pe := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, map[string]interface{}{
		"statement": "valuation", "field": "pe_ttm", "min": 0, "max": 40})
	got, err = pe.FilterWithRuntimeDeps(deps, all, 99*refDay)
	wantPairs(t, "P/E range before day 100", got, err, "D.SH", "C.SH", "A.SH")
	got, err = pe.FilterWithRuntimeDeps(deps, all, 100*refDay)
	wantPairs(t, "P/E range at day 100", got, err, "D.SH", "C.SH", "A.SH")
	negative := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, map[string]interface{}{
		"statement": "valuation", "field": "pe_ttm", "max": 0})
	got, err = negative.FilterWithRuntimeDeps(deps, all, 99*refDay)
	wantPairs(t, "max 0", got, err, "C.SH", "B.SH")
}

func TestFundamentalFilterStaleAndMissing(t *testing.T) {
	deps := refDeps(refCatalog(t, capSids), capRefs(t))
	all := []string{"A.SH", "B.SH", "C.SH", "D.SH", "E.SH"}
	items := func(extra map[string]interface{}) map[string]interface{} {
		res := map[string]interface{}{"statement": "valuation", "field": "market_cap", "min": 5e9}
		for k, v := range extra {
			res[k] = v
		}
		return res
	}
	// C's only snapshot was published at day 90: at day 101 it is 11 days old
	fresh := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, items(map[string]interface{}{"max_age": "10d"}))
	got, err := fresh.FilterWithRuntimeDeps(deps, all, 100*refDay)
	wantPairs(t, "inside max_age", got, err, "A.SH", "B.SH", "C.SH")
	got, err = fresh.FilterWithRuntimeDeps(deps, all, 100*refDay+1)
	wantPairs(t, "one ms past max_age", got, err, "A.SH", "B.SH")
	noLimit := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, items(nil))
	// daily snapshots without max_age are usable for 45 days
	got, err = noLimit.FilterWithRuntimeDeps(deps, all, 135*refDay)
	wantPairs(t, "inside the default age of a daily view", got, err, "A.SH", "B.SH", "C.SH")
	got, err = noLimit.FilterWithRuntimeDeps(deps, all, 135*refDay+1)
	wantPairs(t, "past the default age of a daily view", got, err, "A.SH", "B.SH")

	// default: an instrument without a usable figure never passes a range (D: field not stated, E: no report)
	got, err = noLimit.FilterWithRuntimeDeps(deps, all, 100*refDay)
	wantPairs(t, "missing dropped", got, err, "A.SH", "B.SH", "C.SH")
	keep := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, items(map[string]interface{}{"missing": "keep", "max": 9e9}))
	got, err = keep.FilterWithRuntimeDeps(deps, all, 100*refDay)
	wantPairs(t, "missing kept in input order", got, err, "B.SH", "C.SH", "D.SH", "E.SH")
	// a stale figure is a missing one
	keepFresh := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, items(map[string]interface{}{"missing": "keep", "max_age": "10d"}))
	got, err = keepFresh.FilterWithRuntimeDeps(deps, all, 101*refDay)
	wantPairs(t, "stale kept as missing", got, err, "A.SH", "B.SH", "C.SH", "D.SH", "E.SH")
	// a field no report carries is missing for everybody
	typo := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, map[string]interface{}{"statement": "valuation", "field": "market_capp"})
	got, err = typo.FilterWithRuntimeDeps(deps, all, 100*refDay)
	wantPairs(t, "unknown field", got, err)

	if _, err = noLimit.FilterWithRuntimeDeps(deps, []string{"A.SH", "GHOST"}, 100*refDay); err == nil || err.Code != core.ErrInvalidSymbol {
		t.Fatalf("unknown symbol = %v, want ErrInvalidSymbol", err)
	}
	if _, err = noLimit.FilterWithRuntimeDeps(deps, all, 0); err == nil || err.Code != core.ErrRunTime {
		t.Fatalf("refresh without a time = %v", err)
	}
}

func TestFundamentalFilterTopNIsDeterministic(t *testing.T) {
	refs := NewRefData()
	sids := make(map[string]int32)
	var rows []*orm.FinRow
	var all []string
	for i := 0; i < 40; i++ {
		symbol := string(rune('A'+i/10)) + string(rune('0'+i%10)) + ".SH"
		sid := int32(200 + i)
		sids[symbol] = sid
		all = append(all, symbol)
		if i == 39 {
			continue // no report
		}
		rows = append(rows, valuationRow(sid, 90*refDay, map[string]float64{"market_cap": float64(i/4) * 1e9})) // ties of four
	}
	pinFin(t, refs, orm.FinValuation, "", []string{"market_cap"}, rows...)
	deps := refDeps(refCatalog(t, sids), refs)
	top := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, map[string]interface{}{
		"statement": "valuation", "field": "market_cap", "sort": "desc", "limit": 6})
	// largest first, ties by symbol
	want := []string{"D6.SH", "D7.SH", "D8.SH", "D2.SH", "D3.SH", "D4.SH"}
	rnd := rand.New(rand.NewSource(7))
	for round := 0; round < 20; round++ {
		in := slices.Clone(all)
		rnd.Shuffle(len(in), func(i, j int) { in[i], in[j] = in[j], in[i] })
		got, err := top.FilterWithRuntimeDeps(deps, in, 95*refDay)
		wantPairs(t, "top 6 by market cap", got, err, want...)
	}
	bottom := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, map[string]interface{}{
		"statement": "valuation", "field": "market_cap", "sort": "asc", "limit": 5, "min": 1e9})
	got, err := bottom.FilterWithRuntimeDeps(deps, all, 95*refDay)
	wantPairs(t, "smallest above the minimum", got, err, "A4.SH", "A5.SH", "A6.SH", "A7.SH", "A8.SH")
	// kept instruments without a figure rank after every ranked one
	keep := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, map[string]interface{}{
		"statement": "valuation", "field": "market_cap", "sort": "desc", "min": 9e9, "missing": "keep"})
	got, err = keep.FilterWithRuntimeDeps(deps, all, 95*refDay)
	wantPairs(t, "ranked then unknown", got, err, "D6.SH", "D7.SH", "D8.SH", "D9.SH")
}

// Derived views read the visible history: year-on-year growth of the trailing-twelve-month profit.
func TestFundamentalFilterGrowthView(t *testing.T) {
	refs := NewRefData()
	year := 365 * refDay
	ttm := func(sid int32, pubMS, endMS int64, profit float64) *orm.FinRow {
		return &orm.FinRow{Sid: sid, PubMS: pubMS, PeriodEnd: endMS, Period: orm.FinPeriodTTM, Currency: "CNY",
			Items: map[string]float64{"net_income": profit}}
	}
	pinFin(t, refs, orm.FinIncome, orm.FinPeriodTTM, []string{"net_income"},
		ttm(101, 400*refDay, 370*refDay, 100), ttm(101, 400*refDay+year, 370*refDay+year, 130), // +30%
		ttm(102, 400*refDay, 370*refDay, 100), ttm(102, 400*refDay+year, 370*refDay+year, 105), // +5%
		ttm(103, 400*refDay+year, 370*refDay+year, 500), // no year-ago period
	)
	deps := refDeps(refCatalog(t, capSids), refs)
	all := []string{"A.SH", "B.SH", "C.SH"}
	growth := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, map[string]interface{}{
		"statement": "income", "period": "ttm", "field": "net_income@yoy_growth", "min": 0.1})
	got, err := growth.FilterWithRuntimeDeps(deps, all, 400*refDay+year-1)
	wantPairs(t, "before the second report", got, err)
	got, err = growth.FilterWithRuntimeDeps(deps, all, 400*refDay+year)
	wantPairs(t, "growth above 10%", got, err, "A.SH")
}

func TestFundamentalFilterConfigErrors(t *testing.T) {
	cases := []struct {
		items map[string]interface{}
		want  string
	}{
		{map[string]interface{}{"field": "market_cap"}, "unknown statement"},
		{map[string]interface{}{"statement": "valuations", "field": "market_cap"}, "unknown statement"},
		{map[string]interface{}{"statement": "valuation"}, "bad fundamentals field"},
		{map[string]interface{}{"statement": "valuation", "field": "market_cap@qoq"}, "bad fundamentals field"},
		{map[string]interface{}{"statement": "valuation", "field": "market_cap", "period": "ttm"}, "has no period"},
		{map[string]interface{}{"statement": "valuation", "field": "market_cap", "period": "report"}, "has no period"},
		{map[string]interface{}{"statement": "balance", "field": "total_assets", "period": "ttm"}, "has no period"},
		{map[string]interface{}{"statement": "income", "field": "revenue", "period": "daily"}, "has no period"},
		{map[string]interface{}{"statement": "valuation", "field": "pe", "missing": "pass"}, "missing must be"},
		{map[string]interface{}{"statement": "valuation", "field": "pe", "sort": "down"}, "sort must be"},
		{map[string]interface{}{"statement": "valuation", "field": "pe", "limit": 10}, "limit needs sort"},
		{map[string]interface{}{"statement": "valuation", "field": "pe", "min": 5, "max": 1}, "is above max"},
		{map[string]interface{}{"statement": "valuation", "field": "pe", "max_age": "soon"}, "max_age"},
	}
	for _, c := range cases {
		_, err := CreateFilter(&config.CommonPairFilter{Name: FundamentalFilterName, Items: c.items}, true)
		if err == nil || err.Code != core.ErrBadConfig || !strings.Contains(err.Short(), c.want) {
			t.Errorf("config %v = %v, want a config error with %q", c.items, err, c.want)
		}
	}
	for _, items := range []map[string]interface{}{
		{"statement": "income", "field": "revenue@yoy_growth", "period": "report", "min": 0.1},
		{"statement": "balance", "field": "total_assets", "period": "annual"},
		{"statement": "cashflow", "field": "free_cash_flow", "period": "ttm", "sort": "desc", "limit": 3, "max_age": "200d"},
		{"statement": "valuation", "field": "market_cap", "min": 5000000000, "disable": true},
	} {
		if _, err := CreateFilter(&config.CommonPairFilter{Name: FundamentalFilterName, Items: items}, true); err != nil {
			t.Errorf("config %v: %v", items, err)
		}
	}
	flt := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, map[string]interface{}{"statement": "valuation", "field": "pe"})
	if _, err := flt.Filter([]string{"A"}, 1); err == nil {
		t.Fatal("Filter without runtime dependencies must fail")
	}
	// without pinned data and without a storage the filter fails instead of passing everything
	if _, err := flt.FilterWithRuntimeDeps(refDeps(refCatalog(t, capSids), nil), []string{"A.SH"}, refDay); err == nil || err.Code != core.ErrRunTime {
		t.Fatalf("filter without storage = %v", err)
	}
}
