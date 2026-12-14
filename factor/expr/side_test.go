package expr

import (
	"math"
	"strings"
	"testing"
	"time"

	fcore "github.com/banbox/banbot/factor/core"
	ormFin "github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/orm/refdata"
)

func goHash(t *testing.T, n *fcore.Node) string {
	t.Helper()
	p, err := fcore.New().Add("score", n).Compile()
	if err != nil {
		t.Fatal(err)
	}
	return p.Hash()
}

func TestSideSyntaxLowersToTheGoNodes(t *testing.T) {
	const day = int64(86_400_000)
	price := fcore.Field("prices", "close", "1h")
	fin := func(statement, period, field string, maxAge int64) *fcore.Node {
		return fcore.Fin(statement, period, field, "1h", maxAge)
	}
	cases := map[string]*fcore.Node{
		`fin_income.net_income`:                          fin(ormFin.FinIncome, "", "net_income", 0),
		`fin_income.report.net_income`:                   fin(ormFin.FinIncome, ormFin.FinPeriodReport, "net_income", 0),
		`fin_income.ttm.revenue`:                         fin(ormFin.FinIncome, ormFin.FinPeriodTTM, "revenue", 0),
		`fin_cashflow.annual.net_operate_cash_flow`:      fin(ormFin.FinCashflow, ormFin.FinPeriodAnnual, "net_operate_cash_flow", 0),
		`fin_income.quarter.revenue`:                     fin(ormFin.FinIncome, ormFin.FinPeriodQuarter, "revenue", 0),
		`fin_balance.total_assets`:                       fin(ormFin.FinBalance, "", "total_assets", 0),
		`fin_valuation.pe_ttm`:                           fin(ormFin.FinValuation, "", "pe_ttm", 0),
		`fin_valuation.daily.market_cap`:                 fin(ormFin.FinValuation, ormFin.FinPeriodDaily, "market_cap", 0),
		`fin_income.period_end`:                          fin(ormFin.FinIncome, "", fcore.FinFieldPeriodEnd, 0),
		`fin_income.ttm.pub_ms`:                          fin(ormFin.FinIncome, ormFin.FinPeriodTTM, fcore.FinFieldPubMS, 0),
		`fin_income.age_ms`:                              fin(ormFin.FinIncome, "", fcore.FinFieldAgeMS, 0),
		`fin.prev(fin_income.net_income)`:                fin(ormFin.FinIncome, "", "net_income@prev", 0),
		`fin.yoy(fin_income.quarter.revenue)`:            fin(ormFin.FinIncome, ormFin.FinPeriodQuarter, "revenue@yoy", 0),
		`fin.growth(fin_income.ttm.revenue)`:             fin(ormFin.FinIncome, ormFin.FinPeriodTTM, "revenue@growth", 0),
		`fin.yoy_growth(fin_income.net_income, "180d")`:  fin(ormFin.FinIncome, "", "net_income@yoy_growth", 180*day),
		`fin.asof(fin_valuation.pe_ttm, "5d")`:           fin(ormFin.FinValuation, "", "pe_ttm", 5*day),
		`fin.asof(fin_valuation.pe_ttm, 7200000)`:        fin(ormFin.FinValuation, "", "pe_ttm", 7_200_000),
		`fin.asof(fin_valuation.pe_ttm, "2w")`:           fin(ormFin.FinValuation, "", "pe_ttm", 14*day),
		`fin.field("fin_income.ttm", "R&D cost")`:        fin(ormFin.FinIncome, ormFin.FinPeriodTTM, "R&D cost", 0),
		`fin.field("fin_income", "net_income", "36h")`:   fin(ormFin.FinIncome, "", "net_income", 36*3_600_000),
		`fin.yoy(fin.field("fin_income", "net_income"))`: fin(ormFin.FinIncome, "", "net_income@yoy", 0),
		`member("index:000300.SH")`:                      fcore.Member("index:000300.SH", "1h"),
		`in_index("000300.SH")`:                          fcore.IndexMember("000300.SH", "1h"),
		`has_flag("risk_warning")`:                       fcore.FlagMember("risk_warning", "1h"),
		`group.zscore(kline.close, sector("SW2021"))`:    fcore.SectorZScoreBy(price, "SW2021"),
		`group.demean(kline.close, sector("SW2021"))`:    fcore.SectorDemeanBy(price, "SW2021"),
		`group.rank(kline.close, sector("SW2021"))`:      fcore.SectorRankBy(price, "SW2021"),
		`group.pct_rank(kline.close, sector("SW2021"))`:  fcore.SectorPctRankBy(price, "SW2021"),
		`group.rank(kline.close, sector)`:                fcore.SectorRankBy(price, ""),
		`group.zscore(kline.close, sector)`:              fcore.SectorZScore(price),
		`fin_income.ttm.net_income / fin_valuation.market_cap`: fcore.Div(
			fin(ormFin.FinIncome, ormFin.FinPeriodTTM, "net_income", 0), fin(ormFin.FinValuation, "", "market_cap", 0)),
	}
	seen := map[string]string{}
	for source, want := range cases {
		plan, err := Compile(specFor(source))
		if err != nil {
			t.Fatalf("%s: %v", source, err)
		}
		if plan.Hash() != goHash(t, want) {
			t.Fatalf("%s does not lower to the Go node", source)
		}
		seen[plan.Hash()] = source
	}
	// The default view spelled out (report statements: report; valuation: daily) is the same node as the bare
	// form; every other expression is a distinct plan.
	if len(seen) != len(cases)-2 {
		t.Fatalf("%d distinct plans from %d expressions", len(seen), len(cases))
	}

	stale := specFor(`cs.rank(fresh(quote.close, quote)) + stale(quote)`)
	stale.Bindings["quote"] = Binding{Source: "quotes", TimeFrame: "1d", Sampling: "asof", MaxAgeMS: 5 * day}
	plan := mustCompile(t, stale)
	flag := fcore.StaleFlag("quotes", "1d", "1h", 5*day)
	want := fcore.Add(fcore.Rank(fcore.Fresh(fcore.AsOfField("quotes", "close", "1d", "1h", 5*day), flag)), flag)
	if plan.Hash() != goHash(t, want) {
		t.Fatal("stale/fresh do not lower to the Go nodes")
	}
}

func TestSideSyntaxErrors(t *testing.T) {
	for source, fragment := range map[string]string{
		`fin_income.median.net_income`:                     "has no view",
		`fin_balance.ttm.total_assets`:                     "has no view",
		`fin_income.a.b.c`:                                 "expected fin_income.field",
		`fin.yoy(kline.close)`:                             "expected a fundamentals leaf",
		`fin.yoy(fin.prev(fin_income.net_income))`:         "expected a fundamentals leaf",
		`fin.yoy(fin_income.pub_ms)`:                       "",
		`fin.asof(fin_income.net_income)`:                  "staleness limit",
		`fin.asof(fin_income.net_income, "soon")`:          "invalid duration",
		`fin.asof(fin_income.net_income, "0d")`:            "invalid duration",
		`fin.asof(fin_income.net_income, -5)`:              "",
		`fin.prev()`:                                       "expects a fundamentals leaf",
		`fin.field("fin_nothing", "x")`:                    "unknown fundamentals view",
		`fin.field("fin_income", "")`:                      "must not be empty",
		`fin.field("fin_income")`:                          "fin.field expects",
		`member()`:                                         "expects 1 string argument",
		`member(kline.close)`:                              "non-empty string literal",
		`in_index(" ")`:                                    "non-empty string literal",
		`in_index("sector:SW2021")`:                        "not a index group",
		`in_index("index:")`:                               "no index code",
		`in_index("index:index:000300.SH")`:                "no index code",
		`has_flag("index:000300.SH")`:                      "not a flag group",
		`member("000300.SH")`:                              "canonical group id",
		`member("index:")`:                                 "canonical group id",
		`group.rank(kline.close)`:                          "group.rank expects",
		`group.rank(kline.close, kline.close)`:             "as its group",
		`group.zscore(kline.close, sector())`:              "one classification scheme",
		`group.zscore(kline.close, sector(""))`:            "non-empty string literal",
		`stale(nothing)`:                                   "expected a binding alias",
		`fresh(kline.close)`:                               "fresh expects",
		`mtf.asof("1d", fin_income.net_income)`:            "cannot be used inside mtf.asof",
		`mtf.asof("1d", member("index:X"))`:                "cannot be used inside mtf.asof",
		`mtf.asof("1d", stale(kline))`:                     "cannot be used inside mtf.asof",
		`mtf.asof("1d", group.zscore(close, sector("S")))`: "cannot be used inside mtf.asof",
	} {
		_, err := Compile(specFor(source))
		if err == nil {
			t.Fatalf("%s: expected an error", source)
		}
		if !strings.Contains(err.Error(), fragment) {
			t.Fatalf("%s: error %q does not mention %q", source, err, fragment)
		}
	}
	for _, alias := range []string{"fin", "fin_income", "fin_valuation"} {
		spec := specFor("kline.close")
		spec.Bindings[alias] = Binding{Source: "prices", TimeFrame: "1h"}
		if _, err := Compile(spec); err == nil {
			t.Fatalf("binding alias %q must be reserved", alias)
		}
	}
}

// The documented example: earnings yield, sector-neutral, over the members of an index.
func TestEarningsYieldSectorNeutralOverIndexMembers(t *testing.T) {
	spec := specFor(`group.zscore(factor.ey, sector("SW"))`)
	// Dividing by the 1/0 membership flag leaves non-members without a value.
	spec.Lets = map[string]string{"ey": `fin_income.ttm.net_income / fin_valuation.market_cap / in_index("TEST300")`}
	spec.Outputs["rank"] = `cs.pct_rank(factor.ey)`
	spec.Outputs["price"] = `kline.close`
	plan, err := Compile(spec)
	if err != nil {
		t.Fatal(err)
	}
	const hour = int64(3_600_000)
	base := time.Date(2024, 5, 6, 0, 0, 0, 0, time.UTC).UnixMilli()
	quarter := time.Date(2024, 3, 31, 0, 0, 0, 0, time.UTC).UnixMilli()
	income, valuation := map[int32]*ormFin.FinTimeline{}, map[int32]*ormFin.FinTimeline{}
	profit := map[int32]float64{1: 10, 2: 30, 3: 20, 4: 80, 5: 50}
	for sid, value := range profit {
		pub := base - 24*hour
		if sid == 3 {
			pub = base + 2*hour + hour/2 // reported between the second and third bar
		}
		tl, err := ormFin.BuildFinTimeline(sid, ormFin.FinIncome, ormFin.FinPeriodTTM, []string{"net_income"}, []*ormFin.FinRow{{PubMS: pub, PeriodEnd: quarter, Period: ormFin.FinPeriodTTM, Items: map[string]float64{"net_income": value}}})
		if err != nil {
			t.Fatal(err)
		}
		income[sid] = tl
		if valuation[sid], err = ormFin.BuildFinTimeline(sid, ormFin.FinValuation, "", []string{"market_cap"}, []*ormFin.FinRow{{PubMS: base - hour, PeriodEnd: base - 24*hour, Period: ormFin.FinPeriodDaily, Items: map[string]float64{"market_cap": 1000}}}); err != nil {
			t.Fatal(err)
		}
	}
	side := fcore.SideInputs{
		Fin: fcore.NewFinSet(map[string]map[int32]*ormFin.FinTimeline{ormFin.FinSource(ormFin.FinIncome, ormFin.FinPeriodTTM): income, ormFin.FinSource(ormFin.FinValuation, ""): valuation}),
		Membership: refdata.NewMembershipIndex([]*refdata.Membership{
			{Group: refdata.IndexGroup("TEST300"), Sid: 1}, {Group: refdata.IndexGroup("TEST300"), Sid: 2}, {Group: refdata.IndexGroup("TEST300"), Sid: 3},
			{Group: refdata.IndexGroup("TEST300"), Sid: 4, StartMS: base + 4*hour}, // joins at the fourth bar
			{Group: refdata.SectorGroup("SW", "bank"), Sid: 1}, {Group: refdata.SectorGroup("SW", "bank"), Sid: 2},
			{Group: refdata.SectorGroup("SW", "tech"), Sid: 3}, {Group: refdata.SectorGroup("SW", "tech"), Sid: 4}, {Group: refdata.SectorGroup("SW", "tech"), Sid: 5},
		}),
	}
	session, err := fcore.NewSession(plan)
	if err != nil {
		t.Fatal(err)
	}
	session.SetSideInputs(side)
	for bar := 1; bar <= 4; bar++ {
		values := map[int32]map[string]any{}
		for sid := range profit {
			values[sid] = map[string]any{"close": 1.0}
		}
		frame, err := session.Evaluate(snapshot(t, base+int64(bar)*hour, values))
		if err != nil {
			t.Fatal(err)
		}
		z, rank := frame.Values["score"], frame.Values["rank"]
		near := func(n fcore.Numeric, want float64) bool {
			return n.Validity == fcore.Valid && math.Abs(n.Value-want) < 1e-9
		}
		if !near(z[1], -1) || !near(z[2], 1) || rank[5].Validity == fcore.Valid {
			t.Fatalf("bar %d: bank z-scores %v %v, non-member rank %v", bar, z[1], z[2], rank[5])
		}
		switch {
		case bar < 3: // sid 3 has not reported: only the two banks are ranked
			if z[3].Validity == fcore.Valid || !near(rank[2], 1) || !near(rank[1], 0) {
				t.Fatalf("bar %d: %v %v %v", bar, z[3], rank[1], rank[2])
			}
		case bar == 3: // reported; alone in its sector among the members
			if !near(z[3], 0) || !near(rank[3], 0.5) || z[4].Validity == fcore.Valid {
				t.Fatalf("bar 3: %v %v %v", z[3], rank[3], z[4])
			}
		default: // sid 4 joined the index
			if !near(z[3], -1) || !near(z[4], 1) || !near(rank[4], 1) {
				t.Fatalf("bar 4: %v %v %v", z[3], z[4], rank[4])
			}
		}
	}
}

// TestGroupArgumentsAcceptBareAndCanonical: in_index and has_flag take the bare code or the canonical group id of
// their kind and lower to the same node as member() with that id.
func TestGroupArgumentsAcceptBareAndCanonical(t *testing.T) {
	cases := map[string]string{
		`in_index("000300.SH")`:         "index:000300.SH",
		`in_index("index:000300.SH")`:   "index:000300.SH",
		`has_flag("risk_warning")`:      "flag:risk_warning",
		`has_flag("flag:risk_warning")`: "flag:risk_warning",
	}
	for source, group := range cases {
		got, err := Compile(specFor(source))
		if err != nil {
			t.Fatalf("%s: %v", source, err)
		}
		want, err := Compile(specFor(`member("` + group + `")`))
		if err != nil {
			t.Fatal(err)
		}
		if got.Hash() != want.Hash() {
			t.Fatalf("%s lowers to a different plan than member(%q)", source, group)
		}
	}
}
