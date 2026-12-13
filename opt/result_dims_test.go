package opt

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type dimsVenue struct {
	banexg.Venue
	id string
}

func (v dimsVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: v.id} }

// dimsResult builds a two-market, two-policy result: crypto on venue cx settled in USDT, stocks on venue sx settled in CNY.
func dimsResult(t *testing.T) (*BTResult, []*ormo.InOutOrder) {
	t.Helper()
	deps := replayReportDepsForTest(nil)
	insList := []*orm.Instrument{
		{ID: 1, Scope: "cx", Asset: "crypto", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
		{ID: 2, Scope: "sx", Asset: "stock", Kind: orm.KindSpot, Symbol: "600000", Base: "600000", Quote: "CNY", Settle: "CNY"},
	}
	if err := deps.Symbols.SetInstruments(insList); err != nil {
		t.Fatal(err)
	}
	markets := &market.Markets{}
	markets.AddMarket(&market.MarketCtx{Label: "crypto_main"}, dimsVenue{id: "cx"}, nil)
	markets.AddMarket(&market.MarketCtx{Label: "cn_stock"}, dimsVenue{id: "sx"}, nil)
	deps.Symbols.BindMarkets(markets)
	r := NewBTResult()
	r.reportDeps = deps
	mk := func(id, sid int64, sym, strat string, profit float64) *ormo.InOutOrder {
		return &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id, Sid: sid, Symbol: sym, Strategy: strat, Leverage: 1, Profit: profit,
			EnterAt: 1_700_000_000_000, ExitAt: 1_700_003_600_000}, Enter: &ormo.ExOrder{Filled: 1, Average: 1}, Exit: &ormo.ExOrder{}}
	}
	orders := []*ormo.InOutOrder{
		mk(1, 1, "BTC/USDT", "trend", 30), mk(2, 1, "BTC/USDT", "revert", -10), mk(3, 2, "600000", "trend", 20),
	}
	prev := calcMeasureByOrdersFn
	t.Cleanup(func() { calcMeasureByOrdersFn = prev })
	calcMeasureByOrdersFn = func([]*ormo.InOutOrder, *ReportDeps) (float64, float64, *errs.Error) { return 1, 1, nil }
	if err := r.groupByPairs(orders); err != nil {
		t.Fatal(err)
	}
	if err := r.groupByDims(orders); err != nil {
		t.Fatal(err)
	}
	return r, orders
}

func TestGroupByDimsContribution(t *testing.T) {
	r, _ := dimsResult(t)
	check := func(name string, grps []*report.RowItem, titles []string, profits []float64) {
		t.Helper()
		if len(grps) != len(titles) {
			t.Fatalf("%s: %d groups, want %d", name, len(grps), len(titles))
		}
		var share float64
		for i, g := range grps {
			if g.Title != titles[i] || g.ProfitSum != profits[i] {
				t.Fatalf("%s[%d] = %s/%v, want %s/%v", name, i, g.Title, g.ProfitSum, titles[i], profits[i])
			}
			share += g.ProfitShare
		}
		if math.Abs(share-1) > 1e-9 {
			t.Fatalf("%s: shares sum to %v", name, share)
		}
	}
	check("market", r.MarketGrps, []string{"cn_stock", "crypto_main"}, []float64{20, 20})
	check("asset", r.AssetGrps, []string{"crypto", "stock"}, []float64{20, 20})
	check("settle", r.SettleGrps, []string{"CNY", "USDT"}, []float64{20, 20})
	check("policy", r.PolicyGrps, []string{"trend", "revert"}, []float64{50, -10})
	if g := r.PolicyGrps[0]; g.ProfitShare != 1.25 || r.PolicyGrps[1].ProfitShare != -0.25 {
		t.Fatalf("policy shares %v %v", g.ProfitShare, r.PolicyGrps[1].ProfitShare)
	}
	for _, g := range r.PairGrps {
		want := map[string][3]string{"BTC/USDT": {"crypto_main", "crypto", "USDT"}, "600000": {"cn_stock", "stock", "CNY"}}[g.Title]
		if got := [3]string{g.Market, g.Asset, g.Settle}; got != want {
			t.Fatalf("pair %s dims %v, want %v", g.Title, got, want)
		}
	}
}

// The dimension groups and schema_version are part of detail.json: pin their JSON shape.
func TestDetailJSONDimsShape(t *testing.T) {
	r, _ := dimsResult(t)
	r.OutDir = t.TempDir()
	if err := r.dumpDetail(""); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(r.OutDir, "detail.json"))
	if err != nil {
		t.Fatal(err)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil {
		t.Fatal(err)
	}
	if string(top["schema_version"]) != "1" {
		t.Fatalf("schema_version = %s", top["schema_version"])
	}
	for _, key := range []string{"pairGrps", "dateGrps", "marketGrps", "assetGrps", "settleGrps", "policyGrps"} {
		if _, ok := top[key]; !ok && key != "dateGrps" {
			t.Fatalf("detail.json lacks %s", key)
		}
	}
	var rows []map[string]any
	if err := json.Unmarshal(top["marketGrps"], &rows); err != nil {
		t.Fatal(err)
	}
	row := rows[0]
	for _, key := range []string{"title", "market", "profitShare", "orderNum", "winCount", "profitSum", "profitPctSum", "costSum", "sharpe", "sortino"} {
		if _, ok := row[key]; !ok {
			t.Fatalf("marketGrps row lacks %s: %v", key, row)
		}
	}
	if _, ok := row["asset"]; ok {
		t.Fatalf("market row must not carry asset: %v", row)
	}
	back, perr := ParseBtResult(filepath.Join(r.OutDir, "detail.json"))
	if perr != nil || back.SchemaVersion != DetailSchemaVersion || len(back.MarketGrps) != 2 {
		t.Fatalf("round trip: %v %+v", perr, back)
	}
}
