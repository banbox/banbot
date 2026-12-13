package opt

import (
	"math"
	"testing"
)

// testdata/v0.9.7/detail.json is the detail.json a banbot v0.9.7 backtest wrote next to testdata orders.gob of
// orm/ormo (212 orders, one trend strategy on 8h bars). Newer builds add keys (liquidated*, fundShortage,
// gap/delist shares ...); every old key must keep decoding with its value.
func TestParseBtResultV097Detail(t *testing.T) {
	res, err := ParseBtResult("testdata/v0.9.7/detail.json")
	if err != nil {
		t.Fatal(err)
	}
	near := func(name string, got, want float64) {
		t.Helper()
		if math.Abs(got-want) > 1e-9*math.Max(1, math.Abs(want)) {
			t.Errorf("%s=%v, want %v", name, got, want)
		}
	}
	near("totProfit", res.TotProfit, 4017.266967544673)
	near("totProfitPct", res.TotProfitPct, 40.172669675446734)
	near("totFee", res.TotFee, 74.35291961379598)
	near("finBalance", res.FinBalance, 14017.266967544638)
	near("maxDrawDownPct", res.MaxDrawDownPct, 9.788189646594034)
	near("sharpe", res.SharpeRatio, 1.2983291850218839)
	near("sortino", res.SortinoRatio, 2.120208733986865)
	if res.UlcerIndex == nil {
		t.Fatal("ulcerIndex lost")
	}
	near("ulcer", *res.UlcerIndex, 3.1491345545254914)
	near("winRatePct", res.WinRatePct, 67.45283018867924)
	if res.OrderNum != 212 || res.MaxOpenOrders != 21 || res.BarNum != 483039 || res.StartMS != 1651363200000 || res.EndMS != 1730419200000 {
		t.Fatalf("counters/time range: %+v", res)
	}
	if res.TotalInvest != 10000 || res.UlcerSource != "daily_equity" || len(res.DailyEquity) != 916 {
		t.Fatalf("invest/ulcer/dailyEquity: %v %q %d", res.TotalInvest, res.UlcerSource, len(res.DailyEquity))
	}
	if res.Plots == nil || len(res.Plots.Labels) == 0 || len(res.PairGrps) != 20 || len(res.EnterGrps) != 2 || len(res.ExitGrps) != 3 || len(res.TfHits) != 1 {
		t.Fatalf("plots/groups: %+v", res.Plots)
	}
	// keys later versions added stay at their zero value on an old file
	if res.Liquidated || res.LiquidatedCause != "" {
		t.Fatalf("an old file is not liquidated: %v %q", res.Liquidated, res.LiquidatedCause)
	}
}
