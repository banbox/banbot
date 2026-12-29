package report

import (
	"fmt"
	"testing"
)

func cardTrades() []RunCardTrade {
	var out []RunCardTrade
	add := func(symbol string, profits ...float64) {
		for _, p := range profits {
			out = append(out, RunCardTrade{Symbol: symbol, Key: fmt.Sprint(len(out)), Profit: p, Fee: 1, Funding: -0.5})
		}
	}
	add("A", 100, 20)
	add("B", 50)
	add("C", 30, -10)
	add("D", -40)
	return out
}

func want(t *testing.T, name string, got *float64, value float64) {
	t.Helper()
	if got == nil || *got != value {
		t.Fatalf("%s=%v want %v", name, got, value)
	}
}

func TestRunCardRobustnessEstimates(t *testing.T) {
	got := NewRunCardRobustness(RunCardInput{Trades: cardTrades(), TotalInvest: 1000})
	z := got.ZeroCost
	if !z.Estimate || z.Reason != "" {
		t.Fatalf("zero cost %+v", z)
	}
	// total 150, six orders of fee 1 and net funding -0.5 each
	want(t, "fees", z.FeesAdded, 6)
	want(t, "funding", z.FundingAdded, -3)
	want(t, "zero cost profit", z.Profit, 153)
	want(t, "zero cost pct", z.ProfitPct, 15.3)
	if len(got.WithoutTop) != 3 {
		t.Fatalf("items %d", len(got.WithoutTop))
	}
	one, three, five := got.WithoutTop[0], got.WithoutTop[1], got.WithoutTop[2]
	want(t, "without A", one.Profit, 30)
	if one.Removed != 1 || one.Symbols[0] != "A" || !one.Estimate {
		t.Fatalf("top symbol %+v", one)
	}
	want(t, "without A B C", three.Profit, -40)
	want(t, "removed A B C", three.RemovedProfit, 190)
	// the five best orders are 100, 50, 30, 20 and -10: only the four profitable ones are removed
	want(t, "without top orders", five.Profit, -50)
	if five.Removed != 4 {
		t.Fatalf("top orders %+v", five)
	}
}

func TestRunCardRobustnessOmitsWithReason(t *testing.T) {
	cases := []struct {
		in     RunCardInput
		zero   string
		top    string
		sharpe string
	}{
		{RunCardInput{}, RunCardNoOrders, RunCardNoOrders, RunCardTooFewObservations},
		{RunCardInput{Trades: cardTrades(), Liquidated: true}, RunCardLiquidated, RunCardLiquidated, RunCardTooFewObservations},
		{RunCardInput{Trades: cardTrades(), FXIncomplete: true, DailyReturns: make([]float64, 60), AnnualDays: 365},
			RunCardFXIncomplete, RunCardFXIncomplete, RunCardZeroVariance},
		{RunCardInput{Trades: cardTrades()[:1], DailyReturns: make([]float64, 59), AnnualDays: 365},
			"", RunCardTooFewSymbols, RunCardTooFewObservations},
	}
	for i, c := range cases {
		got := NewRunCardRobustness(c.in)
		s := got.SharpeInterval
		if got.ZeroCost.Reason != c.zero || got.WithoutTop[0].Reason != c.top || s.Reason != c.sharpe {
			t.Fatalf("case %d: %q %q %q", i, got.ZeroCost.Reason, got.WithoutTop[0].Reason, s.Reason)
		}
		if s.Lower != nil || s.Upper != nil || got.WithoutTop[0].Profit != nil || (c.zero != "" && got.ZeroCost.Profit != nil) {
			t.Fatalf("case %d: omitted figure has a value", i)
		}
	}
	losing := []RunCardTrade{{Symbol: "A", Profit: -1}, {Symbol: "B", Profit: -2}}
	if got := NewRunCardRobustness(RunCardInput{Trades: losing}); got.WithoutTop[0].Reason != RunCardNoProfitableContributor {
		t.Fatalf("losing %+v", got.WithoutTop[0])
	}
}

func TestRunCardSharpeInterval(t *testing.T) {
	returns := make([]float64, 64)
	for i := range returns {
		returns[i] = float64(i%7)/1000 - 0.002
	}
	s := NewRunCardRobustness(RunCardInput{DailyReturns: returns, AnnualDays: 365}).SharpeInterval
	if s.Reason != "" || s.Samples != 64 || s.BlockLen != 4 || s.Sharpe == nil || !(*s.Lower <= *s.Upper) {
		t.Fatalf("%+v", s)
	}
}
