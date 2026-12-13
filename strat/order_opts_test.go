package strat

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
)

func TestBuildEnterMapsOptionsToRequest(t *testing.T) {
	req, err := buildEnter(Short, []Opt{
		Tag("x"), Cost(1.5), Leverage(3), StopLoss(90), TakeProfitDist(20), TakeProfitTag("tp"),
		Trail(95, 1), Limit(100), OCO("g"), StopBars(4), ClientID("c"), Info("max_delay_secs", "9"),
		TakeProfitLadder(TakeProfitTarget{Rate: 0.02, ExitRate: 0.5}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !req.Short || req.Tag != "x" || req.CostRate != 1.5 || req.Leverage != 3 || req.StopLoss != 90 ||
		req.TakeProfitVal != 20 || req.TakeProfitTag != "tp" || req.ActivationPrice != 95 || req.CallbackPct != 1 ||
		req.Limit != 100 || req.OCOGroup != "g" || req.StopBars != 4 || req.ClientID != "c" ||
		req.Infos["max_delay_secs"] != "9" || len(req.TakeProfits) != 1 || !req.Log {
		t.Fatalf("unexpected request %+v", req)
	}
	long, err := buildEnter(Long, []Opt{Tag("y"), Quiet()})
	if err != nil || long.Short || long.Log {
		t.Fatalf("long quiet request %+v err %v", long, err)
	}
}

func TestBuildEnterRejectsInexpressibleCombinations(t *testing.T) {
	cases := map[string][]Opt{
		"mutually exclusive": {Tag("x"), Cost(1), Notional(10)},
		"size twice":         {Tag("x"), Amount(1), Amount(2)},
		"stop loss pair":     {Tag("x"), StopLoss(1), StopLossDist(2)},
		"take profit pair":   {Tag("x"), TakeProfit(1), TakeProfitDist(2)},
		"exit only option":   {Tag("x"), EnterTag("a")},
		"empty option":       {Tag("x"), {}},
	}
	for name, opts := range cases {
		if _, err := buildEnter(Long, opts); err == nil {
			t.Fatalf("%s: expected an error", name)
		}
	}
	if _, err := buildEnter(Both, []Opt{Tag("x")}); err == nil || !strings.Contains(err.Error(), "side") {
		t.Fatalf("Both is not an entry side: %v", err)
	}
	if _, err := buildExit([]Opt{Cost(1)}); err == nil {
		t.Fatal("Cost does not apply to exits")
	}
}

func TestBuildExitMapsOptionsToRequest(t *testing.T) {
	req, err := buildExit([]Opt{Tag("t"), EnterTag("e"), OnSide(Long), Rate(0.5), OrderID(7), FilledOnly(), Force(), Limit(3)})
	if err != nil {
		t.Fatal(err)
	}
	if req.Tag != "t" || req.EnterTag != "e" || req.Dirt != core.OdDirtLong || req.ExitRate != 0.5 || req.OrderID != 7 ||
		!req.FilledOnly || !req.Force || req.Limit != 3 {
		t.Fatalf("unexpected request %+v", req)
	}
	if req, _ := buildExit(nil); req.Dirt != core.OdDirtBoth {
		t.Fatal("a bare Exit exits both directions")
	}
}

// Building an option list costs the one request allocation (the request is queued), nothing for the options.
func TestBuildEnterAllocatesOnlyTheRequest(t *testing.T) {
	var req *EnterReq
	allocs := testing.AllocsPerRun(100, func() {
		req, _ = buildEnter(Long, []Opt{Tag("x"), Cost(1.5), StopLoss(90), Limit(100)})
	})
	if allocs > 1 {
		t.Fatalf("buildEnter allocates %v times, want the request only", allocs)
	}
	_ = req
}

func BenchmarkEnterOptions(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = buildEnter(Long, []Opt{Tag("x"), Cost(1.5), StopLoss(90)})
	}
}

func BenchmarkEnterStruct(b *testing.B) {
	b.ReportAllocs()
	var sink *EnterReq
	for i := 0; i < b.N; i++ {
		sink = &EnterReq{Tag: "x", CostRate: 1.5, StopLoss: 90, Log: true}
	}
	_ = sink
}
