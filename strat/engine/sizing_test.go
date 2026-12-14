package engine

import (
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
)

// fakeBridge is an AccountBridge with scripted answers.
type fakeBridge struct {
	probe  func(strat.EntryProbe) strat.EntryVerdict
	unit   float64
	probes []strat.EntryProbe
	expo   strat.Exposure
}

func (f *fakeBridge) ProbeEntry(p strat.EntryProbe) strat.EntryVerdict {
	f.probes = append(f.probes, p)
	if f.probe != nil {
		return f.probe(p)
	}
	return strat.EntryVerdict{}
}

func (f *fakeBridge) UnitValue(_ string, _ int32, price, _ float64) (float64, bool) {
	if f.unit > 0 {
		return f.unit, true
	}
	return price, true
}

func (f *fakeBridge) Exposure(string, int32) (strat.Exposure, bool) { return f.expo, true }

func sizingJob(t *testing.T, market string) (*strat.StratJob, *[]*strat.Event) {
	t.Helper()
	cfg := &config.Config{StakeAmount: 100, Leverage: 5, OpenVolRate: 1, Accounts: map[string]*config.AccountConfig{"default": {Leverage: 5}}}
	job, _ := newRiskSizingTestJob(t, market, cfg, 10000, 2000, 1000)
	var got []*strat.Event
	job.Strat.OnEvent = func(_ *strat.StratJob, e *strat.Event) { got = append(got, e) }
	return job, &got
}

func TestOpenOrderSizingChecksAndTypedRejections(t *testing.T) {
	cases := []struct {
		name       string
		market     string
		req        strat.EnterReq
		bridge     func(strat.EntryProbe) strat.EntryVerdict
		wantReason string // "" = accepted and queued
		wantCost   float64
	}{
		{name: "accepted in base currency", market: banexg.MarketLinear, req: strat.EnterReq{Tag: "t", LegalCost: 500}, wantCost: 500},
		{name: "rules refuse below one lot", market: banexg.MarketLinear, req: strat.EnterReq{Tag: "t", LegalCost: 3},
			bridge: func(strat.EntryProbe) strat.EntryVerdict { return strat.EntryVerdict{Reason: rule.BelowLot.String()} }, wantReason: "below_lot", wantCost: 3},
		{name: "rules refuse below the minimum notional", market: banexg.MarketLinear, req: strat.EnterReq{Tag: "t", LegalCost: 3},
			bridge: func(strat.EntryProbe) strat.EntryVerdict {
				return strat.EntryVerdict{Reason: rule.BelowMinNotional.String()}
			}, wantReason: "below_min_notional", wantCost: 3},
		{name: "fx unavailable", market: banexg.MarketLinear, req: strat.EnterReq{Tag: "t", LegalCost: 500},
			bridge: func(strat.EntryProbe) strat.EntryVerdict {
				return strat.EntryVerdict{Reason: strat.RejectFXUnavailable}
			}, wantReason: "fx_unavailable", wantCost: 500},
		{name: "spot cannot be sold short", market: banexg.MarketSpot, req: strat.EnterReq{Tag: "t", Short: true, LegalCost: 500}, wantReason: "no_short", wantCost: 500},
		{name: "contract may be sold short", market: banexg.MarketLinear, req: strat.EnterReq{Tag: "t", Short: true, LegalCost: 500}, wantCost: 500},
		{name: "explicit quantity is checked too", market: banexg.MarketLinear, req: strat.EnterReq{Tag: "t", Amount: 0.00001},
			bridge: func(p strat.EntryProbe) strat.EntryVerdict {
				if p.Qty != 0.00001 || p.CostBase != 0 {
					t.Errorf("probe of a quantity request: %+v", p)
				}
				return strat.EntryVerdict{Reason: rule.BelowMinQty.String()}
			}, wantReason: "below_min_qty"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			job, events := sizingJob(t, tc.market)
			jobStateOf(job).BindAccountBridge(&fakeBridge{probe: tc.bridge})
			req := tc.req
			if err := Of(job).SubmitEnter(&req); err != nil {
				t.Fatalf("OpenOrder must not return an error for a typed refusal: %v", err.Short())
			}
			Of(job).Eng().FlushEvents()
			if tc.wantReason == "" {
				if len(*events) != 0 || Of(job).PendingEntryCount() != 1 {
					t.Fatalf("accepted request: events=%v pending=%d", *events, Of(job).PendingEntryCount())
				}
				if req.LegalCost != tc.wantCost {
					t.Fatalf("LegalCost %v, want %v", req.LegalCost, tc.wantCost)
				}
				return
			}
			if Of(job).PendingEntryCount() != 0 {
				t.Fatal("a refused request must not be queued")
			}
			if len(*events) != 1 || (*events)[0].Kind != strat.EvtOrderRejected || (*events)[0].Reject.Reason != tc.wantReason ||
				!(*events)[0].Reject.Enter || (*events)[0].Reject.Tag != "t" || (*events)[0].Reject.Short != tc.req.Short {
				t.Fatalf("events %+v", *events)
			}
			if got := jobStateOf(job).RejectCounts(); !reflect.DeepEqual(got, map[string]int{tc.wantReason: 1}) {
				t.Fatalf("RejectCounts %v", got)
			}
		})
	}
}

func TestOpenOrderStillErrorsOnMalformedRequests(t *testing.T) {
	job, events := sizingJob(t, banexg.MarketLinear)
	if err := Of(job).SubmitEnter(&strat.EnterReq{Tag: "", LegalCost: 100}); err == nil {
		t.Fatal("missing tag is malformed")
	}
	if err := Of(job).SubmitEnter(&strat.EnterReq{Tag: "x", RiskRate: 2}); err == nil {
		t.Fatal("RiskRate > 1 is malformed")
	}
	Of(job).Eng().FlushEvents()
	if len(*events) != 0 || len(jobStateOf(job).RejectCounts()) != 0 {
		t.Fatalf("malformed requests are not rejections: %v %v", *events, jobStateOf(job).RejectCounts())
	}
}

func TestNoGlobalMinimumStake(t *testing.T) {
	// the minimum order is the rule set's business: without an account bridge a small stake is queued
	job, events := sizingJob(t, banexg.MarketLinear)
	if err := Of(job).SubmitEnter(&strat.EnterReq{Tag: "tiny", LegalCost: 0.5}); err != nil {
		t.Fatalf("tiny stake: %v", err.Short())
	}
	Of(job).Eng().FlushEvents()
	if Of(job).PendingEntryCount() != 1 || len(*events) != 0 {
		t.Fatalf("pending=%d events=%v", Of(job).PendingEntryCount(), *events)
	}
}

func TestLeverageAppliesOnlyWhereTheRulesAdjustIt(t *testing.T) {
	perp, _ := sizingJob(t, banexg.MarketLinear)
	spot, _ := sizingJob(t, banexg.MarketSpot)
	if !perp.Facts().Rules().AdjustableLeverage || spot.Facts().Rules().AdjustableLeverage {
		t.Fatalf("rules: perp %+v spot %+v", perp.Facts().Rules(), spot.Facts().Rules())
	}
	reqPerp, reqSpot := &strat.EnterReq{Tag: "t", LegalCost: 500, Leverage: 3}, &strat.EnterReq{Tag: "t", LegalCost: 500, Leverage: 3}
	if err := Of(perp).SubmitEnter(reqPerp); err != nil {
		t.Fatal(err.Short())
	}
	if err := Of(spot).SubmitEnter(reqSpot); err != nil {
		t.Fatal(err.Short())
	}
	if reqPerp.Leverage != 3 || reqSpot.Leverage != 0 {
		t.Fatalf("leverage: perp %v spot %v, want 3 and ignored", reqPerp.Leverage, reqSpot.Leverage)
	}
}

func TestUnitValueCapsTheStakeByVolumeInBaseCurrency(t *testing.T) {
	// 5 bars of volume 0.4: at most 0.4 units; a unit is worth 3000 in the base currency, so the cap is 1200
	// (not 0.4 x the price of 2000)
	cfg := &config.Config{StakeAmount: 100, Leverage: 5, OpenVolRate: 1, Accounts: map[string]*config.AccountConfig{"default": {Leverage: 5}}}
	job, _ := newRiskSizingTestJob(t, banexg.MarketLinear, cfg, 10000, 2000, 0.4)
	fb := &fakeBridge{unit: 3000}
	jobStateOf(job).BindAccountBridge(fb)
	// the stake is the auto-sized one: stake_amount 100 x cost rate 50
	req := &strat.EnterReq{Tag: "t", CostRate: 50}
	if err := Of(job).SubmitEnter(req); err != nil {
		t.Fatal(err.Short())
	}
	if req.LegalCost != 1200 {
		t.Fatalf("capped stake %v, want 1200", req.LegalCost)
	}
}

func TestRulesViewFallsBackToTheInstrumentWithoutARuleSet(t *testing.T) {
	spot, _ := sizingJob(t, banexg.MarketSpot)
	Of(spot).Eng().ResetFacts()
	rs := spot.Facts().Rules()
	if rs.ShortAllowed || rs.AdjustableLeverage {
		t.Fatalf("spot rules %+v", rs)
	}
	var nilJob *strat.StratJob
	if got := nilJob.Facts().Rules(); got.Multiplier != 1 {
		t.Fatalf("nil job rules %+v", got)
	}
}

func TestZeroStakeRoundsToZero(t *testing.T) {
	cfg := &config.Config{Leverage: 5, OpenVolRate: 1, Accounts: map[string]*config.AccountConfig{"default": {Leverage: 5}}}
	job, _ := newRiskSizingTestJob(t, banexg.MarketLinear, cfg, 10000, 2000, 1000)
	var got []*strat.Event
	job.Strat.OnEvent = func(_ *strat.StratJob, e *strat.Event) { got = append(got, e) }
	if err := Of(job).SubmitEnter(&strat.EnterReq{Tag: "t"}); err != nil {
		t.Fatal(err.Short())
	}
	Of(job).Eng().FlushEvents()
	if len(got) != 1 || got[0].Reject.Reason != strat.RejectRoundsToZero || Of(job).PendingEntryCount() != 0 {
		t.Fatalf("events %+v pending %d", got, Of(job).PendingEntryCount())
	}
	if n := jobStateOf(job).RejectCounts()[strat.RejectRoundsToZero]; n != 1 {
		t.Fatalf("counts %v", jobStateOf(job).RejectCounts())
	}
}

// job.Rules() reads the rules of the bar being decided when the catalog has dated rule versions.
func TestJobRulesFollowTheBarTimeOfRuleHistory(t *testing.T) {
	job, _ := sizingJob(t, banexg.MarketLinear)
	cur := job.Ins.Clone()
	cur.Ver = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
	cur.Rules.MinNotional = 100
	old := cur.Clone()
	old.Ver, old.Rules.MinNotional = time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro(), 5
	symbols := Of(job).Eng().EffectiveSymbols()
	if _, err := symbols.SetRuleVersions([]*orm.Instrument{old, cur}, ormCatalog.RuleHistoryPolicy{}); err != nil {
		t.Fatal(err)
	}
	for at, want := range map[time.Time]float64{
		time.Date(2022, 6, 1, 0, 0, 0, 0, time.UTC): 0,   // before the first version: relaxed
		time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC): 5,   // the 2023 version
		time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC): 100, // today's
	} {
		job.Env.TimeStop = at.UnixMilli()
		if got := job.Facts().Rules().MinNotional; got != want {
			t.Errorf("Rules().MinNotional at %s = %v, want %v", at.Format("2006-01-02"), got, want)
		}
	}
}
