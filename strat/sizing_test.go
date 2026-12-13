package strat

import (
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rule"
	"github.com/banbox/banexg"
)

// fakeBridge is an AccountBridge with scripted answers.
type fakeBridge struct {
	probe  func(EntryProbe) EntryVerdict
	unit   float64
	probes []EntryProbe
	expo   Exposure
}

func (f *fakeBridge) ProbeEntry(p EntryProbe) EntryVerdict {
	f.probes = append(f.probes, p)
	if f.probe != nil {
		return f.probe(p)
	}
	return EntryVerdict{}
}

func (f *fakeBridge) UnitValue(_ string, _ int32, price, _ float64) (float64, bool) {
	if f.unit > 0 {
		return f.unit, true
	}
	return price, true
}

func (f *fakeBridge) Exposure(string, int32) (Exposure, bool) { return f.expo, true }

func sizingJob(t *testing.T, market string) (*StratJob, *[]*Event) {
	t.Helper()
	cfg := &config.Config{StakeAmount: 100, Leverage: 5, OpenVolRate: 1, Accounts: map[string]*config.AccountConfig{"default": {Leverage: 5}}}
	job, _ := newRiskSizingTestJob(t, market, cfg, 10000, 2000, 1000)
	var got []*Event
	job.Strat.OnEvent = func(_ *StratJob, e *Event) { got = append(got, e) }
	return job, &got
}

func TestOpenOrderSizingChecksAndTypedRejections(t *testing.T) {
	cases := []struct {
		name       string
		market     string
		req        EnterReq
		bridge     func(EntryProbe) EntryVerdict
		wantReason string // "" = accepted and queued
		wantCost   float64
	}{
		{name: "accepted in base currency", market: banexg.MarketLinear, req: EnterReq{Tag: "t", LegalCost: 500}, wantCost: 500},
		{name: "rules refuse below one lot", market: banexg.MarketLinear, req: EnterReq{Tag: "t", LegalCost: 3},
			bridge: func(EntryProbe) EntryVerdict { return EntryVerdict{Reason: rule.BelowLot.String()} }, wantReason: "below_lot", wantCost: 3},
		{name: "rules refuse below the minimum notional", market: banexg.MarketLinear, req: EnterReq{Tag: "t", LegalCost: 3},
			bridge: func(EntryProbe) EntryVerdict { return EntryVerdict{Reason: rule.BelowMinNotional.String()} }, wantReason: "below_min_notional", wantCost: 3},
		{name: "fx unavailable", market: banexg.MarketLinear, req: EnterReq{Tag: "t", LegalCost: 500},
			bridge: func(EntryProbe) EntryVerdict { return EntryVerdict{Reason: RejectFXUnavailable} }, wantReason: "fx_unavailable", wantCost: 500},
		{name: "spot cannot be sold short", market: banexg.MarketSpot, req: EnterReq{Tag: "t", Short: true, LegalCost: 500}, wantReason: "no_short", wantCost: 500},
		{name: "contract may be sold short", market: banexg.MarketLinear, req: EnterReq{Tag: "t", Short: true, LegalCost: 500}, wantCost: 500},
		{name: "explicit quantity is checked too", market: banexg.MarketLinear, req: EnterReq{Tag: "t", Amount: 0.00001},
			bridge: func(p EntryProbe) EntryVerdict {
				if p.Qty != 0.00001 || p.CostBase != 0 {
					t.Errorf("probe of a quantity request: %+v", p)
				}
				return EntryVerdict{Reason: rule.BelowMinQty.String()}
			}, wantReason: "below_min_qty"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			job, events := sizingJob(t, tc.market)
			job.jobState().BindAccountBridge(&fakeBridge{probe: tc.bridge})
			req := tc.req
			if err := job.OpenOrder(&req); err != nil {
				t.Fatalf("OpenOrder must not return an error for a typed refusal: %v", err.Short())
			}
			job.flushEvents()
			if tc.wantReason == "" {
				if len(*events) != 0 || job.Eng().PendingEntryCount() != 1 {
					t.Fatalf("accepted request: events=%v pending=%d", *events, job.Eng().PendingEntryCount())
				}
				if req.LegalCost != tc.wantCost {
					t.Fatalf("LegalCost %v, want %v", req.LegalCost, tc.wantCost)
				}
				return
			}
			if job.Eng().PendingEntryCount() != 0 {
				t.Fatal("a refused request must not be queued")
			}
			if len(*events) != 1 || (*events)[0].Kind != EvtOrderRejected || (*events)[0].Reject.Reason != tc.wantReason ||
				!(*events)[0].Reject.Enter || (*events)[0].Reject.Tag != "t" || (*events)[0].Reject.Short != tc.req.Short {
				t.Fatalf("events %+v", *events)
			}
			if got := job.jobState().RejectCounts(); !reflect.DeepEqual(got, map[string]int{tc.wantReason: 1}) {
				t.Fatalf("RejectCounts %v", got)
			}
		})
	}
}

func TestOpenOrderStillErrorsOnMalformedRequests(t *testing.T) {
	job, events := sizingJob(t, banexg.MarketLinear)
	if err := job.OpenOrder(&EnterReq{Tag: "", LegalCost: 100}); err == nil {
		t.Fatal("missing tag is malformed")
	}
	if err := job.OpenOrder(&EnterReq{Tag: "x", RiskRate: 2}); err == nil {
		t.Fatal("RiskRate > 1 is malformed")
	}
	job.flushEvents()
	if len(*events) != 0 || len(job.jobState().RejectCounts()) != 0 {
		t.Fatalf("malformed requests are not rejections: %v %v", *events, job.jobState().RejectCounts())
	}
}

func TestNoGlobalMinimumStake(t *testing.T) {
	// the minimum order is the rule set's business: without an account bridge a small stake is queued
	job, events := sizingJob(t, banexg.MarketLinear)
	if err := job.OpenOrder(&EnterReq{Tag: "tiny", LegalCost: 0.5}); err != nil {
		t.Fatalf("tiny stake: %v", err.Short())
	}
	job.flushEvents()
	if job.Eng().PendingEntryCount() != 1 || len(*events) != 0 {
		t.Fatalf("pending=%d events=%v", job.Eng().PendingEntryCount(), *events)
	}
}

func TestLeverageAppliesOnlyWhereTheRulesAdjustIt(t *testing.T) {
	perp, _ := sizingJob(t, banexg.MarketLinear)
	spot, _ := sizingJob(t, banexg.MarketSpot)
	if !perp.Rules().AdjustableLeverage || spot.Rules().AdjustableLeverage {
		t.Fatalf("rules: perp %+v spot %+v", perp.Rules(), spot.Rules())
	}
	reqPerp, reqSpot := &EnterReq{Tag: "t", LegalCost: 500, Leverage: 3}, &EnterReq{Tag: "t", LegalCost: 500, Leverage: 3}
	if err := perp.OpenOrder(reqPerp); err != nil {
		t.Fatal(err.Short())
	}
	if err := spot.OpenOrder(reqSpot); err != nil {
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
	job.jobState().BindAccountBridge(fb)
	// the stake is the auto-sized one: stake_amount 100 x cost rate 50
	req := &EnterReq{Tag: "t", CostRate: 50}
	if err := job.OpenOrder(req); err != nil {
		t.Fatal(err.Short())
	}
	if req.LegalCost != 1200 {
		t.Fatalf("capped stake %v, want 1200", req.LegalCost)
	}
}

func TestRulesViewFallsBackToTheInstrumentWithoutARuleSet(t *testing.T) {
	spot, _ := sizingJob(t, banexg.MarketSpot)
	spot.facts = jobFacts{}
	rs := spot.Rules()
	if rs.ShortAllowed || rs.AdjustableLeverage {
		t.Fatalf("spot rules %+v", rs)
	}
	var nilJob *StratJob
	if got := nilJob.Rules(); got.Multiplier != 1 {
		t.Fatalf("nil job rules %+v", got)
	}
}

func TestZeroStakeRoundsToZero(t *testing.T) {
	cfg := &config.Config{Leverage: 5, OpenVolRate: 1, Accounts: map[string]*config.AccountConfig{"default": {Leverage: 5}}}
	job, _ := newRiskSizingTestJob(t, banexg.MarketLinear, cfg, 10000, 2000, 1000)
	var got []*Event
	job.Strat.OnEvent = func(_ *StratJob, e *Event) { got = append(got, e) }
	if err := job.OpenOrder(&EnterReq{Tag: "t"}); err != nil {
		t.Fatal(err.Short())
	}
	job.flushEvents()
	if len(got) != 1 || got[0].Reject.Reason != RejectRoundsToZero || job.Eng().PendingEntryCount() != 0 {
		t.Fatalf("events %+v pending %d", got, job.Eng().PendingEntryCount())
	}
	if n := job.jobState().RejectCounts()[RejectRoundsToZero]; n != 1 {
		t.Fatalf("counts %v", job.jobState().RejectCounts())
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
	symbols := job.effectiveSymbols()
	if _, err := symbols.SetRuleVersions([]*orm.Instrument{old, cur}, catalog.RuleHistoryPolicy{}); err != nil {
		t.Fatal(err)
	}
	for at, want := range map[time.Time]float64{
		time.Date(2022, 6, 1, 0, 0, 0, 0, time.UTC): 0,   // before the first version: relaxed
		time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC): 5,   // the 2023 version
		time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC): 100, // today's
	} {
		job.Env.TimeStop = at.UnixMilli()
		if got := job.Rules().MinNotional; got != want {
			t.Errorf("Rules().MinNotional at %s = %v, want %v", at.Format("2006-01-02"), got, want)
		}
	}
}
