package plan

import (
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat/engine"
	"slices"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

func TestInspectExpandsDerivedLegs(t *testing.T) {
	const name = "runtime_plan_derived_fixture"
	strat.RegisterStrategy(name, func(_ *config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{
			Spec: strat.Spec{
				RunTimeFrames: []string{"15m"},
			},
			Handlers: strat.Handlers{
				OnDataSubs: func(job *strat.StratJob) []*series.DataSub {
					sub := job.Feeds().Derive("1h", "zscore(ma(BTC.close-ETH.volume,4),8)")
					sub.WarmupNum = 10
					return []*series.DataSub{sub}
				},
				OnData: func(*strat.StratJob, *strat.DataEvent) {},
			},
		}
	})
	t.Cleanup(func() { engine.UnregisterStrategy(name) })
	req := validRequest(t, name)
	req.InitialSymbols = []string{"ETH/USDT:USDT"}
	req.InputPairsSHA256 = mustInputPairsSHA256(t, req.InitialSymbols)
	out, err := Inspect(req, t.TempDir())
	if err != nil {
		t.Fatalf("Inspect: %v: %+v", err, out)
	}
	var targets []string
	for _, item := range out.Requirements {
		if item.Source == orm.SeriesSourceDerived {
			t.Fatalf("virtual stream in data plan: %+v", item)
		}
		if item.Reason == "derived_leg" {
			if item.Source != orm.SeriesSourceKline || item.Timeframe != "1h" || item.WarmupBars != 24 {
				t.Fatalf("derived leg requirement: %+v", item)
			}
			targets = append(targets, item.TargetSymbol)
		}
	}
	slices.Sort(targets)
	if !slices.Equal(targets, []string{"BTC/USDT:USDT", "ETH/USDT:USDT"}) {
		t.Fatalf("derived leg targets = %v", targets)
	}
}
