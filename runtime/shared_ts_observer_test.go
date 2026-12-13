package runtime

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

type observerRuntimeExchange struct{ banexg.BanExchange }

func (*observerRuntimeExchange) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "observer", MarketType: "linear"}
}

// observerMarkets is the one market of a runtime over the fake "observer" linear venue (label observer_linear).
func observerMarkets() *exgmarket.Markets { return exgmarket.MarketsOf(&observerRuntimeExchange{}) }

func observerConfig() *config.Config {
	return &config.Config{Markets: config.SingleMarket("observer_linear", "observer", banexg.MarketLinear)}
}

// bareMarkets is one market over an adapter that carries only an identity (no market table, no network).
func bareMarkets(id, marketType string) *exgmarket.Markets {
	return exgmarket.MarketsOf(exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: id, MarketType: marketType}}))
}

func TestSharedLegacyTimeframeJobsBothObserveSharedReferenceOnce(t *testing.T) {
	f := newSharedTriggerFixture(t)
	rt, err := f.process.NewRuntime(Options{Mode: core.RunModeBackTest, Config: observerConfig(), Markets: observerMarkets(), AccountOwnerKey: &f.key, SharedExecution: f.opts, SharedOrderBridge: f.bridge})
	if err != nil {
		t.Fatal(err)
	}
	f.rt = rt
	rt.Clock.SetTimeMS(100)
	symbol := &orm.Instrument{ID: 1, Symbol: "BTC", Scope: "observer", Kind: orm.KindPerp}
	if err := f.rt.Symbols.CacheChecked(symbol); err != nil {
		t.Fatal(err)
	}
	calls := map[string]int{}
	source := "shared-reference"
	reference := &series.DataSub{Source: source, Ins: symbol, TimeFrame: "1h", Fields: []string{"custom"}}
	var jobs []*strat.StratJob
	subs := []*series.DataSub{reference}
	for _, tf := range []string{"1m", "5m"} {
		primary := &series.DataSub{Source: source, Ins: symbol, TimeFrame: tf, Fields: []string{"custom"}}
		subs = append(subs, primary)
		job := &strat.StratJob{Account: "default", Ins: symbol, TimeFrame: tf, Strat: &strat.TradeStrat{
			Spec: strat.Spec{
				Name: "legacy",
			},
		}}
		job.Strat.OnDataSubs = func(*strat.StratJob) []*series.DataSub { return []*series.DataSub{primary, reference} }
		job.Strat.OnData = func(j *strat.StratJob, event *strat.DataEvent) {
			if event.Raw("custom") != int64(7) {
				t.Error("shared arbitrary type changed")
			}
			calls[j.TimeFrame]++
		}
		jobs = append(jobs, job)
	}
	if err := f.rt.BindFactorLegacyJobs(jobs, subs); err != nil {
		t.Fatal(err)
	}
	if err := f.rt.feedFactorLegacy(&orm.DataSeries{Source: source, Sid: 1, TimeFrame: "1h", TimeMS: 100, EndMS: 101, Closed: true, Values: map[string]any{"custom": int64(7)}}); err != nil {
		t.Fatal(err)
	}
	if calls["1m"] != 1 || calls["5m"] != 1 {
		t.Fatal("shared reference lost or duplicated own-job callbacks", calls)
	}
	if err := f.rt.feedFactorLegacy(&orm.DataSeries{Source: source, Sid: 1, TimeFrame: "1m", TimeMS: 101, EndMS: 102, Closed: true, Values: map[string]any{"custom": int64(7)}}); err != nil {
		t.Fatal(err)
	}
	if calls["1m"] != 2 || calls["5m"] != 1 {
		t.Fatal("primary data sent to other timeframe", calls)
	}
}
