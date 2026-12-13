package live_test

import (
	"context"
	"github.com/banbox/banbot/strat/engine"
	"testing"

	ords "github.com/banbox/banbot/biz/orders"
	datalive "github.com/banbox/banbot/data/live"

	"github.com/banbox/banbot/series"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

func TestTimeSeriesManagedGenerationWarmupFillEnvironmentEndAndJoin(t *testing.T) {
	rt, _, symbols := generationRuntimeFixture(t)
	account := rt.SharedExecution()
	if err := account.CashEvent(ledger.CashEvent{ID: "ts-capital", Kind: ledger.CapitalTransfer, AtMS: rt.Clock.TimeMS(), Postings: []ledger.CashPosting{{Amount: dnum.NewFromInt(-1000)}, {Strategy: "ts", Amount: dnum.NewFromInt(1000)}}}); err != nil {
		t.Fatal(err)
	}
	warm, live := 0, 0
	var entered []*ormo.InOutOrder
	sub := &series.DataSub{Source: "kline", Ins: symbols[1], TimeFrame: "1m", WarmupNum: 2, Fields: []string{"close"}}
	job := &strat.StratJob{Account: "default", Ins: symbols[1], TimeFrame: "1m", Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "legacy",
		},
	}}
	job.Strat.OnDataSubs = func(*strat.StratJob) []*series.DataSub { return []*series.DataSub{sub} }
	// The manager publishes a new immutable view for every state change, so the exit is read from its callback.
	exitTag := ""
	job.Strat.OnOrderChange = func(_ *strat.StratJob, od *ormo.InOutOrder, chg int) {
		if chg == strat.OdChgExit && od.ExitTag != "" {
			exitTag = od.ExitTag
		}
	}
	job.Strat.OnData = func(job *strat.StratJob, event *strat.DataEvent) {
		if event.IsWarmUp {
			warm++
			return
		}
		live++
		if live == 1 {
			if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Amount: 1, Tag: "managed-ts"}); err != nil {
				t.Error(err)
			}
			orders, _, err := ords.ProcessJobOrders(job)
			if err != nil {
				t.Error(err)
			}
			entered = append(entered, orders...)
		}
	}
	if err := rt.BindFactorLegacyJobs([]*strat.StratJob{job}, []*series.DataSub{sub}); err != nil {
		t.Fatal(err)
	}
	harness, provider := datalive.NewFactorLiveGenerationHarness(rt.DataDeps())
	harness.History = func(_ int, symbol *orm.Instrument, tf string, count int) ([]*orm.DataSeries, error) {
		var rows []*orm.DataSeries
		for i := count; i > 0; i-- {
			at := int64(180000 - i*60000)
			rows = append(rows, &orm.DataSeries{Source: "kline", Sid: symbol.ID, Ins: symbol, TimeFrame: tf, TimeMS: at, EndMS: at + 60000, Closed: true, Values: map[string]any{"close": 100.0}})
		}
		return rows, nil
	}
	installation, err := rt.InstallTimeSeriesLive(provider)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { installation.Stop(); _ = installation.Join() }()
	if warm != 2 || live != 0 {
		t.Fatalf("warmup traded or callbacks lost: warm=%d live=%d", warm, live)
	}
	rt.Clock.SetTimeMS(240002)
	row := &orm.DataSeries{Source: "kline", Sid: 1, Ins: symbols[1], TimeFrame: "1m", TimeMS: 180000, EndMS: 240000, Closed: true, Values: map[string]any{"close": 100.0}}
	if err := harness.Emit(0, row); err != nil {
		t.Fatal(err)
	}
	snapshot, err := account.Snapshot(context.Background())
	if err != nil || len(snapshot.Lots) != 1 || snapshot.Lots[0].SignedSteps != 10 || live != 1 {
		t.Fatalf("real TS callback did not reach shared ledger: lots=%+v live=%d err=%v", snapshot.Lots, live, err)
	}
	rt.Clock.SetTimeMS(1_000_000)
	if err := harness.EndEnvironment(0, row); err != nil {
		t.Fatal(err)
	}
	snapshot, err = account.Snapshot(context.Background())
	if err != nil || len(snapshot.Lots) != 0 {
		t.Fatalf("managed feeder environment end left exposure: %+v err=%v", snapshot.Lots, err)
	}
	if len(entered) != 1 || exitTag != core.ExitTagEnvEnd {
		t.Fatalf("environment end exit not projected: %+v exit tag %q", entered, exitTag)
	}
	installation.Stop()
	if err := installation.Join(); err != nil {
		t.Fatal(err)
	}
	if !harness.Stopped(0) {
		t.Fatal("physical generation not stopped/joined")
	}
	if err := harness.Emit(0, row); err == nil || live != 1 {
		t.Fatal("stopped generation delivered a strategy callback")
	}
	if _, ok := biz.GetOdMgr(rt.Trading, "default").(*ords.TSOrderMgr); !ok {
		t.Fatal("managed generation installed legacy sender")
	}
}
