package runtime

import (
	"context"
	"encoding/json"
	"os"
	"slices"
	"testing"
	"time"

	datalive "github.com/banbox/banbot/data/live"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	faccount "github.com/banbox/banbot/factor/account"
	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/factor/runner"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
)

type outsidePoolFundingSource struct {
	done           chan error
	subscriptions  []*series.DataSub
	subscribeCount int
}

func (*outsidePoolFundingSource) Info() *orm.SeriesInfo {
	return orm.NewSeriesInfo("account_funding", "event", []orm.SeriesField{{Name: "rate", Type: "string"}, {Name: "mark", Type: "string"}, {Name: "account_amount", Type: "string"}, {Name: "settlement_id", Type: "string"}})
}
func (*outsidePoolFundingSource) FetchHistory(context.Context, *series.DataSub, int64, int64) ([]*orm.DataRecord, error) {
	return nil, nil
}
func (s *outsidePoolFundingSource) SubscribeLive(_ context.Context, subs []*series.DataSub, sink datasource.DataSink) error {
	s.subscribeCount++
	s.subscriptions = subs
	for _, sub := range subs {
		if sub.Ins.ID != 1 {
			continue
		}
		row := &orm.DataRecord{Sid: 1, TimeMS: 101, EndMS: 102, Closed: true, Values: map[string]any{"settlement_id": "outside-pool-funding", "mark": "100", "rate": "0.01", "account_amount": "-1"}}
		for i := 0; i < 2; i++ {
			if err := sink.Emit(sub, []*orm.DataRecord{row}); err != nil {
				s.done <- err
				return err
			}
		}
	}
	s.done <- nil
	return nil
}

func TestFactorLiveSourceSubscribesAndSettlesFundingOutsideFactorPool(t *testing.T) {
	f := newSharedTriggerFixture(t)
	f.entry(t, &strat.EnterReq{Tag: "funded", Amount: 1})
	f.rt.Clock.SetTimeMS(104)
	f.rt.Symbols = catalog.NewCatalogForVenue("fixture")
	for _, symbol := range []*orm.Instrument{{ID: 1, Symbol: "BTC", Scope: "fixture", Kind: orm.KindPerp}, {ID: 2, Symbol: "factor-only", Scope: "fixture", Kind: orm.KindPerp}} {
		if err := f.rt.Symbols.CacheChecked(symbol); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile("../factor/runner/example.json")
	if err != nil {
		t.Fatal(err)
	}
	var c runner.Config
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	c.Snapshot.Universe = fcore.Universe{Version: "factor-only", Static: true, Investable: []int32{2}, Reference: []int32{2}, Tradable: []int32{2}, Tracked: []int32{2}, Evaluation: []int32{2}}
	c.Snapshot.SIDMap = map[int32]string{2: "factor-only"}
	c.Prices = runner.PriceStream{Source: "account_funding", TimeFrame: "event", Field: "mark"}
	c.FundingSource = "account_funding"
	c.Snapshot.Schemas[c.FundingSource], c.Snapshot.SourceVersions[c.FundingSource] = "schema-v1", "v1"
	c.Plan, err = fcore.New().Add("close", fcore.Field("account_funding", "mark", "event")).Compile()
	if err != nil {
		t.Fatal(err)
	}
	c.Combo = research.ComboSpec{Method: research.Fixed, Columns: []string{"close"}, Weights: map[string]float64{"close": 1}}
	unit := f.bridge.Instruments["BTC"]
	factorUnit := unit
	factorUnit.ID = "factor-only"
	sink := &faccount.AccountSink{Account: f.rt.SharedExecution(), AccountID: "default", StrategyID: "cs", Currency: "USDT", Instruments: map[int32]ledger.Instrument{2: factorUnit}, FundingInstruments: map[int32]ledger.Instrument{1: unit}, AuthoritativeFunding: true}
	engine, err := runner.NewLive(context.Background(), c, sink, f.rt.Clock.TimeMS, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Stop()
	secondCfg := c
	secondCfg.StrategyID = "second-cs"
	secondEngine, err := runner.NewLive(context.Background(), secondCfg, sink, f.rt.Clock.TimeMS, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer secondEngine.Stop()
	source := &outsidePoolFundingSource{done: make(chan error, 1)}
	if err := f.rt.Catalog.RegisterDataSource(source); err != nil {
		t.Fatal(err)
	}
	mapped := 0
	mapper := func(s *orm.DataSeries, received int64) (fstore.VersionRecord, error) {
		mapped++
		return fstore.VersionRecord{Series: *s, EventTime: s.EndMS, AvailableAt: s.EndMS, IngestedAt: received, Revision: 1, SourceVersion: "v1"}, nil
	}
	_, err = f.rt.SubscribeFactorsLive(datalive.NewLiveSourceProvider(f.rt.Catalog), []*runner.Live{engine, secondEngine}, []runner.Config{c, secondCfg}, []func(*orm.DataSeries, int64) (fstore.VersionRecord, error){mapper, mapper})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-source.done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("funding source did not complete")
	}
	if mapped != 4 || len(source.subscriptions) != 2 || source.subscribeCount != 1 {
		t.Fatalf("outside funding not dispatched: mapped=%d subscriptions=%d", mapped, len(source.subscriptions))
	}
	for _, sub := range source.subscriptions {
		for _, field := range []string{"rate", "mark", "account_amount", "settlement_id"} {
			if !slices.Contains(sub.Fields, field) {
				t.Fatalf("funding field %s missing", field)
			}
		}
	}
	snapshot, err := f.rt.SharedExecution().Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !snapshot.AccountSettledCash.Equal(dnum.NewFromInt(999)) || !snapshot.SyntheticStrategyCash["ts"].Equal(dnum.NewFromInt(999)) {
		t.Fatalf("outside funding missing or duplicated: %+v", snapshot)
	}
}

type hubOwnedFundingApplication struct{ faccount.AccountApplication }

func (hubOwnedFundingApplication) ExecutionOwnsFunding() bool { return true }

func TestHubFactorFundingOwnedByExecutionPreservesExplicitDAGInput(t *testing.T) {
	f := newSharedTriggerFixture(t)
	f.rt.Clock.SetTimeMS(104)
	c := replacementConfig(t, f, "signal", []int32{1}, []int32{1})
	c.Manifest.Costs.FundingPolicy = "required-stream"
	for _, name := range []string{"signal", "price", "funding"} {
		if err := f.rt.Catalog.RegisterDataSource(&replacementSource{name: name}); err != nil {
			t.Fatal(err)
		}
	}
	application := hubOwnedFundingApplication{AccountApplication: f.rt.SharedExecution()}
	sink := &faccount.AccountSink{Application: application, AccountID: c.AccountID, StrategyID: c.StrategyID, Currency: c.Manifest.Currency, Instruments: c.Execution.Instruments, AuthoritativeFunding: true}
	engine, err := runner.NewLive(context.Background(), c, sink, f.rt.Clock.TimeMS, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Stop()
	requests, err := f.rt.factorLiveRequests(engine, c)
	if err != nil {
		t.Fatal(err)
	}
	for _, request := range requests {
		if request.Subscription.Source == "funding" {
			t.Fatal("robot subscribed to implicit private funding")
		}
	}
	c.Plan, err = fcore.New().Add("value", fcore.Field("funding", "mark", "event")).Compile()
	if err != nil {
		t.Fatal(err)
	}
	explicit, err := runner.NewLive(context.Background(), c, sink, f.rt.Clock.TimeMS, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer explicit.Stop()
	requests, err = f.rt.factorLiveRequests(explicit, c)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, request := range requests {
		if request.Subscription.Source == "funding" {
			found = true
			if slices.Contains(request.Subscription.Fields, "account_amount") {
				t.Fatal("explicit public input expanded to private settlement fields")
			}
		}
	}
	if !found {
		t.Fatal("explicit funding DAG input removed")
	}
	before, err := f.rt.SharedExecution().Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	record := fstore.VersionRecord{Series: orm.DataSeries{Source: "funding", TimeFrame: "event", Sid: 1, TimeMS: 101, EndMS: 101, Closed: true, Values: map[string]any{"mark": 100.0, "rate": 0.01, "settlement_id": "owner-only", "account_amount": "-1"}}, EventTime: 101, AvailableAt: 101, IngestedAt: 102, Revision: 1, SourceVersion: "v1"}
	if err := explicit.Observe(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	after, err := f.rt.SharedExecution().Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !after.AccountSettledCash.Equal(before.AccountSettledCash) {
		t.Fatal("robot applied funding settlement twice")
	}
}
