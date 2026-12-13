package data

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	ormSeries "github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

type stubSeriesSource struct {
	info           *orm.SeriesInfo
	version        string
	fetchCount     int
	subscribeCount int
	rows           []*orm.DataRecord
	subscribedSubs [][]*series.DataSub
	subscribeErr   error
	fetchErr       error
}

func newStubRegistrySource(name string) *stubSeriesSource {
	return &stubSeriesSource{
		info: &orm.SeriesInfo{
			Name:      name,
			TimeFrame: "1d",
			Binding: orm.SeriesBinding{
				Table:      name,
				TimeColumn: "ts",
				EndColumn:  "end_ms",
				SIDColumn:  "sid",
				Fields: []orm.SeriesField{
					{Name: "value", Type: "float", Role: "value"},
				},
			},
		},
	}
}

func registeredDataSourceNamesForTest() []string {
	sourceDefinitions.mu.RLock()
	defer sourceDefinitions.mu.RUnlock()
	names := make([]string, 0, len(sourceDefinitions.factories))
	for name := range sourceDefinitions.factories {
		names = append(names, name)
	}
	return names
}

// resetDataSourcesForTest empties the static definition table for the test and
// returns a fresh runtime catalog.
func resetDataSourcesForTest(t *testing.T) *DataSourceCatalog {
	t.Helper()
	sourceDefinitions.mu.Lock()
	old := sourceDefinitions.factories
	sourceDefinitions.factories = make(map[string]DataSourceFactory)
	sourceDefinitions.mu.Unlock()
	t.Cleanup(func() {
		sourceDefinitions.mu.Lock()
		sourceDefinitions.factories = old
		sourceDefinitions.mu.Unlock()
	})
	return NewDataSourceCatalog()
}

func (s *stubSeriesSource) Info() *orm.SeriesInfo {
	return s.info
}

func (s *stubSeriesSource) Version() string {
	return s.version
}

func (s *stubSeriesSource) FetchHistory(ctx context.Context, sub *series.DataSub, startMS, endMS int64) ([]*orm.DataRecord, error) {
	s.fetchCount++
	if s.fetchErr != nil {
		return nil, s.fetchErr
	}
	return append([]*orm.DataRecord(nil), s.rows...), nil
}

func (s *stubSeriesSource) SubscribeLive(ctx context.Context, subs []*series.DataSub, sink DataSink) error {
	s.subscribeCount++
	cp := make([]*series.DataSub, 0, len(subs))
	for _, sub := range subs {
		if sub == nil {
			cp = append(cp, nil)
			continue
		}
		dup := *sub
		cp = append(cp, &dup)
	}
	s.subscribedSubs = append(s.subscribedSubs, cp)
	return s.subscribeErr
}

type stubDataSink struct{}

type stubSeriesRepo struct {
	ensureTableCalls int
	insertCalls      int
	deleteCalls      int
	updateCalls      int
	missingCalls     int
	queryRows        []*orm.DataRecord
	missing          []orm.MSRange
	coverage         map[string][]orm.MSRange
	coverageRows     []*orm.DataRecord
	coverageStart    int64
	coverageEnd      int64
	ensureTableErr   *errs.Error
	insertErr        *errs.Error
	queryErr         *errs.Error
	deleteErr        *errs.Error
	updateErr        *errs.Error
}

func (s *stubSeriesRepo) EnsureSeriesTable(ctx context.Context, info *orm.SeriesInfo) *errs.Error {
	s.ensureTableCalls++
	return s.ensureTableErr
}

func (s *stubSeriesRepo) InsertSeriesBatch(ctx context.Context, info *orm.SeriesInfo, rows []*orm.DataRecord) *errs.Error {
	s.insertCalls++
	return s.insertErr
}

func (s *stubSeriesRepo) QuerySeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, limit int) ([]*orm.DataRecord, *errs.Error) {
	if s.queryErr != nil {
		return nil, s.queryErr
	}
	var out []*orm.DataRecord
	for _, row := range s.queryRows {
		if row == nil || row.TimeMS < startMS || row.TimeMS >= endMS {
			continue
		}
		out = append(out, row)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (s *stubSeriesRepo) DeleteSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	s.deleteCalls++
	return s.deleteErr
}

func (s *stubSeriesRepo) MissingSeriesRanges(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) ([]orm.MSRange, *errs.Error) {
	s.missingCalls++
	if s.queryErr != nil {
		return nil, s.queryErr
	}
	if s.missing != nil {
		return append([]orm.MSRange(nil), s.missing...), nil
	}
	missing := []orm.MSRange{{Start: startMS, Stop: endMS}}
	for _, covered := range s.coverage[fmt.Sprintf("%s:%d", info.Name, sid)] {
		var remaining []orm.MSRange
		for _, item := range missing {
			if covered.Stop <= item.Start || covered.Start >= item.Stop {
				remaining = append(remaining, item)
				continue
			}
			if item.Start < covered.Start {
				remaining = append(remaining, orm.MSRange{Start: item.Start, Stop: covered.Start})
			}
			if covered.Stop < item.Stop {
				remaining = append(remaining, orm.MSRange{Start: covered.Stop, Stop: item.Stop})
			}
		}
		missing = remaining
	}
	return missing, nil
}

func (s *stubSeriesRepo) UpdateSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	s.updateCalls++
	return s.updateErr
}

func (s *stubSeriesRepo) UpdateSeriesCoverage(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, rows []*orm.DataRecord) *errs.Error {
	s.updateCalls++
	s.coverageStart = startMS
	s.coverageEnd = endMS
	s.coverageRows = append([]*orm.DataRecord(nil), rows...)
	if s.updateErr == nil {
		if s.coverage == nil {
			s.coverage = make(map[string][]orm.MSRange)
		}
		key := fmt.Sprintf("%s:%d", info.Name, sid)
		s.coverage[key] = append(s.coverage[key], orm.MSRange{Start: startMS, Stop: endMS})
	}
	return s.updateErr
}

func (s *stubSeriesRepo) GetSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32) (int64, int64, *errs.Error) {
	return 0, 0, nil
}

func (s stubDataSink) Emit(sub *series.DataSub, rows []*orm.DataRecord) error {
	return nil
}

func TestRegisterDataSourceRejectsDuplicates(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	src := newStubRegistrySource("macro_dup_test")
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatalf("RegisterDataSource failed: %v", err)
	}
	if err := catalog.RegisterDataSource(src); err == nil {
		t.Fatalf("expected duplicate data source registration to fail")
	}
	status := catalog.ListDataSourceStatus()
	if len(status) != 1 || status[0].DuplicateRegistrations != 1 {
		t.Fatalf("expected duplicate registration to be visible, got %+v", status)
	}
}

func TestRegisterDataSourceRejectsNil(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	if err := catalog.RegisterDataSource(nil); err == nil {
		t.Fatalf("expected nil data source registration to fail")
	}
}

func TestRuntimeCatalogFromRegisteredSourcesUsesFreshFactoryProviders(t *testing.T) {
	resetDataSourcesForTest(t)
	created := make([]*stubSeriesSource, 0, 3)
	if err := RegisterDataSourceFactory("runtime_factory_test", func() DataSource {
		src := newStubRegistrySource("runtime_factory_test")
		created = append(created, src)
		return src
	}); err != nil {
		t.Fatalf("register runtime factory: %v", err)
	}
	first, err := RuntimeCatalogFromRegisteredSources()
	if err != nil {
		t.Fatalf("first runtime catalog: %v", err)
	}
	second, err := RuntimeCatalogFromRegisteredSources()
	if err != nil {
		t.Fatalf("second runtime catalog: %v", err)
	}
	firstSource := first.GetDataSource("runtime_factory_test").(*stubSeriesSource)
	secondSource := second.GetDataSource("runtime_factory_test").(*stubSeriesSource)
	if firstSource == secondSource || firstSource == created[0] || secondSource == created[0] {
		t.Fatalf("runtime catalogs reused a mutable provider: first=%p second=%p registered=%p", firstSource, secondSource, created[0])
	}
	firstSource.subscribeCount++
	if secondSource.subscribeCount != 0 {
		t.Fatalf("runtime provider state leaked: second subscriptions=%d", secondSource.subscribeCount)
	}
}

func TestRegisterDataSourceFactoryRejectsInvalidDefinitions(t *testing.T) {
	resetDataSourcesForTest(t)
	const name = "runtime_definition_test"
	factory := func() DataSource { return newStubRegistrySource(name) }
	if err := RegisterDataSourceFactory("", factory); err == nil {
		t.Fatal("expected empty definition name to be rejected")
	}
	if err := RegisterDataSourceFactory(name, nil); err == nil {
		t.Fatal("expected nil factory to be rejected")
	}
	if err := RegisterDataSourceFactory("other_name", factory); err == nil {
		t.Fatal("expected a factory returning a differently named source to be rejected")
	}
	if err := RegisterDataSourceFactory(name, factory); err != nil {
		t.Fatalf("register definition: %v", err)
	}
	if err := RegisterDataSourceFactory(name, factory); err == nil || !strings.Contains(err.Error(), "already registered") {
		t.Fatalf("duplicate definition error = %v", err)
	}
	catalog, err := RuntimeCatalogFromRegisteredSources()
	if err != nil {
		t.Fatalf("runtime catalog: %v", err)
	}
	if got := catalog.ListDataSources(); len(got) != 1 || got[0] != name {
		t.Fatalf("runtime catalog sources = %v", got)
	}
}

func TestDataSourceCatalogRejectsNilReceiver(t *testing.T) {
	var catalog *DataSourceCatalog
	if err := catalog.RegisterDataSource(nil); err == nil || !strings.Contains(err.Error(), "catalog") {
		t.Fatalf("nil catalog error = %v, want an explicit catalog error", err)
	}
}

func TestRegisterDataSourceRejectsInvalidInfo(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	src := &stubSeriesSource{info: &orm.SeriesInfo{
		Name:      "macro_invalid_test",
		TimeFrame: "1d",
		Binding: orm.SeriesBinding{
			Table:      "macro_invalid_test",
			TimeColumn: "ts",
			EndColumn:  "end_ms",
			Fields:     []orm.SeriesField{{Name: "value", Type: "unknown"}},
		},
	}}
	if err := catalog.RegisterDataSource(src); err == nil {
		t.Fatalf("expected invalid data source registration to fail")
	}
}

func TestGetAndListDataSources(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	alpha := newStubRegistrySource("macro_alpha_test")
	beta := newStubRegistrySource("macro_beta_test")
	if err := catalog.RegisterDataSource(beta); err != nil {
		t.Fatalf("RegisterDataSource beta failed: %v", err)
	}
	if err := catalog.RegisterDataSource(alpha); err != nil {
		t.Fatalf("RegisterDataSource alpha failed: %v", err)
	}
	if got := catalog.GetDataSource(alpha.info.Name); got != alpha {
		t.Fatalf("expected GetDataSource to return the registered source instance, got %+v", got)
	}
	if got := catalog.GetDataSource("missing_source"); got != nil {
		t.Fatalf("expected missing source lookup to return nil, got %+v", got)
	}
	gotNames := catalog.ListDataSources()
	wantNames := []string{alpha.info.Name, beta.info.Name}
	if len(gotNames) != len(wantNames) {
		t.Fatalf("expected %d source names, got %d (%v)", len(wantNames), len(gotNames), gotNames)
	}
	for i, want := range wantNames {
		if gotNames[i] != want {
			t.Fatalf("expected sorted source names %v, got %v", wantNames, gotNames)
		}
	}
	status := catalog.ListDataSourceStatus()
	if len(status) != 2 || status[0].Name != alpha.info.Name || status[1].Name != beta.info.Name {
		t.Fatalf("expected sorted source status, got %+v", status)
	}
	if status[0].Health != "registered" || status[0].TimeFrame != "1d" || status[0].Table != alpha.info.Binding.Table {
		t.Fatalf("unexpected registered source status: %+v", status[0])
	}
}

func TestRegisterDataSourceStatusIncludesGovernanceMetadata(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	src := newStubRegistrySource("macro_status_metadata_test")
	src.version = "v1-test"
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatalf("RegisterDataSource failed: %v", err)
	}

	status := catalog.ListDataSourceStatus()
	if len(status) != 1 {
		t.Fatalf("expected one status item, got %+v", status)
	}
	got := status[0]
	if got.Health != "registered" || got.Version != "v1-test" || got.RegisteredAtMS == 0 || got.RegisterSource == "" {
		t.Fatalf("expected registration governance metadata, got %+v", got)
	}
	if !strings.Contains(got.RegisterSource, "series_source_test.go") {
		t.Fatalf("expected register source to point at caller, got %q", got.RegisterSource)
	}
	if got.LastBackfill.State != "idle" || got.Subscription.State != "idle" {
		t.Fatalf("expected idle runtime states, got %+v", got)
	}
}

func TestRegisterDataSourceDoesNotSubscribeLive(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	src := newStubRegistrySource("macro_definition_only_test")
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatalf("RegisterDataSource failed: %v", err)
	}
	if src.subscribeCount != 0 {
		t.Fatalf("expected RegisterDataSource to be definition-only and not call SubscribeLive, got %d subscribe calls", src.subscribeCount)
	}
}

func TestActivateDataSourcesGroupsSelectedSubsBySource(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	alpha := newStubRegistrySource("macro_activation_alpha_test")
	beta := newStubRegistrySource("macro_activation_beta_test")
	if err := catalog.RegisterDataSource(alpha); err != nil {
		t.Fatalf("RegisterDataSource alpha failed: %v", err)
	}
	if err := catalog.RegisterDataSource(beta); err != nil {
		t.Fatalf("RegisterDataSource beta failed: %v", err)
	}
	subs := []*series.DataSub{
		{Source: alpha.info.Name, Ins: &orm.Instrument{ID: 101}, TimeFrame: alpha.info.TimeFrame, WarmupNum: 1},
		{Source: beta.info.Name, Ins: &orm.Instrument{ID: 202}, TimeFrame: beta.info.TimeFrame},
		{Source: alpha.info.Name, Ins: &orm.Instrument{ID: 101}, TimeFrame: alpha.info.TimeFrame, WarmupNum: 7},
		{Source: alpha.info.Name, Ins: &orm.Instrument{ID: 303}, TimeFrame: alpha.info.TimeFrame},
	}
	activated, err := catalog.ActivateDataSources(context.Background(), subs, stubDataSink{})
	if err != nil {
		t.Fatalf("ActivateDataSources failed: %v", err)
	}
	if len(activated) != 3 {
		t.Fatalf("expected 3 activated unique subs, got %+v", activated)
	}
	if alpha.subscribeCount != 1 {
		t.Fatalf("expected alpha SubscribeLive once, got %d", alpha.subscribeCount)
	}
	if beta.subscribeCount != 1 {
		t.Fatalf("expected beta SubscribeLive once, got %d", beta.subscribeCount)
	}
	if len(alpha.subscribedSubs) != 1 || len(alpha.subscribedSubs[0]) != 2 {
		t.Fatalf("expected alpha activation group of 2 subs, got %+v", alpha.subscribedSubs)
	}
	if len(beta.subscribedSubs) != 1 || len(beta.subscribedSubs[0]) != 1 {
		t.Fatalf("expected beta activation group of 1 sub, got %+v", beta.subscribedSubs)
	}
	if alpha.subscribedSubs[0][0].Ins.ID != 101 || alpha.subscribedSubs[0][1].Ins.ID != 303 {
		t.Fatalf("expected alpha grouped ids [101 303], got %+v", alpha.subscribedSubs[0])
	}
	if alpha.subscribedSubs[0][0].WarmupNum != 7 {
		t.Fatalf("expected duplicate activation sub to preserve max warmup, got %+v", alpha.subscribedSubs[0][0])
	}
	if beta.subscribedSubs[0][0].Ins.ID != 202 {
		t.Fatalf("expected beta grouped id 202, got %+v", beta.subscribedSubs[0][0])
	}
	if catalog.GetDataSource(alpha.info.Name) != alpha || catalog.GetDataSource(beta.info.Name) != beta {
		t.Fatalf("expected activation to reuse registered sources without mutating registry")
	}
}

func TestActivateDataSourcesFailsForUnknownSource(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	if _, err := catalog.ActivateDataSources(context.Background(), []*series.DataSub{{
		Source:    "missing_source_activation_test",
		Ins:       &orm.Instrument{ID: 101},
		TimeFrame: "1d",
	}}, stubDataSink{}); err == nil {
		t.Fatalf("expected ActivateDataSources to fail for an unknown source")
	}
}

func TestActivateDataSourcesRecordsSubscriptionFailure(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	src := newStubRegistrySource("macro_subscribe_fail_test")
	src.subscribeErr = fmt.Errorf("subscribe failed")
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatalf("RegisterDataSource failed: %v", err)
	}

	_, err := catalog.ActivateDataSources(context.Background(), []*series.DataSub{{
		Source:    src.info.Name,
		Ins:       &orm.Instrument{ID: 101},
		TimeFrame: src.info.TimeFrame,
	}}, stubDataSink{})
	if err == nil {
		t.Fatalf("expected subscription failure")
	}
	status := catalog.ListDataSourceStatus()
	if len(status) != 1 || status[0].Health != "error" || status[0].Subscription.State != "error" || !strings.Contains(status[0].Subscription.Error, "subscribe failed") {
		t.Fatalf("expected subscription error status, got %+v", status)
	}
}

func TestActivateDataSourcesRequiresSink(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	alpha := newStubRegistrySource("macro_activation_sink_test")
	if err := catalog.RegisterDataSource(alpha); err != nil {
		t.Fatalf("RegisterDataSource alpha failed: %v", err)
	}
	if _, err := catalog.ActivateDataSources(context.Background(), []*series.DataSub{{
		Source:    alpha.info.Name,
		Ins:       &orm.Instrument{ID: 101},
		TimeFrame: alpha.info.TimeFrame,
	}}, nil); err == nil {
		t.Fatalf("expected ActivateDataSources to require a sink")
	}
}

func TestDataSourceCatalogIsolatesRuntimeLookupActivationAndHistory(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	const sourceName = "macro_catalog_isolation_test"
	const sid int32 = 707
	newSource := func(field string) *stubSeriesSource {
		src := newStubRegistrySource(sourceName)
		src.info.Binding.Fields = []orm.SeriesField{{Name: field, Type: "float", Role: "value"}}
		return src
	}
	catalogA := NewDataSourceCatalog()
	catalogB := NewDataSourceCatalog()
	sourceA := newSource("runtime_a")
	sourceB := newSource("runtime_b")
	if err := catalogA.RegisterDataSource(sourceA); err != nil {
		t.Fatalf("register catalog A source: %v", err)
	}
	if err := catalogB.RegisterDataSource(sourceB); err != nil {
		t.Fatalf("register catalog B source: %v", err)
	}
	global := newSource("legacy_global")
	if err := catalog.RegisterDataSource(global); err != nil {
		t.Fatalf("register legacy source: %v", err)
	}

	job := func(field string) *strat.StratJob {
		exs := &orm.Instrument{ID: sid, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
		return &strat.StratJob{
			Ins: exs,
			Strat: &strat.TradeStrat{
				Handlers: strat.Handlers{
					OnDataSubs: func(*strat.StratJob) []*series.DataSub {
						return []*series.DataSub{{Source: sourceName, Ins: exs, TimeFrame: "1d", Fields: []string{field}}}
					},
				},
			},
		}
	}

	runtimeA := NewSeriesRuntimeWithCatalog(catalogA, stubDataSink{})
	runtimeB := NewSeriesRuntimeWithCatalog(catalogB, stubDataSink{})
	runtimeA.Repo = &stubSeriesRepo{}
	runtimeB.Repo = &stubSeriesRepo{}
	planA, err := runtimeA.Plan(strat.DataJobs([]*strat.StratJob{job("runtime_a")}), 100, 200)
	if err != nil {
		t.Fatalf("plan catalog A: %v", err)
	}
	planB, err := runtimeB.Plan(strat.DataJobs([]*strat.StratJob{job("runtime_b")}), 100, 200)
	if err != nil {
		t.Fatalf("plan catalog B: %v", err)
	}
	if len(planA.Subs) != 1 || !slices.Contains(planA.Subs[0].Fields, "runtime_a") || slices.Contains(planA.Subs[0].Fields, "runtime_b") {
		t.Fatalf("catalog A planned fields leaked: %+v", planA.Subs)
	}
	if len(planB.Subs) != 1 || !slices.Contains(planB.Subs[0].Fields, "runtime_b") || slices.Contains(planB.Subs[0].Fields, "runtime_a") {
		t.Fatalf("catalog B planned fields leaked: %+v", planB.Subs)
	}
	if err := runtimeA.Ensure(context.Background(), planA); err != nil {
		t.Fatalf("ensure catalog A: %v", err)
	}
	if err := runtimeB.Ensure(context.Background(), planB); err != nil {
		t.Fatalf("ensure catalog B: %v", err)
	}
	if sourceA.fetchCount != 1 || sourceB.fetchCount != 1 || global.fetchCount != 0 {
		t.Fatalf("history lookup crossed catalogs: fetch A=%d B=%d global=%d", sourceA.fetchCount, sourceB.fetchCount, global.fetchCount)
	}
	if err := runtimeA.ActivateNew(context.Background(), planA.Subs); err != nil {
		t.Fatalf("activate catalog A: %v", err)
	}
	if err := runtimeB.ActivateNew(context.Background(), planB.Subs); err != nil {
		t.Fatalf("activate catalog B: %v", err)
	}
	if sourceA.subscribeCount != 1 || sourceB.subscribeCount != 1 || global.subscribeCount != 0 {
		t.Fatalf("activation crossed catalogs: subscribe A=%d B=%d global=%d", sourceA.subscribeCount, sourceB.subscribeCount, global.subscribeCount)
	}

	clockA := btime.NewClockState(true, nil)
	clockA.SetTimeMS(100)
	configSnapshot := config.NewSnapshot(&config.Config{TimeRange: &config.TimeTuple{StartMS: 100, EndMS: 200}})
	providerA, providerErr := NewHistProvider(&RuntimeDeps{
		Env: &rtenv.Env{Clock: clockA, Config: configSnapshot},

		Catalog: catalogA, Strategies: strat.NewState(),
	}, nil, nil, nil, false, nil)
	if providerErr != nil {
		t.Fatal(providerErr)
	}
	providerA.seriesRepo = &stubSeriesRepo{}
	if err := providerA.SetSeriesSubs(planA.Subs); err != nil {
		t.Fatalf("historical provider catalog A: %v", err)
	}
	feeder := providerA.series[series.DataSubKey(sourceName, sid, "1d")]
	if feeder == nil {
		t.Fatalf("provider A did not create a series feeder")
	}
	projectedFields := make([]string, 0, len(feeder.info.Binding.Fields))
	for _, field := range feeder.info.Binding.Fields {
		projectedFields = append(projectedFields, field.Name)
	}
	if !slices.Contains(projectedFields, "runtime_a") || slices.Contains(projectedFields, "runtime_b") {
		t.Fatalf("provider A projected fields=%v", projectedFields)
	}

	noCatalogRuntime := NewSeriesRuntimeWithCatalog(nil, stubDataSink{})
	if err := noCatalogRuntime.ActivateNew(context.Background(), planA.Subs); err == nil {
		t.Fatalf("explicit runtime without catalog unexpectedly used legacy source")
	}
	if global.subscribeCount != 0 {
		t.Fatalf("explicit runtime without catalog subscribed through legacy catalog: %d", global.subscribeCount)
	}
}

func TestSeriesRuntimeSyncLiveEnsuresThenActivatesNewSubs(t *testing.T) {
	job := &strat.StratJob{
		Ins: &orm.Instrument{ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: "macro", Ins: s.Ins, TimeFrame: "1d", WarmupNum: 2}}
				},
			},
		},
	}
	steps := make([]string, 0, 3)
	rt := NewSeriesRuntimeWithCatalog(NewDataSourceCatalog(), stubDataSink{})
	rt.EnsureFunc = func(ctx context.Context, plan *SeriesPlan) *errs.Error {
		steps = append(steps, fmt.Sprintf("ensure:%d:%d", plan.StartMS, plan.EndMS))
		return nil
	}
	rt.ActivateFn = func(ctx context.Context, subs []*series.DataSub, sink DataSink) ([]*series.DataSub, error) {
		steps = append(steps, fmt.Sprintf("activate:%d", len(subs)))
		if sink == nil {
			t.Fatalf("expected runtime sink")
		}
		return subs, nil
	}

	plan, err := rt.SyncLive(context.Background(), strat.DataJobs([]*strat.StratJob{job}), 200_000_000)
	if err != nil {
		t.Fatalf("SyncLive failed: %v", err)
	}
	if plan.StartMS != 27_200_000 || plan.EndMS != 200_000_000 {
		t.Fatalf("unexpected live plan range: %+v", plan)
	}
	want := []string{"ensure:27200000:200000000", "activate:1"}
	if strings.Join(steps, ",") != strings.Join(want, ",") {
		t.Fatalf("unexpected runtime steps want=%v got=%v", want, steps)
	}

	steps = steps[:0]
	if _, err := rt.SyncLive(context.Background(), strat.DataJobs([]*strat.StratJob{job}), 200_000_000); err != nil {
		t.Fatalf("second SyncLive failed: %v", err)
	}
	want = []string{"ensure:27200000:200000000"}
	if strings.Join(steps, ",") != strings.Join(want, ",") {
		t.Fatalf("expected already-active sub to skip activation, got %v", steps)
	}
}

func TestSeriesRuntimePartialActivationKeepsFailedSubsRetryable(t *testing.T) {
	subs := []*series.DataSub{
		{Source: "alpha", Ins: &orm.Instrument{ID: 9}, TimeFrame: "1d"},
		{Source: "beta", Ins: &orm.Instrument{ID: 9}, TimeFrame: "1d"},
	}
	rt := NewSeriesRuntimeWithCatalog(NewDataSourceCatalog(), stubDataSink{})
	rt.ActivateFn = func(ctx context.Context, subs []*series.DataSub, sink DataSink) ([]*series.DataSub, error) {
		return subs[:1], fmt.Errorf("activate data source \"beta\": bad source")
	}

	err := rt.ActivateNew(context.Background(), subs)
	if err == nil || !strings.Contains(err.Error(), "phase=activate") {
		t.Fatalf("expected activate phase error, got %v", err)
	}
	if !rt.Active(series.DataSubKey("alpha", 9, "1d")) {
		t.Fatalf("expected successful alpha activation to be remembered")
	}
	if rt.Active(series.DataSubKey("beta", 9, "1d")) {
		t.Fatalf("expected failed beta activation to remain retryable")
	}
}

func TestSeriesRuntimeReactivatesExpandedFields(t *testing.T) {
	rt := NewSeriesRuntimeWithCatalog(NewDataSourceCatalog(), stubDataSink{})
	var calls [][]string
	rt.ActivateFn = func(ctx context.Context, subs []*series.DataSub, sink DataSink) ([]*series.DataSub, error) {
		calls = append(calls, append([]string(nil), subs[0].Fields...))
		return subs, nil
	}
	exs := &orm.Instrument{ID: 9}
	if err := rt.ActivateNew(context.Background(), []*series.DataSub{{Source: "macro", Ins: exs, TimeFrame: "1d", Fields: []string{"value"}}}); err != nil {
		t.Fatalf("first activation failed: %v", err)
	}
	if err := rt.ActivateNew(context.Background(), []*series.DataSub{{Source: "macro", Ins: exs, TimeFrame: "1d", Fields: []string{"value"}}}); err != nil {
		t.Fatalf("duplicate activation failed: %v", err)
	}
	if err := rt.ActivateNew(context.Background(), []*series.DataSub{{Source: "macro", Ins: exs, TimeFrame: "1d", Fields: []string{"value", "revision"}}}); err != nil {
		t.Fatalf("expanded activation failed: %v", err)
	}
	if len(calls) != 2 || !reflect.DeepEqual(calls[1], []string{"value", "revision"}) {
		t.Fatalf("expected one initial and one expanded activation, got %v", calls)
	}
}

func TestCollectRuntimeDataSubsFiltersKlinesAndDeduplicates(t *testing.T) {
	catalog := NewDataSourceCatalog()
	jobs := []*strat.StratJob{
		{
			Strat: &strat.TradeStrat{
				Handlers: strat.Handlers{
					OnPairInfos: func(s *strat.StratJob) []*strat.PairSub {
						return []*strat.PairSub{{Pair: "_cur_", TimeFrame: "5m", WarmupNum: 20}}
					},
					OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
						return []*series.DataSub{{Source: "macro", Ins: s.Ins, TimeFrame: "1d", WarmupNum: 5}}
					},
				},
			},
			Ins: &orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		},
		{
			Strat: &strat.TradeStrat{
				Handlers: strat.Handlers{
					OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
						return []*series.DataSub{{Source: "macro", Ins: s.Ins, TimeFrame: "1d", WarmupNum: 9}}
					},
				},
			},
			Ins: &orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		},
	}

	subs, err := catalog.CollectRuntimeDataSubs(strat.DataJobs(jobs))
	if err != nil {
		t.Fatalf("CollectRuntimeDataSubs failed: %v", err)
	}
	if len(subs) != 1 {
		t.Fatalf("expected 1 deduped non-kline sub, got %d (%+v)", len(subs), subs)
	}
	if subs[0].Source != "macro" || subs[0].Ins == nil || subs[0].Ins.ID != 7 || subs[0].TimeFrame != "1d" {
		t.Fatalf("unexpected deduped sub: %+v", subs[0])
	}
	if subs[0].WarmupNum != 9 {
		t.Fatalf("expected dedupe to preserve max warmup depth, got %+v", subs[0])
	}
}

func TestMergeDataSubUnionsFieldsWithoutMutatingInput(t *testing.T) {
	exs := &orm.Instrument{ID: 7}
	first := &series.DataSub{Source: "macro", Ins: exs, TimeFrame: "1d", WarmupNum: 2, Fields: []string{"close", "signal_a"}, SeriesFields: []string{"signal_a"}}
	second := &series.DataSub{Source: "macro", Ins: exs, TimeFrame: "1d", WarmupNum: 5, Fields: []string{"volume", "signal_b", "close"}, SeriesFields: []string{"signal_b"}}
	seen := make(map[string]*series.DataSub)
	mergeDataSub(seen, first)
	mergeDataSub(seen, second)
	got := seen[series.DataSubKey("macro", 7, "1d")]
	want := []string{"close", "signal_a", "volume", "signal_b"}
	if got == first || got.WarmupNum != 5 || !reflect.DeepEqual(got.Fields, want) {
		t.Fatalf("unexpected merged subscription: %+v", got)
	}
	if !reflect.DeepEqual(got.SeriesFields, []string{"signal_a", "signal_b"}) {
		t.Fatalf("unexpected merged series fields: %+v", got.SeriesFields)
	}
	if !reflect.DeepEqual(first.Fields, []string{"close", "signal_a"}) {
		t.Fatalf("merge mutated input: %v", first.Fields)
	}
	if !reflect.DeepEqual(first.SeriesFields, []string{"signal_a"}) {
		t.Fatalf("merge mutated input series fields: %v", first.SeriesFields)
	}
}

func TestCollectRuntimeDataSubsRejectsMalformedSubs(t *testing.T) {
	catalog := NewDataSourceCatalog()
	jobs := []*strat.StratJob{{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: "macro", Ins: &orm.Instrument{ID: 0}, TimeFrame: "1d"}}
				},
			},
		},
		Ins: &orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
	}}

	_, err := catalog.CollectRuntimeDataSubs(strat.DataJobs(jobs))
	if err == nil {
		t.Fatalf("expected malformed sub collection to fail")
	}
	if !strings.Contains(err.Error(), "bootstrap collect") || !strings.Contains(err.Error(), "exsymbol") {
		t.Fatalf("expected collect-phase exsymbol error, got %v", err)
	}
}

func TestRuntimeSeriesSourcesAndKlineFieldsStayOwned(t *testing.T) {
	catalog := resetDataSourcesForTest(t)

	const sid int32 = 91
	const tf = "1m"
	exs := &orm.Instrument{ID: sid, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}

	newSource := func(name, field string) *stubSeriesSource {
		src := newStubRegistrySource(name)
		src.info.Binding.Fields = []orm.SeriesField{{Name: field, Type: "float", Role: "value"}}
		if err := catalog.RegisterDataSource(src); err != nil {
			t.Fatalf("register %s: %v", name, err)
		}
		return src
	}
	sourceA := newSource("macro_runtime_a", "runtime_source_a")
	sourceB := newSource("macro_runtime_b", "runtime_source_b")
	sourceGlobal := newSource("macro_runtime_global", "runtime_source_global")

	makeState := func(sourceName, sourceField, klineField string) *strat.State {
		state := strat.NewState()
		seriesJob := &strat.StratJob{
			Ins: exs,
			Strat: &strat.TradeStrat{
				Handlers: strat.Handlers{
					OnDataSubs: func(*strat.StratJob) []*series.DataSub {
						return []*series.DataSub{{Source: sourceName, Ins: exs, TimeFrame: "1d", Fields: []string{sourceField}}}
					},
				},
			},
		}
		state.SetJobMap("default", strat.Key(exs, "primary"), map[string]*strat.StratJob{"series": seriesJob})

		klineJob := &strat.StratJob{
			Ins: exs,
			Strat: &strat.TradeStrat{
				Handlers: strat.Handlers{
					OnDataSubs: func(*strat.StratJob) []*series.DataSub {
						return []*series.DataSub{{Source: orm.SeriesSourceKline, Ins: exs, TimeFrame: tf, Fields: []string{klineField}}}
					},
				},
			},
		}
		state.SetInfoJobMap("default", series.DataSubKey(orm.SeriesSourceKline, sid, tf), klineJob)
		return state
	}

	first := makeState(sourceA.info.Name, "runtime_source_a", "runtime_field_a")
	second := makeState(sourceB.info.Name, "runtime_source_b", "runtime_field_b")

	// A third runtime owns the "global" source and field; neither may leak into the first two.
	makeState(sourceGlobal.info.Name, "runtime_source_global", "global_field")

	activate := func(name string, state *strat.State, wantSource *stubSeriesSource) {
		t.Helper()
		subs, err := catalog.CollectRuntimeDataSubs(strat.DataJobs(state.CollectJobs()))
		if err != nil {
			t.Fatalf("%s collect: %v", name, err)
		}
		if len(subs) != 1 || subs[0].Source != wantSource.info.Name || !slices.Contains(subs[0].Fields, wantSource.info.Binding.Fields[0].Name) {
			t.Fatalf("%s collected subscriptions=%+v, want only %s", name, subs, wantSource.info.Name)
		}
		activated, err := catalog.ActivateDataSources(context.Background(), subs, stubDataSink{})
		if err != nil {
			t.Fatalf("%s activate: %v", name, err)
		}
		if len(activated) != 1 || wantSource.subscribeCount != 1 || len(wantSource.subscribedSubs) != 1 {
			t.Fatalf("%s activated=%+v subscribe_count=%d groups=%d", name, activated, wantSource.subscribeCount, len(wantSource.subscribedSubs))
		}
		if got := activated[0].Fields; !slices.Contains(got, wantSource.info.Binding.Fields[0].Name) {
			t.Fatalf("%s activated fields=%v, want %s", name, got, wantSource.info.Binding.Fields[0].Name)
		}
	}
	activate("first", first, sourceA)
	activate("second", second, sourceB)
	if sourceGlobal.subscribeCount != 0 {
		t.Fatalf("legacy source leaked into explicit runtimes: subscribe_count=%d", sourceGlobal.subscribeCount)
	}

	project := func(name string, state *strat.State, field string, value any) {
		t.Helper()
		var requested []string
		got, err := enrichStoredKlineFieldsWithRuntimeDepsAndReader(&RuntimeDeps{
			Env:        &rtenv.Env{},
			Strategies: state}, exs, tf,
			[]*orm.DataSeries{{TimeMS: 100, EndMS: 60_100, Values: map[string]any{"close": 3.0}}},
			func(_ *orm.Instrument, _ string, fields []string, _, _ int64) ([]*orm.DataSeries, *errs.Error) {
				requested = append([]string(nil), fields...)
				return []*orm.DataSeries{{TimeMS: 100, Values: map[string]any{field: value}}}, nil
			})
		if err != nil || len(got) != 1 {
			t.Fatalf("%s projection=(%v,%v)", name, got, err)
		}
		gotValue, ok := got[0].Values[field]
		if !ok || gotValue != value {
			t.Fatalf("%s projected value=%v present=%v, want %v", name, gotValue, ok, value)
		}
		if !slices.Contains(requested, field) || slices.Contains(requested, "global_field") {
			t.Fatalf("%s reader fields=%v, want owned %q without global field", name, requested, field)
		}
	}
	project("first", first, "runtime_field_a", int64(7))
	project("second", second, "runtime_field_b", nil)
}

func TestNewSeriesPlanWithCatalogPlansWarmupOnce(t *testing.T) {
	jobs := []*strat.StratJob{{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: "macro", Ins: s.Ins, TimeFrame: "1d", WarmupNum: 2}}
				},
			},
		},
		Ins: &orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
	}}

	plan, err := NewSeriesPlanWithCatalog(NewDataSourceCatalog(), strat.DataJobs(jobs), 200_000_000, 300_000_000)
	if err != nil {
		t.Fatalf("NewSeriesPlanWithCatalog failed: %v", err)
	}
	if !plan.HasSubs() || !plan.HasHistoryRange() {
		t.Fatalf("expected bootstrap plan with history range, got %+v", plan)
	}
	wantStart := int64(200_000_000 - 2*86_400_000)
	if plan.StartMS != wantStart || plan.EndMS != 300_000_000 {
		t.Fatalf("unexpected bootstrap range start=%d end=%d", plan.StartMS, plan.EndMS)
	}
	if len(plan.Subs) != 1 || plan.Subs[0].Source != "macro" || plan.Subs[0].Ins.ID != 7 {
		t.Fatalf("unexpected bootstrap subs: %+v", plan.Subs)
	}
}

func TestThirdPartyWarmupStartHonorsExplicitZeroWarmup(t *testing.T) {
	subs := []*series.DataSub{{
		Source:    "macro",
		Ins:       &orm.Instrument{ID: 7},
		TimeFrame: "1d",
		WarmupNum: 0,
	}}

	startMS, err := ThirdPartyWarmupStart(subs, 200_000_000)
	if err != nil {
		t.Fatalf("ThirdPartyWarmupStart failed: %v", err)
	}
	if startMS != 200_000_000 {
		t.Fatalf("expected zero warmup to keep anchor unchanged, got %d", startMS)
	}
}

func TestThirdPartyWarmupStartRejectsNegativeWarmup(t *testing.T) {
	subs := []*series.DataSub{{
		Source:    "macro",
		Ins:       &orm.Instrument{ID: 7},
		TimeFrame: "1d",
		WarmupNum: -1,
	}}

	_, err := ThirdPartyWarmupStart(subs, 200_000_000)
	if err == nil || !strings.Contains(err.Error(), "warmup must not be negative") {
		t.Fatalf("expected negative warmup validation error, got %v", err)
	}
}

func TestEnsureThirdPartySeriesRangeDeduplicatesAndUsesCoverage(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	now := time.Now().UnixNano()
	src := &stubSeriesSource{
		info: &orm.SeriesInfo{
			Name:      fmt.Sprintf("macro_runtime_%d", now),
			TimeFrame: "1d",
			Binding: orm.SeriesBinding{
				Table:      fmt.Sprintf("runtime_series_%d", now),
				TimeColumn: "ts",
				EndColumn:  "end_ms",
				SIDColumn:  "sid",
				Fields:     []orm.SeriesField{{Name: "value", Type: "float", Role: "value"}},
			},
		},
		rows: []*orm.DataRecord{{TimeMS: 1_700_000_000_000, EndMS: 1_700_086_400_000, Values: map[string]any{"value": 1.0}}},
	}
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatalf("RegisterDataSource failed: %v", err)
	}
	jobs := []*strat.StratJob{
		{Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: src.info.Name, Ins: s.Ins, TimeFrame: src.info.TimeFrame}}
				},
			},
		}, Ins: &orm.Instrument{ID: int32(now % 1_000_000), Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}},
		{Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: src.info.Name, Ins: s.Ins, TimeFrame: src.info.TimeFrame}}
				},
			},
		}, Ins: &orm.Instrument{ID: int32(now % 1_000_000), Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}},
	}

	repo := &stubSeriesRepo{}
	ctx := context.Background()
	startMS := int64(1_700_000_000_000)
	endMS := int64(1_700_086_400_000)
	subs, err := catalog.EnsureRuntimeSeriesRange(ctx, repo, strat.DataJobs(jobs), startMS, endMS)
	if err != nil {
		t.Fatalf("EnsureThirdPartySeriesRange failed: %v", err)
	}
	if len(subs) != 1 {
		t.Fatalf("expected 1 ensured sub, got %d", len(subs))
	}
	if src.fetchCount != 1 {
		t.Fatalf("expected one deduped fetch, got %d", src.fetchCount)
	}
	if _, err := catalog.EnsureRuntimeSeriesRange(ctx, repo, strat.DataJobs(jobs), startMS, endMS); err != nil {
		t.Fatalf("EnsureThirdPartySeriesRange second pass failed: %v", err)
	}
	if src.fetchCount != 1 {
		t.Fatalf("expected coverage metadata to skip duplicate bootstrap fetch, got %d", src.fetchCount)
	}
}

func TestEnsureThirdPartySeriesRangeUnknownSource(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	jobs := []*strat.StratJob{{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: "missing_source", Ins: s.Ins, TimeFrame: "1d"}}
				},
			},
		},
		Ins: &orm.Instrument{ID: 42, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
	}}

	_, err := catalog.EnsureRuntimeSeriesRange(context.Background(), &stubSeriesRepo{}, strat.DataJobs(jobs), 100, 200)
	if err == nil {
		t.Fatalf("expected unknown source bootstrap to fail")
	}
	msg := err.Short()
	if !strings.Contains(msg, "source=missing_source") || !strings.Contains(msg, "sid=42") || !strings.Contains(msg, "tf=1d") || !strings.Contains(msg, "phase=ensure") {
		t.Fatalf("expected startup-visible source/sid/tf/phase error, got %q", msg)
	}
}

func TestEnsureThirdPartySeriesRangePropagatesFetchFailure(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	src := newStubRegistrySource("macro_fetch_fail_test")
	src.fetchErr = fmt.Errorf("fetch timeout")
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatalf("RegisterDataSource failed: %v", err)
	}
	jobs := []*strat.StratJob{{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: src.info.Name, Ins: s.Ins, TimeFrame: src.info.TimeFrame}}
				},
			},
		},
		Ins: &orm.Instrument{ID: 77, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
	}}
	repo := &stubSeriesRepo{}

	_, err := catalog.EnsureRuntimeSeriesRange(context.Background(), repo, strat.DataJobs(jobs), 100, 200)
	if err == nil {
		t.Fatalf("expected fetch failure bootstrap to fail")
	}
	msg := err.Short()
	if !strings.Contains(msg, "source="+src.info.Name) || !strings.Contains(msg, "sid=77") || !strings.Contains(msg, "tf=1d") || !strings.Contains(msg, "phase=ensure") || !strings.Contains(msg, "fetch timeout") {
		t.Fatalf("expected startup-visible fetch failure, got %q", msg)
	}
	if repo.ensureTableCalls != 0 || repo.insertCalls != 0 || repo.updateCalls != 0 {
		t.Fatalf("expected fetch failure before store writes, got ensure=%d insert=%d update=%d",
			repo.ensureTableCalls, repo.insertCalls, repo.updateCalls)
	}
	status := catalog.ListDataSourceStatus()
	if len(status) != 1 || status[0].Health != "error" || status[0].LastBackfill.State != "error" || !strings.Contains(status[0].LastBackfill.Error, "fetch timeout") {
		t.Fatalf("expected backfill error status, got %+v", status)
	}
}

func TestEnsureRuntimeSeriesRangeUsesInjectedRepositoryCoverage(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	src := newStubRegistrySource("macro_injected_repo_test")
	src.rows = []*orm.DataRecord{{TimeMS: 300, EndMS: 400, Values: map[string]any{"value": 1.0}}}
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatalf("RegisterDataSource failed: %v", err)
	}
	repo := &stubSeriesRepo{missing: []orm.MSRange{{Start: 300, Stop: 400}}}
	jobs := []*strat.StratJob{{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: src.info.Name, Ins: s.Ins, TimeFrame: src.info.TimeFrame}}
				},
			},
		},
		Ins: &orm.Instrument{ID: 55, Scope: orm.ScopeCustom, Asset: "index", Symbol: "CPI_US"},
	}}

	subs, err := catalog.EnsureRuntimeSeriesRange(context.Background(), repo, strat.DataJobs(jobs), 100, 500)
	if err != nil {
		t.Fatalf("EnsureRuntimeSeriesRange failed: %v", err)
	}
	if len(subs) != 1 {
		t.Fatalf("expected one ensured sub, got %+v", subs)
	}
	if repo.missingCalls != 1 || repo.insertCalls != 1 || repo.updateCalls != 1 {
		t.Fatalf("expected injected repo to drive missing/write/coverage, got missing=%d insert=%d update=%d",
			repo.missingCalls, repo.insertCalls, repo.updateCalls)
	}
	if src.fetchCount != 1 {
		t.Fatalf("expected one fetch for injected missing range, got %d", src.fetchCount)
	}
}

func TestEnsureRuntimeSeriesRangeMarksEmptyFetchAsHole(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	src := newStubRegistrySource("macro_empty_fetch_test")
	src.rows = nil
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatalf("RegisterDataSource failed: %v", err)
	}
	repo := &stubSeriesRepo{missing: []orm.MSRange{{Start: 300, Stop: 400}}}
	jobs := []*strat.StratJob{{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: src.info.Name, Ins: s.Ins, TimeFrame: src.info.TimeFrame}}
				},
			},
		},
		Ins: &orm.Instrument{ID: 56, Scope: orm.ScopeCustom, Asset: "index", Symbol: "PMI_CN"},
	}}

	_, err := catalog.EnsureRuntimeSeriesRange(context.Background(), repo, strat.DataJobs(jobs), 100, 500)
	if err != nil {
		t.Fatalf("EnsureRuntimeSeriesRange failed: %v", err)
	}
	if repo.insertCalls != 0 {
		t.Fatalf("expected empty fetch to skip insert, got %d insert calls", repo.insertCalls)
	}
	if repo.updateCalls != 1 || repo.coverageStart != 300 || repo.coverageEnd != 400 || len(repo.coverageRows) != 0 {
		t.Fatalf("expected empty fetch to mark a coverage hole, got updates=%d start=%d end=%d rows=%+v",
			repo.updateCalls, repo.coverageStart, repo.coverageEnd, repo.coverageRows)
	}
}

func TestEnsureThirdPartySeriesRangeRejectsSourceMetadataMismatch(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	src := newStubRegistrySource("macro_tf_mismatch_test")
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatalf("RegisterDataSource failed: %v", err)
	}
	jobs := []*strat.StratJob{{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: src.info.Name, Ins: s.Ins, TimeFrame: "4h"}}
				},
			},
		},
		Ins: &orm.Instrument{ID: 88, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
	}}

	_, err := catalog.EnsureRuntimeSeriesRange(context.Background(), &stubSeriesRepo{}, strat.DataJobs(jobs), 100, 200)
	if err == nil {
		t.Fatalf("expected timeframe mismatch bootstrap to fail")
	}
	msg := err.Short()
	if !strings.Contains(msg, "source="+src.info.Name) || !strings.Contains(msg, "sid=88") || !strings.Contains(msg, "tf=4h") || !strings.Contains(msg, "phase=ensure") || !strings.Contains(msg, "match source timeframe") {
		t.Fatalf("expected startup-visible timeframe mismatch, got %q", msg)
	}
}

func TestEnsureThirdPartySeriesRangePropagatesRepoFailure(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	src := newStubRegistrySource("macro_repo_fail_test")
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatalf("RegisterDataSource failed: %v", err)
	}
	jobs := []*strat.StratJob{{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: src.info.Name, Ins: s.Ins, TimeFrame: src.info.TimeFrame}}
				},
			},
		},
		Ins: &orm.Instrument{ID: 99, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
	}}
	src.rows = []*orm.DataRecord{{TimeMS: 100, EndMS: 200, Values: map[string]any{"value": 1.0}}}
	repo := &stubSeriesRepo{insertErr: errs.NewMsg(core.ErrDbExecFail, "repo boom")}

	_, err := catalog.EnsureRuntimeSeriesRange(context.Background(), repo, strat.DataJobs(jobs), 100, 200)
	if err == nil {
		t.Fatalf("expected repo failure bootstrap to fail")
	}
	msg := err.Short()
	if !strings.Contains(msg, "source="+src.info.Name) || !strings.Contains(msg, "sid=99") || !strings.Contains(msg, "tf=1d") || !strings.Contains(msg, "phase=ensure") || !strings.Contains(msg, "repo boom") {
		t.Fatalf("expected startup-visible repo failure, got %q", msg)
	}
}

func TestRegisteredSourceLookupsStayActivationFree(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	src := newStubRegistrySource("macro_lookup_definition_test")
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatalf("RegisterDataSource failed: %v", err)
	}

	if got := catalog.GetDataSource(src.info.Name); got != src {
		t.Fatalf("expected GetDataSource to return the registered source instance, got %+v", got)
	}
	gotNames := catalog.ListDataSources()
	if len(gotNames) != 1 || gotNames[0] != src.info.Name {
		t.Fatalf("expected ListDataSources to expose only the registered definition, got %v", gotNames)
	}
	if src.subscribeCount != 0 {
		t.Fatalf("expected registry reads to remain activation-free, got %d subscribe calls", src.subscribeCount)
	}
	if src.fetchCount != 0 {
		t.Fatalf("expected registry reads to remain activation-free, got %d fetch calls", src.fetchCount)
	}
}

func TestEnsureSeriesRangeTimescale(t *testing.T) {
	testutil.RequireIntegration(t)
	storage := initSeriesSourceTestApp(t, mustFindSeriesSourceConfig(t, "config.local.yml"))
	runEnsureSeriesRangeTest(t, "timescale", storage)
}

func TestEnsureSeriesRangeQuestDB(t *testing.T) {
	testutil.RequireIntegration(t)
	storage := initSeriesSourceTestApp(t, mustFindSeriesSourceConfig(t, "config.yml"))
	runEnsureSeriesRangeTest(t, "quest", storage)
}

func mustFindSeriesSourceConfig(t *testing.T, name string) string {
	t.Helper()
	candidates := []string{
		filepath.Join("..", "..", "data", name),
		filepath.Join("..", name),
		name,
	}
	for _, candidate := range candidates {
		abs, err := filepath.Abs(candidate)
		if err != nil {
			continue
		}
		if _, err := os.Stat(abs); err == nil {
			return abs
		}
	}
	t.Skipf("series source integration config %q not found; checked %v", name, candidates)
	return ""
}

func runEnsureSeriesRangeTest(t *testing.T, backend string, storage *ormStorage.Storage) {
	t.Helper()
	now := time.Now().UnixNano()
	info := &orm.SeriesInfo{
		Name:      fmt.Sprintf("macro_%s_%d", backend, now),
		TimeFrame: "1d",
		Binding: orm.SeriesBinding{
			Table:      fmt.Sprintf("series_source_%s_%d", backend, now),
			TimeColumn: "ts",
			EndColumn:  "end_ms",
			SIDColumn:  "sid",
			Fields: []orm.SeriesField{
				{Name: "value", Type: "float", Role: "value"},
				{Name: "label", Type: "string", Role: "custom"},
			},
		},
	}
	startMS := int64(1_700_000_000_000)
	rows := []*orm.DataRecord{
		{
			TimeMS: startMS,
			EndMS:  startMS + 86_400_000,
			Values: map[string]any{"value": 12.5, "label": "fred"},
		},
		{
			TimeMS: startMS + 86_400_000,
			EndMS:  startMS + 172_800_000,
			Values: map[string]any{"value": 13.5, "label": "wind"},
		},
	}
	src := &stubSeriesSource{info: info, rows: rows}
	sub := &series.DataSub{
		Source:    info.Name,
		Ins:       &orm.Instrument{ID: int32(now % 1_000_000)},
		TimeFrame: info.TimeFrame,
	}
	ctx := context.Background()
	catalog, repo := NewDataSourceCatalog(), ormSeries.NewSeriesRepo(storage)
	if err := catalog.EnsureSeriesRange(ctx, repo, src, sub, startMS, startMS+172_800_000); err != nil {
		t.Fatalf("EnsureSeriesRange failed: %v", err)
	}
	got, err := repo.QuerySeriesRange(ctx, info, sub.Ins.ID, startMS, startMS+172_800_000, 10)
	if err != nil {
		t.Fatalf("QuerySeriesRange failed: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(got))
	}
	if src.fetchCount != 1 {
		t.Fatalf("expected initial fetch count to be 1, got %d", src.fetchCount)
	}
	if err := catalog.EnsureSeriesRange(ctx, repo, src, sub, startMS, startMS+172_800_000); err != nil {
		t.Fatalf("EnsureSeriesRange second pass failed: %v", err)
	}
	if src.fetchCount != 1 {
		t.Fatalf("expected coverage metadata to skip duplicate fetch, got %d fetches", src.fetchCount)
	}

	t.Run("known empty range is not refetched", func(t *testing.T) {
		emptySrc := &stubSeriesSource{info: info}
		emptySub := &series.DataSub{
			Source:    info.Name,
			Ins:       &orm.Instrument{ID: sub.Ins.ID + 1},
			TimeFrame: info.TimeFrame,
		}
		if err := catalog.EnsureSeriesRange(ctx, repo, emptySrc, emptySub, startMS, startMS+172_800_000); err != nil {
			t.Fatalf("EnsureSeriesRange empty pass failed: %v", err)
		}
		if err := catalog.EnsureSeriesRange(ctx, repo, emptySrc, emptySub, startMS, startMS+172_800_000); err != nil {
			t.Fatalf("EnsureSeriesRange empty second pass failed: %v", err)
		}
		if emptySrc.fetchCount != 1 {
			t.Fatalf("expected known-empty coverage to skip duplicate fetch, got %d fetches", emptySrc.fetchCount)
		}
	})
}

func initSeriesSourceTestApp(t *testing.T, cfgPath string) *ormStorage.Storage {
	t.Helper()
	var args config.CmdArgs
	args.NoDefault = true
	args.Configs = []string{cfgPath}
	snapshot, err := config.LoadRuntimeSnapshot(&args)
	if err != nil {
		t.Fatalf("LoadRuntimeSnapshot failed: %v", err)
	}
	markets, err := exg.NewMarkets(snapshot.View(), exg.MarketOptions{})
	if err != nil {
		t.Fatalf("markets setup failed: %v", err)
	}
	t.Cleanup(markets.Close)
	cfg := snapshot.View()
	ctx := context.Background()
	storage, openErr := ormStorage.OpenStorage(ctx, cfg.Database, snapshot.DataDir)
	if openErr != nil {
		t.Fatalf("OpenStorage failed: %v", openErr)
	}
	t.Cleanup(storage.Close)
	if err := storage.EnsureSchema(ctx, cfg.Database); err != nil {
		t.Fatalf("EnsureSchema failed: %v", err)
	}
	return storage
}
