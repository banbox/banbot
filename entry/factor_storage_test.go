package entry

import (
	"context"
	"errors"
	"io"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	datasource "github.com/banbox/banbot/data/source"
	fcore "github.com/banbox/banbot/factor/core"
	finput "github.com/banbox/banbot/factor/input"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"
	runtimectx "github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg"
)

func storageEntrySpec(t *testing.T, pit string, pageBytes ...int64) *config.Spec {
	t.Helper()
	body := "config_version: 2\ntime_start: '20240101'\ntime_end: '20240102'\nmarkets: {crypto: {venue: binance, type: linear}}\npairs: ['A/USDT:USDT', 'B/USDT:USDT']\nbase_currency: USDT\nexecution: {funding_policy: explicit-zero}\ndata: {pit_policy: " + pit + ", page_rows: 2, prefetch_rows: 10, max_records: 30}\nrun_policy:\n  - name: momentum-vol\n    engine: factor\n    run_timeframes: [1h]\n    params: {window: 2, k: 1}\n"
	if len(pageBytes) > 0 {
		body = strings.Replace(body, "max_records: 30}", "max_records: 30, page_bytes: "+strconv.FormatInt(pageBytes[0], 10)+"}", 1)
	}
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false)
	if err != nil {
		t.Fatal(err)
	}
	return spec
}

func TestStorageEntryPageByteBudgetReachesInjectedQueryAndReport(t *testing.T) {
	spec := storageEntrySpec(t, "static-approximation", 1000)
	configs, err := buildFactorConfigs(spec, runner.Weights)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, snapshotErr := spec.ForRuntime()
	if snapshotErr != nil {
		t.Fatal(snapshotErr)
	}
	process := runtimectx.NewProcess()
	t.Cleanup(process.Close)
	task, err := process.NewRuntime(runtimectx.Options{Context: context.Background(), Config: snapshot.View(), Mode: core.RunModeBackTest, Markets: fakeVenueMarkets("binance", "linear"), StartAt: snapshot.View().TimeRange.StartMS, NetDisable: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { task.Close(); task.Join() })
	for i, pair := range snapshot.View().Pairs {
		if err := task.Symbols.CacheChecked(&orm.Instrument{ID: int32(i + 1), Symbol: pair, Scope: "binance", Kind: orm.KindPerp}); err != nil {
			t.Fatal(err)
		}
	}
	queries := 0
	prepared, err := assembleFactorStorageInputs(context.Background(), spec, task, configs, testPairInstruments(t, task, snapshot.View().Pairs), func(ctx context.Context, sub orm.Subscription, start, end int64, limit int) ([]*orm.DataSeries, error) {
		queries++
		if orm.SeriesReadByteLimit(ctx) != 1000 {
			t.Fatal("query context omitted page budget")
		}
		return []*orm.DataSeries{{Source: sub.Source, TimeFrame: sub.TimeFrame, Sid: sub.Ins.ID, TimeMS: start, EndMS: start + 3600000, Closed: true, Values: map[string]any{"close": float64(1), "wide": strings.Repeat("x", 10000)}}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	input := prepared[0].HistoricalInput.(*factorStorageInput)
	report := input.InputBudgetReport().(datasource.SubscriptionBudgetReport)
	if report.PageBytes != 1000 || report.StreamCount != 2 || report.ActivePageBytesEstimate != 2000 {
		t.Fatalf("compiled budget report missing: %+v", report)
	}
	reader, err := input.Open(context.Background(), prepared[0].InputRules(), input.Ranges()[0])
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	batch, err := reader.Next(context.Background())
	var budgetErr *orm.SeriesByteLimitError
	if !errors.As(err, &budgetErr) || len(batch.Records) > 0 || queries != 1 {
		t.Fatalf("wide page entered replay: batch=%+v err=%v queries=%d", batch, err, queries)
	}
}

func TestStorageConfigPreflightRequiresExplicitApproximationBeforeSession(t *testing.T) {
	spec := storageEntrySpec(t, "strict")
	if _, err := buildFactorConfigs(spec, runner.Weights); err == nil || !strings.Contains(err.Error(), "strict PIT") {
		t.Fatalf("strict latest storage admitted: %v", err)
	}
	spec = storageEntrySpec(t, "static-approximation")
	configs, err := buildFactorConfigs(spec, runner.Weights)
	if err != nil {
		t.Fatal(err)
	}
	if len(configs) != 1 || len(configs[0].Chunks) != 0 || configs[0].Snapshot.VisibilityPolicy != "static-approximation" || configs[0].Prices.Source != "kline" {
		t.Fatal("ordinary storage defaults missing")
	}
	configs, err = buildFactorConfigs(spec, runner.Events)
	if err != nil {
		t.Fatal(err)
	}
	if configs[0].Prices.TimeFrame != "1m" || !configs[0].Execution.MarginRate.IsPositive() {
		t.Fatal("observable execution defaults missing")
	}
}

func TestStoragePreparationRejectsCanceledContextBeforeSession(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, cleanup, err := prepareFactorStorageInputs(ctx, Process{}, nil, []runner.Config{{}})
	if !errors.Is(err, context.Canceled) || cleanup != nil {
		t.Fatalf("canceled preparation opened a session: cleanup=%v err=%v", cleanup != nil, err)
	}
}

func TestStorageEntryAssemblyPagesTypedRowsAndExtendsActualTSNeeds(t *testing.T) {
	spec := storageEntrySpec(t, "static-approximation")
	configs, err := buildFactorConfigs(spec, runner.Weights)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, snapshotErr := spec.ForRuntime()
	if snapshotErr != nil {
		t.Fatal(snapshotErr)
	}
	process := runtimectx.NewProcess()
	t.Cleanup(process.Close)
	task, err := process.NewRuntime(runtimectx.Options{Context: context.Background(), Config: snapshot.View(), Mode: core.RunModeBackTest, Markets: fakeVenueMarkets("binance", "linear"), StartAt: snapshot.View().TimeRange.StartMS, NetDisable: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { task.Close(); task.Join() })
	for i, pair := range snapshot.View().Pairs {
		if err := task.Symbols.CacheChecked(&orm.Instrument{ID: int32(i + 1), Symbol: pair, Scope: "binance", Kind: orm.KindPerp}); err != nil {
			t.Fatal(err)
		}
	}
	sourceInfo := orm.NewSeriesInfo("ts_only", "event", []orm.SeriesField{{Name: "custom", Type: "int"}, {Name: "nullable", Type: "string"}})
	fetches := 0
	var fetchedEnd int64
	source, err := datasource.NewFuncDataSource(sourceInfo, func(_ context.Context, _ *orm.Subscription, _, to int64) ([]*orm.DataRecord, error) {
		fetches++
		fetchedEnd = to
		return nil, nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = task.Catalog.RegisterDataSource(source); err != nil {
		t.Fatal(err)
	}
	anchor, end := snapshot.View().TimeRange.StartMS, snapshot.View().TimeRange.EndMS
	var calls, maxLimit int
	var callsMu sync.Mutex // read-ahead may call the page reader concurrently
	query := func(ctx context.Context, sub orm.Subscription, start, stop int64, limit int) ([]*orm.DataSeries, error) {
		callsMu.Lock()
		calls++
		maxLimit = max(maxLimit, limit)
		callsMu.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var result []*orm.DataSeries
		if sub.Source == "ts_only" {
			if at := anchor + 123; at >= start && at < stop {
				return []*orm.DataSeries{{Source: sub.Source, Sid: sub.Ins.ID, TimeFrame: "event", TimeMS: at, EndMS: at, Closed: true, Values: map[string]any{"custom": int64(9007199254740993), "nullable": nil}}}, nil
			}
			return nil, nil
		}
		for at := anchor - 4*3600000; at <= end; at += 3600000 {
			if at >= start && at < stop {
				result = append(result, &orm.DataSeries{Source: sub.Source, Sid: sub.Ins.ID, TimeFrame: sub.TimeFrame, TimeMS: at, EndMS: at, Closed: true, Values: map[string]any{"close": 100 + float64(sub.Ins.ID)*float64((at-anchor)/3600000), "custom": int64(9007199254740993), "nullable": nil}})
				if len(result) == limit {
					break
				}
			}
		}
		return result, nil
	}
	prepared, err := assembleFactorStorageInputs(context.Background(), spec, task, configs, testPairInstruments(t, task, snapshot.View().Pairs), query)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 0 || prepared[0].HistoricalInput == nil || len(prepared[0].Chunks) != 0 {
		t.Fatal("assembly eagerly read or archived full history")
	}
	initialIdentity := prepared[0].HistoricalInput.Identity()
	extra := &orm.Subscription{Source: "ts_only", TimeFrame: "event", Ins: task.Symbols.BySID(1), Fields: []string{"custom", "nullable"}}
	prepared, err = extendFactorStorageInputs(context.Background(), prepared, []*orm.Subscription{extra})
	if err != nil {
		t.Fatal(err)
	}
	if prepared[0].HistoricalInput.Identity() == initialIdentity || prepared[0].Snapshot.Schemas["ts_only"] == "" {
		t.Fatal("TS requirements absent from union identity")
	}
	prepared[0].HistoricalInput.(*factorStorageInput).assembly.bootstrap = func(ctx context.Context, plan *datasource.SubscriptionPlan) error {
		return plan.Bootstrap(ctx, series.NewSeriesRepo(nil))
	}
	gotTS := false
	prepared[0].ObserveBatch = func(_ context.Context, b finput.HistoricalBatch) error {
		for _, r := range b.Records {
			if r.Series.Source == "ts_only" {
				gotTS = true
				if r.Series.Values["custom"] != int64(9007199254740993) {
					t.Fatal("concrete type narrowed")
				}
				if _, ok := r.Series.Values["nullable"]; !ok {
					t.Fatal("NULL became missing")
				}
			}
		}
		return nil
	}
	results, err := runFactorConfigs(context.Background(), nil, prepared, nil, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].Decisions == 0 || !gotTS || maxLimit > 2 || calls < 10 {
		t.Fatalf("paged storage pipeline incomplete: rows=%+v calls=%d limit=%d TS=%v", results, calls, maxLimit, gotTS)
	}
	input := prepared[0].HistoricalInput
	reader, err := input.Open(context.Background(), prepared[0].InputRules(), input.Ranges()[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := reader.Close(); err != nil || fetches != 1 || fetchedEnd != end+1 {
		t.Fatalf("source history bootstrap was repeated or omitted: fetches=%d close=%v", fetches, err)
	}
	previousCalls := calls
	failure := errors.New("source bootstrap failed")
	failedInput := &factorStorageInput{HistoricalInputFactory: input, plan: input.(*factorStorageInput).plan, assembly: &factorStorageAssembly{runtime: task, bootstrap: func(context.Context, *datasource.SubscriptionPlan) error { return failure }}}
	if reader, err := failedInput.Open(context.Background(), prepared[0].InputRules(), input.Ranges()[0]); !errors.Is(err, failure) || reader != nil || calls != previousCalls {
		t.Fatalf("source bootstrap failure allowed storage reader: reader=%v err=%v calls=%d/%d", reader != nil, err, calls, previousCalls)
	}
	sourceInfo.Binding.Fields = append(sourceInfo.Binding.Fields, orm.SeriesField{Name: "changed", Type: "int"})
	if _, err = input.Open(context.Background(), prepared[0].InputRules(), input.Ranges()[0]); err == nil {
		t.Fatal("changed source metadata accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = input.Open(ctx, prepared[0].InputRules(), input.Ranges()[0]); err == nil || !errors.Is(err, context.Canceled) && !strings.Contains(err.Error(), "changed") {
		t.Fatal("canceled input accepted")
	}
}

func TestValidateFactorKlineTimeframesAcceptsAggregatedAndExplainsTheRest(t *testing.T) {
	prices := runner.PriceStream{Source: orm.SeriesSourceKline, TimeFrame: "1m", Field: "close"}
	for _, tf := range []string{"15m", "1h", "1d", "2h", "4h", "8h", "12h", "3d"} {
		if err := validateFactorKlineTimeframes([]fcore.InputSpec{{Source: orm.SeriesSourceKline, TimeFrame: tf, Fields: []string{"close"}}}, prices); err != nil {
			t.Fatalf("%s must be accepted (stored or aggregated at read time): %v", tf, err)
		}
	}
	err := validateFactorKlineTimeframes([]fcore.InputSpec{{Source: orm.SeriesSourceKline, TimeFrame: "90s", Fields: []string{"close"}}}, prices)
	if err == nil || !strings.Contains(err.Error(), "1m, 5m, 15m, 1h, 1d") {
		t.Fatalf("an unsupported timeframe must name the supported set, got %v", err)
	}
	// non-kline sources and event streams are not K-line timeframes
	if err := validateFactorKlineTimeframes([]fcore.InputSpec{{Source: "funding", TimeFrame: "event"}}, runner.PriceStream{Source: orm.SeriesSourceKline, TimeFrame: "1m"}); err != nil {
		t.Fatal(err)
	}
}

// The K-line schema identity is described per bar family: the default family keeps its timeframe-keyed
// projection, an instrument of another family adds the projection of its own table family.
func TestKlineSchemaHashDescribesInstrumentBarFamily(t *testing.T) {
	crypto := &orm.Instrument{ID: 1, Symbol: "A/USDT:USDT", Scope: "binance", Kind: orm.KindPerp}
	other := &orm.Instrument{ID: 2, Symbol: "B/USDT:USDT", Scope: "binance", Kind: orm.KindPerp}
	stock := &orm.Instrument{ID: 3, Symbol: "600000.SH", Scope: "XSHG", Asset: banexg.AssetStock, Kind: orm.KindSpot}
	if stock.BarFamily() == crypto.BarFamily() || stock.BarTable("1h") != "bar_stock_1h" {
		t.Fatalf("fixture families: %s / %s", crypto.BarFamily().Name, stock.BarFamily().Name)
	}
	assembly := &factorStorageAssembly{runtime: &runtimectx.Runtime{Env: &rtenv.Env{}}}
	hash := func(instruments ...*orm.Instrument) string {
		t.Helper()
		requests := make([]datasource.SubscriptionRequest, 0, len(instruments))
		for _, ins := range instruments {
			requests = append(requests, datasource.SubscriptionRequest{Consumer: "test", Required: true,
				Subscription: orm.Subscription{Source: orm.SeriesSourceKline, TimeFrame: "1h", Ins: ins}})
		}
		plan, err := datasource.NewDataSourceCatalog().CompileSubscriptionPlan(context.Background(), requests, datasource.SubscriptionPlanOptions{Namespace: "ns"})
		if err != nil {
			t.Fatal(err)
		}
		if got := len(plan.Streams()); got != len(instruments) {
			t.Fatalf("plan has %d streams, want %d", got, len(instruments))
		}
		value, err := assembly.klineSchemaHash(context.Background(), plan)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	one, two := hash(crypto), hash(crypto, other)
	if one != two {
		t.Fatalf("instruments of one family share a projection: %s != %s", one, two)
	}
	mixed := hash(crypto, stock)
	if mixed == one || hash(stock) == one || hash(stock) == mixed {
		t.Fatalf("a stock-family instrument must be described by its own table family: default=%s stock=%s mixed=%s", one, hash(stock), mixed)
	}
	if mixed != hash(stock, crypto) {
		t.Fatal("the schema identity depends on the subscription order")
	}
}
