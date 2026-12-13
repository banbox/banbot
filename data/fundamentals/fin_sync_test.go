package fundamentals

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/schemas"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	ormFin "github.com/banbox/banbot/orm/fin"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

const finTestDayMS = int64(86400000)

func finTestDate(y int, m time.Month, d int) int64 {
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC).UnixMilli()
}

// finBareVenue is a venue without the fundamentals capability.
type finBareVenue struct {
	banexg.BanExchange
	offline bool
}

func (v *finBareVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "finbare"} }

func (v *finBareVenue) GetNetDisable() bool { return v.offline }

// finFakeVenue serves quarterly income statements and daily valuation snapshots; everything else is unsupported.
type finFakeVenue struct {
	finBareVenue
	mu      sync.Mutex
	calls   []string // "symbol/statement/period"
	reports map[string][]*banexg.FinReport
	err     *errs.Error
}

func (v *finFakeVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "finfake"} }

func (v *finFakeVenue) FetchFinReports(symbol, statement, period string, _ int64, _ int, _ map[string]interface{}) ([]*banexg.FinReport, *errs.Error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.calls = append(v.calls, symbol+"/"+statement+"/"+period)
	if v.err != nil {
		return nil, v.err
	}
	reports, ok := v.reports[statement+"/"+period]
	if !ok {
		return nil, errs.NewMsg(errs.CodeNotSupport, "%s/%s is not served", statement, period)
	}
	out := make([]*banexg.FinReport, 0, len(reports))
	for _, rep := range reports {
		cp := *rep
		cp.Symbol = symbol
		out = append(out, &cp)
	}
	return out, nil
}

func (v *finFakeVenue) callCount() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.calls)
}

func finFakeReports() map[string][]*banexg.FinReport {
	quarter := func(end, pub int64, revenue, margin float64) *banexg.FinReport {
		return &banexg.FinReport{Statement: banexg.FinIncome, Period: "quarter", EndTime: end, PubTime: pub, Currency: "CNY",
			Items: map[string]float64{"revenue": revenue, "net_income": revenue / 10, "vendor_gross_margin": margin}}
	}
	return map[string][]*banexg.FinReport{
		"income/quarter": {
			quarter(finTestDate(2022, 3, 31), finTestDate(2022, 4, 20), 100, 0.31),
			quarter(finTestDate(2022, 6, 30), finTestDate(2022, 7, 20)+1, 110, 0.32),
			quarter(finTestDate(2023, 3, 31), finTestDate(2023, 4, 20)+1, 150, 0.35),
		},
		"valuation/": {
			{Statement: banexg.FinValuation, EndTime: finTestDate(2023, 4, 20), PubTime: finTestDate(2023, 4, 21), Currency: "CNY",
				Items: map[string]float64{"pe": 12.5}},
		},
	}
}

func TestFundamentalsDownloadSwitchesAndTargets(t *testing.T) {
	fake := &finFakeVenue{}
	ins := &orm.Instrument{ID: 11, Scope: "XF", Symbol: "FAA"}
	if FundamentalsDownloadAllowed(nil) {
		t.Fatalf("nil deps")
	}
	if !FundamentalsDownloadAllowed(&data.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeLive))},
	}) {
		t.Fatalf("a plain live runtime may download")
	}
	if FundamentalsDownloadAllowed(&data.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithNetDisable(true))},
	}) {
		t.Fatalf("NetDisable must switch the download off")
	}
	noDown := config.NewSpecWithDirs(&config.Config{BTNoKlineDownload: true}, "", "")
	if FundamentalsDownloadAllowed(&data.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Config: noDown},
	}) {
		t.Fatalf("bt_no_kline_download must switch the download off in a back-test")
	}
	if !FundamentalsDownloadAllowed(&data.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeLive)), Config: noDown},
	}) {
		t.Fatalf("bt_no_kline_download is a back-test switch")
	}
	deps := &data.RuntimeDeps{
		Env:      &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeLive))},
		Exchange: fake}
	if got := finSyncTargets(deps, []*orm.Instrument{ins, ins, nil, {ID: 0, Symbol: "X"}, {ID: 12, Symbol: "C", Combined: true}}); len(got) != 1 || got[0].ins != ins {
		t.Fatalf("targets = %+v", got)
	}
	fake.offline = true
	if got := finSyncTargets(deps, []*orm.Instrument{ins}); len(got) != 0 {
		t.Fatalf("an offline venue is not a target")
	}
	fake.offline = false
	if got := finSyncTargets(&data.RuntimeDeps{
		Env:      &rtenv.Env{},
		Exchange: &finBareVenue{}}, []*orm.Instrument{ins}); len(got) != 0 {
		t.Fatalf("a venue without the capability is not a target")
	}
	// no storage, a venue without the capability or a disabled network: nothing is requested
	for name, d := range map[string]*data.RuntimeDeps{
		"net disabled": {
			Env:      &rtenv.Env{Core: core.NewStateWith(core.WithNetDisable(true))},
			Exchange: fake},
		"no storage": {
			Env:      &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeLive))},
			Exchange: fake},
	} {
		if n := EnsureFundamentals(context.Background(), d, []*orm.Instrument{ins}, nil, 1); n != 0 || fake.callCount() != 0 {
			t.Fatalf("%s: extended=%d calls=%d", name, n, fake.callCount())
		}
	}
}

func TestDownFundamentalsSummary(t *testing.T) {
	fake := &finFakeVenue{reports: finFakeReports()}
	a := &orm.Instrument{ID: 21, Scope: "XF", Symbol: "FBA"}
	b := &orm.Instrument{ID: 22, Scope: "XF", Symbol: "FBB"}
	deps := &data.RuntimeDeps{
		Env:      &rtenv.Env{Core: &core.State{}},
		Exchange: fake}
	var mu sync.Mutex
	var seen []ormFin.FinSyncOptions
	opts := FinDownOptions{Statements: []string{ormFin.FinIncome, ormFin.FinValuation}, SinceMS: 5, Force: true, NowMS: 1000,
		Sync: func(_ context.Context, exchange banexg.BanExchange, ins *orm.Instrument, o ormFin.FinSyncOptions) (*ormFin.FinSyncResult, *errs.Error) {
			mu.Lock()
			seen = append(seen, o)
			mu.Unlock()
			res := &ormFin.FinSyncResult{}
			fetcher := exchange.(banexg.FundamentalsFetcher)
			for _, period := range ormFin.FinPeriods(o.Statements[0]) {
				req := period
				if period == ormFin.FinPeriodDaily {
					req = ""
				}
				res.Requests++
				reports, err := fetcher.FetchFinReports(ins.Symbol, o.Statements[0], req, o.SinceMS, 0, nil)
				if err != nil {
					res.Unsupported = append(res.Unsupported, o.Statements[0]+"/"+period)
					continue
				}
				res.Fetched += len(reports)
				res.Written += len(reports)
			}
			if ins == b && o.Statements[0] == ormFin.FinValuation {
				return res, errs.NewMsg(core.ErrDbExecFail, "disk full")
			}
			return res, nil
		}}
	report, err := DownFundamentals(context.Background(), deps, []*orm.Instrument{a, b, a, {ID: 23, Symbol: "C", Combined: true}}, opts)
	if err != nil {
		t.Fatal(err)
	}
	if report.Instruments != 2 || report.NoCapability != 0 || len(report.Statements) != 2 {
		t.Fatalf("report: %+v", report)
	}
	income, valuation := report.Statements[0], report.Statements[1]
	if income.Statement != ormFin.FinIncome || income.Instruments != 2 || income.Requests != 6 || income.Fetched != 6 ||
		income.Written != 6 || income.Unsupported != 4 || income.Failed != 0 {
		t.Fatalf("income: %+v", income)
	}
	if valuation.Requests != 2 || valuation.Written != 2 || valuation.Failed != 1 || valuation.Instruments != 1 ||
		report.FirstErr == nil || !strings.Contains(report.FirstErr.Short(), "FBB valuation") {
		t.Fatalf("valuation: %+v first error %v", valuation, report.FirstErr)
	}
	for _, o := range seen {
		if o.MinIntervalMS != -1 || o.SinceMS != 5 || o.NowMS != 1000 || len(o.Statements) != 1 {
			t.Fatalf("sync options: %+v", o)
		}
	}
	text := report.String()
	for _, want := range []string{"2 instruments synced", "statement", "requests", "written", "unchanged", "restated", "unsupported",
		"income", "valuation", "first error"} {
		if !strings.Contains(text, want) {
			t.Fatalf("summary lacks %q:\n%s", want, text)
		}
	}
	// a venue without the capability is counted, not requested
	calls := fake.callCount()
	bare, err := DownFundamentals(context.Background(), &data.RuntimeDeps{
		Env:      &rtenv.Env{Core: &core.State{}},
		Exchange: &finBareVenue{}}, []*orm.Instrument{a, b}, opts)
	if err != nil || bare.Instruments != 0 || bare.NoCapability != 2 || fake.callCount() != calls {
		t.Fatalf("bare venue: %+v %v", bare, err)
	}
	if _, err := DownFundamentals(context.Background(), &data.RuntimeDeps{
		Env:      &rtenv.Env{Core: core.NewStateWith(core.WithNetDisable(true))},
		Exchange: fake}, []*orm.Instrument{a}, opts); err == nil {
		t.Fatalf("a disabled network is an error for the tool")
	}
	bad := opts
	bad.Statements = []string{"incme"}
	if _, err := DownFundamentals(context.Background(), deps, []*orm.Instrument{a}, bad); err == nil {
		t.Fatalf("an unknown statement must be rejected")
	}
}

func finTestCalendar(t *testing.T) *calendar.Calendar {
	t.Helper()
	// two trading days, each 01:30-03:30 and 05:00-07:00 UTC (a lunch break in between)
	var days []calendar.Day
	for _, date := range []int32{20240603, 20240604, 20240605} {
		start := finTestDate(int(date/10000), time.Month(date/100%100), int(date%100))
		days = append(days, calendar.Day{Date: date, Sessions: []calendar.Session{
			{Kind: calendar.KindRegular, Start: start + 90*60000, End: start + 210*60000},
			{Kind: calendar.KindRegular, Start: start + 300*60000, End: start + 420*60000},
		}})
	}
	cal, err := calendar.New(days, "UTC", nil)
	if err != nil {
		t.Fatal(err)
	}
	return cal
}

func TestFinSyncDueTime(t *testing.T) {
	delay := int64(FinSyncDelayMS)
	day := finTestDate(2024, 6, 4)
	// around the clock: once a day, delay after 00:00 UTC
	for _, tc := range [][2]int64{{day, day - finTestDayMS + delay}, {day + delay - 1, day - finTestDayMS + delay},
		{day + delay, day + delay}, {day + 23*3600000, day + delay}} {
		if got := finSyncDueMS(calendar.FullDay, tc[0], delay); got != tc[1] {
			t.Fatalf("24x7 due(%d) = %d, want %d", tc[0]-day, got-day, tc[1]-day)
		}
	}
	cal := finTestCalendar(t)
	closeMS := day + 420*60000
	prevClose := closeMS - finTestDayMS
	for name, tc := range map[string][2]int64{
		"during the morning session":   {day + 120*60000, prevClose + delay},
		"lunch break is not the close": {day + 250*60000, prevClose + delay},
		"just before close + delay":    {closeMS + delay - 1, prevClose + delay},
		"at close + delay":             {closeMS + delay, closeMS + delay},
		"in the evening":               {day + 20*3600000, closeMS + delay},
		"next morning before the open": {day + finTestDayMS + 60*60000, closeMS + delay},
	} {
		if got := finSyncDueMS(cal, tc[0], delay); got != tc[1] {
			t.Fatalf("%s: due = %s, want %s", name, time.UnixMilli(got).UTC().Format(time.RFC3339), time.UnixMilli(tc[1]).UTC().Format(time.RFC3339))
		}
	}
}

// The live scheduler fires once per market, after that market's close, and refreshes the timelines.
func TestFinSchedulerRunsAfterSessionClose(t *testing.T) {
	cal := finTestCalendar(t)
	calendars := orm.NewCalendars(nil)
	const calID = "XFIN-TEST"
	calendars.Set(calID, cal)
	stock := calendars.Bind(&orm.Instrument{ID: 31, Scope: "XF", Symbol: "FCA", CalendarID: calID})
	stock2 := calendars.Bind(&orm.Instrument{ID: 32, Scope: "XF", Symbol: "FCB", CalendarID: calID})
	coin := &orm.Instrument{ID: 33, Scope: "XC", Symbol: "BTC/USDT"}
	if stock.Calendar() != cal || !coin.Calendar().Full() {
		t.Fatalf("test calendars are not bound")
	}
	demands := []series.FinDemand{
		{Ins: stock, Statements: []string{ormFin.FinIncome, ormFin.FinValuation}},
		{Ins: stock2, Statements: []string{ormFin.FinIncome, ormFin.FinValuation}},
		{Ins: coin, Statements: []string{ormFin.FinValuation}},
	}
	type run struct {
		symbols    []string
		statements []string
		nowMS      int64
	}
	var runs []run
	refreshes := 0
	sched := NewFinScheduler(nil)
	sched.Demands = func() []series.FinDemand { return demands }
	sched.Ensure = func(_ context.Context, instruments []*orm.Instrument, statements []string, nowMS int64) {
		r := run{statements: statements, nowMS: nowMS}
		for _, ins := range instruments {
			r.symbols = append(r.symbols, ins.Symbol)
		}
		runs = append(runs, r)
	}
	sched.Refresh = func(context.Context) (int, *errs.Error) { refreshes++; return 0, nil }
	ctx := context.Background()
	day := finTestDate(2024, 6, 4)
	closeMS := day + 420*60000 // 07:00 UTC
	delay := int64(FinSyncDelayMS)

	// start of the runtime at 02:00: the groups become known, nothing runs (the first load has just synced)
	if n := sched.RunDue(ctx, day+120*60000); n != 0 || len(runs) != 0 {
		t.Fatalf("first tick ran %d groups", n)
	}
	// the lunch break and the minutes right after the close do not fire
	for _, now := range []int64{day + 250*60000, closeMS, closeMS + delay - 60000} {
		if n := sched.RunDue(ctx, now); n != 0 {
			t.Fatalf("fired at %s", time.UnixMilli(now).UTC().Format(time.RFC3339))
		}
	}
	// delay after the session close: the stock market fires once, with both instruments
	if n := sched.RunDue(ctx, closeMS+delay); n != 1 || len(runs) != 1 || !slices.Equal(runs[0].symbols, []string{"FCA", "FCB"}) ||
		!slices.Equal(runs[0].statements, []string{ormFin.FinIncome, ormFin.FinValuation}) || runs[0].nowMS != closeMS+delay || refreshes != 1 {
		t.Fatalf("after the close: n=%d runs=%+v refreshes=%d", n, runs, refreshes)
	}
	for _, now := range []int64{closeMS + delay + 60000, day + 20*3600000} {
		if n := sched.RunDue(ctx, now); n != 0 {
			t.Fatalf("fired twice for one close")
		}
	}
	// the around-the-clock market fires once a day after 00:00 UTC
	next := day + finTestDayMS
	if n := sched.RunDue(ctx, next+delay); n != 1 || len(runs) != 2 || !slices.Equal(runs[1].symbols, []string{"BTC/USDT"}) || refreshes != 2 {
		t.Fatalf("24x7 market: n=%d runs=%+v", n, runs)
	}
	// and the stock market again after its next close
	if n := sched.RunDue(ctx, next+420*60000+delay+1); n != 1 || len(runs) != 3 || runs[2].symbols[0] != "FCA" {
		t.Fatalf("second close: n=%d runs=%+v", n, runs)
	}
	// Run stops with its context
	done := make(chan struct{})
	stopCtx, cancel := context.WithCancel(ctx)
	sched.Now = func() int64 { return next + 420*60000 + delay + 2 }
	go func() { sched.Run(stopCtx); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("Run did not stop")
	}
}

func TestInstallFundamentalsOncePerState(t *testing.T) {
	state := engine.NewState()
	InstallFundamentals(&data.RuntimeDeps{
		Env:        &rtenv.Env{},
		Strategies: state, IsolatedSubscriptions: true})
	if state.HasFinSync() {
		t.Fatalf("an isolated subscription generation must not install the hook")
	}
	InstallFundamentals(nil)
	InstallFundamentals(&data.RuntimeDeps{
		Env: &rtenv.Env{},
	})
	InstallFundamentals(&data.RuntimeDeps{
		Env:        &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest))},
		Strategies: state})
	if !state.HasFinSync() {
		t.Fatalf("the hook must be installed")
	}
}

// The plan compiler and the job collector treat fundamentals views as reference data, not as streams.
func TestFinSubsNeedNoDataSource(t *testing.T) {
	ins := &orm.Instrument{ID: 41, Scope: "XF", Symbol: "FDA"}
	catalog := source.NewDataSourceCatalog()
	fin := *strat.FinSub(ormFin.FinIncome, ormFin.FinPeriodTTM, "revenue")
	fin.Ins = ins
	kline := source.Subscription{Source: orm.SeriesSourceKline, Ins: ins, TimeFrame: "1d", WarmupNum: 3}
	plan, err := catalog.CompileSubscriptionPlan(context.Background(), []source.SubscriptionRequest{
		{Subscription: fin, Consumer: "time-series", Required: true},
		{Subscription: kline, Consumer: "time-series", Required: true},
	}, source.SubscriptionPlanOptions{AnchorMS: finTestDate(2024, 1, 1), EndMS: finTestDate(2024, 2, 1)})
	if err != nil {
		t.Fatalf("a fundamentals view must not fail the plan: %v", err)
	}
	if streams := plan.Streams(); len(streams) != 1 || streams[0].Subscription.Source != orm.SeriesSourceKline {
		t.Fatalf("plan streams = %+v", streams)
	}
	// through jobs: the fin view is neither collected nor ensured as a third-party series
	sub := strat.FinSub(ormFin.FinValuation, "", "pe")
	stgy := &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "fin_plan",
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(*strat.StratJob) []*series.DataSub { return []*series.DataSub{sub} },
		},
	}
	job := strat.NewInspectionJob(stgy, nil, ins, "1d", "", nil)
	subs, err := catalog.CollectRuntimeDataSubs(engine.DataJobs([]*strat.StratJob{job}))
	if err != nil || len(subs) != 0 {
		t.Fatalf("runtime data subs = %+v err=%v", subs, err)
	}
	runtime := source.NewSeriesRuntimeWithCatalog(catalog, nil)
	seriesPlan, err := runtime.Plan(engine.DataJobs([]*strat.StratJob{job}), finTestDate(2024, 1, 1), finTestDate(2024, 2, 1))
	if err != nil || seriesPlan.HasSubs() {
		t.Fatalf("series plan: %+v %v", seriesPlan, err)
	}
	if err := runtime.Ensure(context.Background(), seriesPlan); err != nil {
		t.Fatalf("ensure without a strategy state: %v", err)
	}
}

func finRealDBOpen(t *testing.T, env, dbType string) *ormStorage.Storage {
	t.Helper()
	testutil.RequireIntegration(t)
	url := os.Getenv(env)
	if url == "" {
		t.Skipf("set %s to run this test against a real %s", env, dbType)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dir := filepath.Join(os.TempDir(), "banbot-realdb")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		dir = resolved
	}
	dbCfg := &config.DatabaseConfig{Url: url, DbType: dbType, AutoCreate: true, MaxPoolSize: 30}
	storage, err := ormStorage.OpenStorage(ctx, dbCfg, dir)
	if err != nil {
		t.Fatalf("open %s: %v", dbType, err)
	}
	t.Cleanup(storage.Close)
	if err := storage.EnsureSchema(ctx, dbCfg, schemas.RefSteps()); err != nil {
		t.Fatalf("ensure %s schema: %v", dbType, err)
	}
	return storage
}

func finRealDBBackends(t *testing.T, run func(t *testing.T, storage *ormStorage.Storage)) {
	for _, backend := range [][2]string{{"BANBOT_TEST_PG_URL", "timescaledb"}, {"BANBOT_TEST_QDB_URL", "questdb"}} {
		t.Run(backend[1], func(t *testing.T) { run(t, finRealDBOpen(t, backend[0], backend[1])) })
	}
}

func finRealDBSid() int32 {
	return int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
}

func finRealBar(ins *orm.Instrument, startMS int64, warm bool) *orm.DataSeries {
	return &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: ins.ID, TimeFrame: "1d", TimeMS: startMS,
		EndMS: startMS + finTestDayMS, Closed: true, IsWarmUp: warm, Ins: ins,
		Values: map[string]any{"open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0, "volume": 1.0}}
}

// Rows stored with SaveFinReports are loaded through the data layer's loader and read by a job, point-in-time.
func TestRealDBFinStrategyReadsStoredReports(t *testing.T) {
	finRealDBBackends(t, func(t *testing.T, storage *ormStorage.Storage) {
		ctx := context.Background()
		ins := &orm.Instrument{ID: finRealDBSid(), Scope: "XFINT", Symbol: "FRA"}
		blank := &orm.Instrument{ID: ins.ID + 1, Scope: "XFINT", Symbol: "FRB"}
		q1, q1y := finTestDate(2023, 3, 31), finTestDate(2022, 3, 31)
		quarter := func(end, pub int64, revenue, margin float64) *ormFin.FinRow {
			return &ormFin.FinRow{PubMS: pub, PeriodEnd: end, Period: ormFin.FinPeriodQuarter, Currency: "CNY",
				Items: map[string]float64{"revenue": revenue, "net_income": revenue / 10, "vendor_gross_margin": margin}}
		}
		sess, conn, err := storage.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now().UnixMilli()
		if _, err := ormFin.On(sess).SaveFinReports(ctx, ormFin.FinIncome, ins.ID, []*ormFin.FinRow{
			quarter(q1y, finTestDate(2022, 4, 20), 100, 0.31),
			quarter(q1, finTestDate(2023, 4, 20)+1, 150, 0.35), // 1 ms after the end of the 04-19 bar
			quarter(q1, finTestDate(2023, 5, 10), 160, 0.36),   // restatement
		}, now); err != nil {
			t.Fatal(err)
		}
		if _, err := ormFin.On(sess).SaveFinReports(ctx, ormFin.FinValuation, ins.ID, []*ormFin.FinRow{
			{PubMS: finTestDate(2023, 4, 19), PeriodEnd: finTestDate(2023, 4, 18), Period: ormFin.FinPeriodDaily, Currency: "CNY", Items: map[string]float64{"pe": 11}},
			{PubMS: finTestDate(2023, 4, 20), PeriodEnd: finTestDate(2023, 4, 19), Period: ormFin.FinPeriodDaily, Currency: "CNY", Items: map[string]float64{"pe": 12}},
		}, now); err != nil {
			t.Fatal(err)
		}
		conn.Release()

		state := engine.NewState()
		state.Core = core.NewStateWith(core.WithMode(core.ModeBacktest))
		deps := &data.RuntimeDeps{
			Env:        &rtenv.Env{Core: state.Core, Storage: storage},
			Strategies: state, Exchange: &finBareVenue{}}
		InstallFundamentals(deps)
		income := strat.FinSub(ormFin.FinIncome, "", "revenue", "vendor_gross_margin")
		valuation := strat.FinSub(ormFin.FinValuation, "", "pe")
		type seen struct {
			revenue, margin, yoyGrowth, pe float64
			pubMS                          int64
			dataMargin                     any
		}
		got := make(map[int64]seen)
		stgy := &strat.TradeStrat{
			Spec: strat.Spec{
				Name: "fin_realdb",
			},
			Handlers: strat.Handlers{
				OnDataSubs: func(*strat.StratJob) []*series.DataSub {
					return []*series.DataSub{income, valuation}
				},
			},
		}
		stgy.OnData = func(s *strat.StratJob, evt *strat.DataEvent) {
			view := s.Feeds().Fin(income)
			got[evt.TimeMS] = seen{revenue: view.Float("revenue"), margin: view.Float("vendor_gross_margin"),
				yoyGrowth: view.YoYGrowth("revenue"), pe: s.Feeds().Fin(valuation).Float("pe"), pubMS: view.PubMS(),
				dataMargin: s.Data(income).Raw("vendor_gross_margin")}
		}
		jobs := []*strat.StratJob{
			strat.NewInspectionJob(stgy, nil, ins, "1d", "", nil),
			strat.NewInspectionJob(stgy, nil, blank, "1d", "", nil),
		}
		for _, job := range jobs {
			engine.Of(job).BindRuntimeState(state, state.Core, nil)
		}
		// the batch path of a run start: plan + ensure, as the back-test does before its first bar
		runtime := source.NewSeriesRuntime(deps, nil)
		plan, planErr := runtime.Plan(engine.DataJobs(jobs), finTestDate(2023, 4, 10), finTestDate(2023, 5, 30))
		if planErr != nil {
			t.Fatal(planErr)
		}
		if err := runtime.Ensure(ctx, plan); err != nil {
			t.Fatal(err)
		}
		tl := state.FinTimeline("fin_income", ins.ID)
		if tl == nil || tl.Len() != 3 || state.FinTimeline("fin_valuation", ins.ID).Len() != 2 {
			t.Fatalf("timelines loaded from the database: %v", tl)
		}
		if empty := state.FinTimeline("fin_income", blank.ID); empty == nil || empty.Len() != 0 {
			t.Fatalf("an instrument without rows gets an empty timeline")
		}
		for day := finTestDate(2023, 4, 17); day <= finTestDate(2023, 5, 12); day += finTestDayMS {
			for _, job := range jobs {
				evt := finRealBar(job.Ins, day, false)
				fields := engine.Of(job).Eng().SetData(evt)
				engine.Of(job).SetWarmUp(evt.IsWarmUp)
				if job.Ins == ins {
					job.Strat.OnData(job, &strat.DataEvent{DataFields: fields, Role: strat.DataRoleMain, Symbol: evt.Ins})
				}
			}
		}
		if state.FinTimeline("fin_income", ins.ID) != tl {
			t.Fatalf("the first events must read the timelines the run start loaded")
		}
		if s := got[finTestDate(2023, 4, 17)]; s.revenue != 100 || s.margin != 0.31 || !math.IsNaN(s.pe) {
			t.Fatalf("04-17: %+v", s)
		}
		if s := got[finTestDate(2023, 4, 18)]; s.pe != 11 {
			t.Fatalf("04-18 valuation: %+v", s)
		}
		if s := got[finTestDate(2023, 4, 19)]; s.revenue != 100 || s.pe != 12 || s.dataMargin != 0.31 {
			t.Fatalf("a report published 1 ms after the bar end leaked: %+v", s)
		}
		if s := got[finTestDate(2023, 4, 20)]; s.revenue != 150 || s.margin != 0.35 || s.yoyGrowth != 0.5 || s.dataMargin != 0.35 ||
			s.pubMS != finTestDate(2023, 4, 20)+1 {
			t.Fatalf("04-20: %+v", s)
		}
		if s := got[finTestDate(2023, 5, 8)]; s.revenue != 150 {
			t.Fatalf("restatement leaked: %+v", s)
		}
		if s := got[finTestDate(2023, 5, 9)]; s.revenue != 160 || s.margin != 0.36 || s.yoyGrowth != 0.6 || s.pubMS != finTestDate(2023, 5, 10) {
			t.Fatalf("restatement at its publication (the end of the 05-09 bar): %+v", s)
		}
		if view := jobs[1].Feeds().Fin(income); view == nil || view.OK() {
			t.Fatalf("the instrument without rows has an empty view")
		}
	})
}

// EnsureFundamentals downloads through a venue with the capability, honours the watermark and the switches;
// a job's first event syncs, loads and reads what was just downloaded.
func TestRealDBEnsureFundamentals(t *testing.T) {
	finRealDBBackends(t, func(t *testing.T, storage *ormStorage.Storage) {
		ctx := context.Background()
		sid := finRealDBSid()
		ins := &orm.Instrument{ID: sid, Scope: "XFINT", Symbol: fmt.Sprintf("FS%d", sid)}
		fake := &finFakeVenue{reports: finFakeReports()}
		state := engine.NewState()
		state.Core = core.NewStateWith(core.WithMode(core.ModeLive))
		deps := &data.RuntimeDeps{
			Env:        &rtenv.Env{Core: state.Core, Storage: storage},
			Strategies: state, Exchange: fake}
		now := time.Now().UnixMilli()

		// switched off: nothing is requested
		off := *deps
		off.Env = deps.Env.With(nil) // a copy shares the Env pointer: derive its own before overriding
		off.Core = core.NewStateWith(core.WithNetDisable(true))
		if n := EnsureFundamentals(ctx, &off, []*orm.Instrument{ins}, nil, now); n != 0 || fake.callCount() != 0 {
			t.Fatalf("NetDisable: extended=%d calls=%d", n, fake.callCount())
		}
		off.Core = core.NewStateWith(core.WithMode(core.ModeBacktest))
		off.Config = config.NewSpecWithDirs(&config.Config{BTNoKlineDownload: true}, "", "")
		if n := EnsureFundamentals(ctx, &off, []*orm.Instrument{ins}, nil, now); n != 0 || fake.callCount() != 0 {
			t.Fatalf("bt_no_kline_download: extended=%d calls=%d", n, fake.callCount())
		}
		bare := *deps
		bare.Exchange = &finBareVenue{}
		if n := EnsureFundamentals(ctx, &bare, []*orm.Instrument{ins}, nil, now); n != 0 || fake.callCount() != 0 {
			t.Fatalf("venue without the capability: extended=%d", n)
		}
		fake.offline = true
		if n := EnsureFundamentals(ctx, deps, []*orm.Instrument{ins}, nil, now); n != 0 || fake.callCount() != 0 {
			t.Fatalf("offline venue: extended=%d calls=%d", n, fake.callCount())
		}
		fake.offline = false

		// the first sync requests every (statement, period kind) and stores what the venue serves
		statements := []string{ormFin.FinIncome, ormFin.FinValuation}
		if n := EnsureFundamentals(ctx, deps, []*orm.Instrument{ins}, statements, now); n != 1 {
			t.Fatalf("first sync extended %d instruments", n)
		}
		first := fake.callCount()
		if first != 4 { // income: quarter, annual, ttm; valuation: daily
			t.Fatalf("first sync made %d requests: %v", first, fake.calls)
		}
		// a second call inside the interval does not fetch (in-process throttle and stored watermark)
		if n := EnsureFundamentals(ctx, deps, []*orm.Instrument{ins}, statements, now+60000); n != 0 || fake.callCount() != first {
			t.Fatalf("second sync: extended=%d calls=%d", n, fake.callCount())
		}
		sess, conn, err := storage.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Release()
		// the stored watermark alone (another process) also prevents the fetch of what the venue serves; the
		// period kinds it does not serve have no watermark and are asked again
		if res, err := ormFin.SyncFinReports(ctx, sess, fake, ins, ormFin.FinSyncOptions{Statements: statements, NowMS: now + 120000}); err != nil ||
			res.Skipped != 2 || res.Fetched != 0 || len(res.Unsupported) != 2 || fake.callCount() != first+2 {
			t.Fatalf("watermark: %+v %v", res, err)
		}
		rows, err := ormFin.On(sess).ListFinRows(ctx, ormFin.FinIncome, ormFin.FinListOptions{Sids: []int32{sid}})
		if err != nil || len(rows) != 3 {
			t.Fatalf("stored income rows: %d %v", len(rows), err)
		}

		// the fin-down tool: forced, with a per-statement summary; nothing new to write
		report, err := DownFundamentals(ctx, deps, []*orm.Instrument{ins}, FinDownOptions{Statements: statements, Force: true, NowMS: now + 180000})
		if err != nil || report.FirstErr != nil {
			t.Fatalf("down: %v %v", err, report)
		}
		if st := report.Statements[0]; st.Requests != 3 || st.Fetched != 3 || st.Written != 0 || st.Unchanged != 3 || st.Unsupported != 2 || st.Instruments != 1 {
			t.Fatalf("forced income download: %+v", st)
		}
		if st := report.Statements[1]; st.Requests != 1 || st.Unchanged != 1 || st.Written != 0 {
			t.Fatalf("forced valuation download: %+v", st)
		}
		// without --force the fresh watermark skips every request
		calls := fake.callCount()
		report, err = DownFundamentals(ctx, deps, []*orm.Instrument{ins}, FinDownOptions{Statements: statements, NowMS: now + 240000})
		if err != nil || report.Statements[0].Skipped != 1 || report.Statements[0].Fetched != 0 || report.Statements[1].Skipped != 1 ||
			report.Statements[1].Requests != 0 || fake.callCount() != calls+2 {
			t.Fatalf("unforced download: %+v %v", report, err)
		}

		// a job of another instrument: its first event syncs through the installed hook, loads and reads
		sid2 := sid + 7
		ins2 := &orm.Instrument{ID: sid2, Scope: "XFINT", Symbol: fmt.Sprintf("FS%d", sid2)}
		InstallFundamentals(deps)
		sub := strat.FinSub(ormFin.FinIncome, "", "revenue", "vendor_gross_margin")
		stgy := &strat.TradeStrat{
			Spec: strat.Spec{
				Name: "fin_sync",
			},
			Handlers: strat.Handlers{
				OnDataSubs: func(*strat.StratJob) []*series.DataSub { return []*series.DataSub{sub} },
			},
		}
		job := strat.NewInspectionJob(stgy, nil, ins2, "1d", "", nil)
		engine.Of(job).BindRuntimeState(state, state.Core, nil)
		calls = fake.callCount()
		engine.Of(job).Eng().SetData(finRealBar(ins2, finTestDate(2023, 4, 19), true))
		if fake.callCount() != calls+3 {
			t.Fatalf("the first event must sync the statement it reads: %d requests", fake.callCount()-calls)
		}
		view := job.Feeds().Fin(sub)
		if view.Float("revenue") != 110 || view.Float("vendor_gross_margin") != 0.32 {
			t.Fatalf("04-19 after the sync: revenue=%v", view.Float("revenue"))
		}
		engine.Of(job).Eng().SetData(finRealBar(ins2, finTestDate(2023, 4, 20), false))
		if view.Float("revenue") != 150 || view.YoYGrowth("revenue") != 0.5 || job.Data(sub).Float64("vendor_gross_margin") != 0.35 {
			t.Fatalf("04-20 after the sync: revenue=%v", view.Float("revenue"))
		}
		// live: the venue publishes a new quarter; the scheduled sync stores it and the refresh swaps it in
		fake.mu.Lock()
		fake.reports["income/quarter"] = append(fake.reports["income/quarter"], &banexg.FinReport{Statement: banexg.FinIncome,
			Period: "quarter", EndTime: finTestDate(2023, 6, 30), PubTime: finTestDate(2023, 7, 20) + 1, Currency: "CNY",
			Items: map[string]float64{"revenue": 170, "net_income": 17}})
		fake.mu.Unlock()
		sched := NewFinScheduler(deps)
		later := now + 2*finTestDayMS
		sched.RunDue(ctx, later) // the group becomes known
		if n := sched.RunDue(ctx, later+finTestDayMS); n != 1 {
			t.Fatalf("scheduled sync ran %d groups", n)
		}
		engine.Of(job).Eng().SetData(finRealBar(ins2, finTestDate(2023, 7, 19), false))
		if view.Float("revenue") != 150 {
			t.Fatalf("the new quarter is published 1 ms after the 07-19 bar: %v", view.Float("revenue"))
		}
		engine.Of(job).Eng().SetData(finRealBar(ins2, finTestDate(2023, 7, 20), false))
		if view.Float("revenue") != 170 || view.Prev("revenue") != 150 {
			t.Fatalf("the refreshed timeline at the new publication: %v", view.Float("revenue"))
		}
	})
}
