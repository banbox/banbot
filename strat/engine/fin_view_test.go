package engine

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/series"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ormFin "github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banexg/errs"
	ta "github.com/banbox/banta"
)

const finTestDay = int64(86400000)

func finDate(y int, m time.Month, d int) int64 {
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC).UnixMilli()
}

// finFakeStore serves timelines from rows held in memory, like ormStorage.Queries.LoadFinTimelines.
type finFakeStore struct {
	rows  map[string]map[int32][]*ormFin.FinRow
	calls []ormFin.FinLoadOptions
	err   *errs.Error
}

func (f *finFakeStore) add(statement, period string, sid int32, rows ...*ormFin.FinRow) {
	source := ormFin.FinSource(statement, period)
	if f.rows == nil {
		f.rows = make(map[string]map[int32][]*ormFin.FinRow)
	}
	if f.rows[source] == nil {
		f.rows[source] = make(map[int32][]*ormFin.FinRow)
	}
	f.rows[source][sid] = append(f.rows[source][sid], rows...)
}

func (f *finFakeStore) load(_ context.Context, opts ormFin.FinLoadOptions) (map[int32]*ormFin.FinTimeline, *errs.Error) {
	f.calls = append(f.calls, opts)
	if f.err != nil {
		return nil, f.err
	}
	out := make(map[int32]*ormFin.FinTimeline)
	for _, sid := range opts.Sids {
		var rows []*ormFin.FinRow
		for _, row := range f.rows[ormFin.FinSource(opts.Statement, opts.Period)][sid] {
			if opts.ToMS == 0 || row.PubMS <= opts.ToMS {
				rows = append(rows, row)
			}
		}
		if len(rows) == 0 {
			continue
		}
		tl, err := ormFin.BuildFinTimeline(sid, opts.Statement, opts.Period, opts.Fields, rows)
		if err != nil {
			panic(err)
		}
		out[sid] = tl
	}
	return out, nil
}

func finQuarter(end, pub int64, revenue, netIncome float64) *ormFin.FinRow {
	return &ormFin.FinRow{PubMS: pub, PeriodEnd: end, Period: ormFin.FinPeriodQuarter, Currency: "CNY",
		Items: map[string]float64{"revenue": revenue, "net_income": netIncome}}
}

// finObs is what a strategy callback saw on one bar.
type finObs struct {
	endMS                    int64
	ok, warm                 bool
	periodEnd, pubMS         int64
	revenue, prev, yoy, yoyG float64
	dataRevenue              any
	dataPub                  int64
	ready                    bool
}

type finHarness struct {
	state *State
	store *finFakeStore
	job   *strat.StratJob
	sub   *strat.DataSub
	obs   map[int64]finObs
}

// newFinHarness builds a job whose strategy reads the income statement in OnData. Bars are delivered the way
// biz.Trader delivers a main-timeframe bar: SetData, SetWarmUp, then the strategy callback.
func newFinHarness(t *testing.T, coreState *core.State, store *finFakeStore, ins *orm.Instrument) *finHarness {
	t.Helper()
	h := &finHarness{state: NewState(), store: store, obs: make(map[int64]finObs)}
	h.state.Core = coreState
	h.state.SetFinLoader(store.load)
	h.sub = strat.FinSub(ormFin.FinIncome, "", "revenue", "net_income")
	stgy := &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "fin_demo",
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(*strat.StratJob) []*strat.DataSub { return []*strat.DataSub{h.sub} },
		},
	}
	stgy.OnData = func(s *strat.StratJob, evt *strat.DataEvent) {
		view := s.Feeds().Fin(h.sub)
		fields := s.Data(h.sub)
		h.obs[evt.DoneMS] = finObs{endMS: evt.DoneMS, ok: view.OK(), warm: fields.IsWarmUp, periodEnd: view.PeriodEnd(),
			pubMS: view.PubMS(), revenue: view.Float("revenue"), prev: view.Prev("revenue"), yoy: view.YoY("revenue"),
			yoyG: view.YoYGrowth("revenue"), dataRevenue: fields.Raw("revenue"), dataPub: fields.Int64(ormFin.FinColPubMS),
			ready: s.DataHub.AllReady()}
	}
	h.job = jobWith(&strat.StratJob{Strat: stgy, Ins: ins, TimeFrame: "1d"}, strat.Runtime{Host: h.state, Core: coreState})
	Of(h.job).Eng().InitDataHub()
	return h
}

func finBar(ins *orm.Instrument, startMS int64, warm bool) *orm.DataSeries {
	return &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: ins.ID, TimeFrame: "1d", TimeMS: startMS,
		EndMS: startMS + finTestDay, Closed: true, IsWarmUp: warm, Ins: ins,
		Values: map[string]any{"open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0, "volume": 1.0}}
}

// feed delivers the daily bars labelled from..to (inclusive, bar start times).
func (h *finHarness) feed(from, to int64, warm bool) {
	for ts := from; ts <= to; ts += finTestDay {
		evt := finBar(h.job.Ins, ts, warm)
		fields := Of(h.job).Eng().SetData(evt)
		Of(h.job).SetWarmUp(evt.IsWarmUp)
		h.job.Strat.OnData(h.job, &strat.DataEvent{DataFields: fields, Role: strat.DataRoleMain, Symbol: evt.Ins})
	}
}

// at returns what the callback saw on the bar that started at startMS.
func (h *finHarness) at(t *testing.T, startMS int64) finObs {
	t.Helper()
	obs, ok := h.obs[startMS+finTestDay]
	if !ok {
		t.Fatalf("no bar started at %s", time.UnixMilli(startMS).UTC().Format("2006-01-02"))
	}
	return obs
}

var (
	finQ1y22, finQ2y22, finQ3y22, finQ4y22 = finDate(2022, 3, 31), finDate(2022, 6, 30), finDate(2022, 9, 30), finDate(2022, 12, 31)
	finQ1y23                               = finDate(2023, 3, 31)
)

// finStory is one company's income statement history, with the publication edge cases of the tests.
func finStory(store *finFakeStore, sid int32) {
	store.add(ormFin.FinIncome, "", sid,
		finQuarter(finQ1y22, finDate(2022, 4, 20), 100, 10),   // published exactly at the end of the 04-19 bar
		finQuarter(finQ2y22, finDate(2022, 7, 20)+1, 110, 11), // 1 ms after the end of the 07-19 bar
		finQuarter(finQ3y22, finDate(2022, 10, 20)+finTestDay/2, 120, 12),
		finQuarter(finQ4y22, finDate(2023, 1, 20)+finTestDay/2, 130, 13),
		finQuarter(finQ1y23, finDate(2023, 4, 20)+finTestDay/2, 150, 15),
		finQuarter(finQ1y23, finDate(2023, 5, 10)+finTestDay/2, 160, 16), // restates the current period
		finQuarter(finQ1y22, finDate(2023, 5, 15)+finTestDay/2, 80, 8),   // restates the year-ago period
		finQuarter(finQ4y22, finDate(2023, 5, 18)+finTestDay/2, 125, 12), // restates the previous period
	)
}

func TestFinViewNoLookAhead(t *testing.T) {
	ins := &orm.Instrument{ID: 101, Scope: "XT", Symbol: "AAA"}
	store := &finFakeStore{}
	finStory(store, ins.ID)
	h := newFinHarness(t, core.NewStateWith(core.WithMode(core.ModeBacktest)), store, ins)
	h.feed(finDate(2022, 4, 1), finDate(2022, 4, 30), true)
	h.feed(finDate(2022, 5, 1), finDate(2023, 5, 25), false)

	if obs := h.at(t, finDate(2022, 4, 18)); obs.ok || !math.IsNaN(obs.revenue) || obs.dataRevenue != nil || !obs.ready {
		t.Fatalf("before the first publication nothing is visible and the hub is ready: %+v", obs)
	}
	// published exactly at the end of the bar: visible on that bar
	if obs := h.at(t, finDate(2022, 4, 19)); !obs.ok || obs.revenue != 100 || obs.periodEnd != finQ1y22 ||
		obs.pubMS != finDate(2022, 4, 20) || obs.dataRevenue != 100.0 || obs.dataPub != finDate(2022, 4, 20) || !obs.warm || !obs.ready {
		t.Fatalf("report published at the bar end: %+v", obs)
	}
	// published 1 ms after the end of the bar: not on that bar, on the next
	if obs := h.at(t, finDate(2022, 7, 19)); obs.revenue != 100 || obs.periodEnd != finQ1y22 || obs.dataRevenue != 100.0 {
		t.Fatalf("report published 1 ms after the bar end leaked into the bar: %+v", obs)
	}
	if obs := h.at(t, finDate(2022, 7, 20)); obs.revenue != 110 || obs.prev != 100 || obs.periodEnd != finQ2y22 ||
		obs.pubMS != finDate(2022, 7, 20)+1 || obs.dataRevenue != 110.0 {
		t.Fatalf("report must be visible on the bar after its publication: %+v", obs)
	}
	// year-ago comparison once the same quarter of the next year is out
	if obs := h.at(t, finDate(2023, 4, 19)); obs.revenue != 130 || !math.IsNaN(obs.yoy) {
		t.Fatalf("before Q1'23: %+v", obs)
	}
	if obs := h.at(t, finDate(2023, 4, 20)); obs.revenue != 150 || obs.prev != 130 || obs.yoy != 100 || obs.yoyG != 0.5 {
		t.Fatalf("Q1'23 with its year-ago quarter: %+v", obs)
	}
	// a restatement of the current period is visible from its own publication on
	if obs := h.at(t, finDate(2023, 5, 9)); obs.revenue != 150 || obs.pubMS != finDate(2023, 4, 20)+finTestDay/2 {
		t.Fatalf("restatement leaked: %+v", obs)
	}
	if obs := h.at(t, finDate(2023, 5, 10)); obs.revenue != 160 || obs.periodEnd != finQ1y23 ||
		obs.pubMS != finDate(2023, 5, 10)+finTestDay/2 || obs.dataRevenue != 160.0 {
		t.Fatalf("restatement of the current period: %+v", obs)
	}
	// a restatement of an old period never becomes the current report; it changes YoY / Prev from its publication
	if obs := h.at(t, finDate(2023, 5, 14)); obs.yoy != 100 || obs.prev != 130 {
		t.Fatalf("old-period restatements leaked: %+v", obs)
	}
	if obs := h.at(t, finDate(2023, 5, 15)); obs.revenue != 160 || obs.periodEnd != finQ1y23 || obs.yoy != 80 ||
		obs.yoyG != 1 || obs.prev != 130 || obs.dataRevenue != 160.0 || obs.pubMS != finDate(2023, 5, 10)+finTestDay/2 {
		t.Fatalf("restated year-ago quarter: %+v", obs)
	}
	if obs := h.at(t, finDate(2023, 5, 18)); obs.revenue != 160 || obs.prev != 125 || obs.yoy != 80 {
		t.Fatalf("restated previous quarter: %+v", obs)
	}
	// the DataFields series is the sequence of current reports
	series := h.job.Data(h.sub).Series("revenue")
	if series == nil || !slices.Equal(series.Data, []float64{100, 110, 120, 130, 150, 160}) {
		t.Fatalf("revenue series = %v", series)
	}
	if len(store.calls) != 1 || store.calls[0].ToMS != 0 || store.calls[0].FromMS != finDate(2022, 4, 2) {
		t.Fatalf("one load starting at the first event: %+v", store.calls)
	}
}

// A warm-up replayed after an adjustment re-anchor delivers bars that end before bars the job already handled.
func TestFinViewTimeStepsBack(t *testing.T) {
	ins := &orm.Instrument{ID: 102, Scope: "XT", Symbol: "AAB"}
	store := &finFakeStore{}
	finStory(store, ins.ID)
	h := newFinHarness(t, core.NewStateWith(core.WithMode(core.ModeBacktest)), store, ins)
	h.feed(finDate(2022, 4, 1), finDate(2023, 5, 25), false)
	if obs := h.at(t, finDate(2023, 5, 25)); obs.revenue != 160 || obs.yoy != 80 {
		t.Fatalf("end of the first pass: %+v", obs)
	}
	clear(h.obs)
	h.job.DataHub.ResetSid(orm.SeriesSourceKline, ins.ID)
	h.feed(finDate(2022, 7, 10), finDate(2022, 7, 25), true)
	if obs := h.at(t, finDate(2022, 7, 10)); obs.revenue != 100 || obs.periodEnd != finQ1y22 || obs.dataRevenue != 100.0 ||
		obs.dataPub != finDate(2022, 4, 20) || !math.IsNaN(obs.prev) || !math.IsNaN(obs.yoy) || !obs.warm {
		t.Fatalf("a replayed bar saw a report published after its end: %+v", obs)
	}
	if obs := h.at(t, finDate(2022, 7, 19)); obs.revenue != 100 {
		t.Fatalf("replayed 07-19: %+v", obs)
	}
	if obs := h.at(t, finDate(2022, 7, 20)); obs.revenue != 110 || obs.dataRevenue != 110.0 || obs.prev != 100 {
		t.Fatalf("replayed 07-20: %+v", obs)
	}
	if series := h.job.Data(h.sub).Series("revenue"); !slices.Equal(series.Data, []float64{100, 110}) {
		t.Fatalf("the rebuilt series holds only reports published by the replayed time: %v", series.Data)
	}
	// stepping back to before the first publication empties the view
	h.job.DataHub.ResetSid(orm.SeriesSourceKline, ins.ID)
	h.feed(finDate(2022, 4, 5), finDate(2022, 4, 5), true)
	if obs := h.at(t, finDate(2022, 4, 5)); obs.ok || obs.dataRevenue != nil || obs.dataPub != 0 {
		t.Fatalf("before the first publication after a step back: %+v", obs)
	}
	if len(store.calls) != 1 {
		t.Fatalf("stepping back must not query: %d loads", len(store.calls))
	}
}

// Back-test and live publish through the same function; a live refresh swaps timelines under the views.
func TestFinViewBacktestAndLiveSamePath(t *testing.T) {
	run := func(coreState *core.State) (*finHarness, map[int64]finObs) {
		ins := &orm.Instrument{ID: 103, Scope: "XT", Symbol: "AAC"}
		store := &finFakeStore{}
		finStory(store, ins.ID)
		h := newFinHarness(t, coreState, store, ins)
		h.feed(finDate(2022, 4, 1), finDate(2023, 4, 25), false)
		return h, h.obs
	}
	_, bt := run(core.NewStateWith(core.WithMode(core.ModeBacktest)))
	live, lv := run(core.NewStateWith(core.WithMode(core.ModeLive)))
	if len(bt) == 0 || len(bt) != len(lv) {
		t.Fatalf("bars: back-test %d live %d", len(bt), len(lv))
	}
	for end, a := range bt {
		b := lv[end]
		same := a.ok == b.ok && a.periodEnd == b.periodEnd && a.pubMS == b.pubMS && a.dataPub == b.dataPub &&
			(a.revenue == b.revenue || math.IsNaN(a.revenue) && math.IsNaN(b.revenue)) &&
			(a.yoy == b.yoy || math.IsNaN(a.yoy) && math.IsNaN(b.yoy))
		if !same {
			t.Fatalf("bar ending %d differs: back-test %+v live %+v", end, a, b)
		}
	}

	// Live: a sync stores two more rows; one is already public, one is published in the future.
	h := live
	old := h.job.Feeds().Fin(h.sub)
	h.store.add(ormFin.FinIncome, "", 103,
		finQuarter(finQ1y23, finDate(2023, 4, 24)+finTestDay/2, 155, 15),
		finQuarter(finDate(2023, 6, 30), finDate(2023, 7, 20)+finTestDay/2, 170, 17))
	// nothing changes before the refresh
	h.feed(finDate(2023, 4, 26), finDate(2023, 4, 26), false)
	if obs := h.at(t, finDate(2023, 4, 26)); obs.revenue != 150 {
		t.Fatalf("before the refresh: %+v", obs)
	}
	changed, err := h.state.RefreshFundamentals(context.Background())
	if err != nil || changed != 1 {
		t.Fatalf("refresh: changed=%d err=%v", changed, err)
	}
	if again, _ := h.state.RefreshFundamentals(context.Background()); again != 0 {
		t.Fatalf("a refresh without new rows must swap nothing, swapped %d", again)
	}
	h.feed(finDate(2023, 4, 27), finDate(2023, 7, 21), false)
	if h.job.Feeds().Fin(h.sub) != old {
		t.Fatalf("the view pointer must survive a refresh")
	}
	if obs := h.at(t, finDate(2023, 4, 27)); obs.revenue != 155 || obs.pubMS != finDate(2023, 4, 24)+finTestDay/2 ||
		obs.dataRevenue != 155.0 || obs.yoy != 100 {
		t.Fatalf("first bar after the refresh: %+v", obs)
	}
	if obs := h.at(t, finDate(2023, 5, 9)); obs.revenue != 155 {
		t.Fatalf("a later restatement leaked after the refresh: %+v", obs)
	}
	if obs := h.at(t, finDate(2023, 7, 19)); obs.revenue != 160 || obs.periodEnd != finQ1y23 {
		t.Fatalf("the future report leaked after the refresh: %+v", obs)
	}
	if obs := h.at(t, finDate(2023, 7, 20)); obs.revenue != 170 || obs.prev != 160 || obs.yoy != 110 {
		t.Fatalf("the new report at its publication: %+v", obs)
	}
	if series := h.job.Data(h.sub).Series("revenue"); !slices.Equal(series.Data, []float64{100, 110, 120, 130, 150, 155, 160, 170}) {
		t.Fatalf("series after the refresh: %v", series.Data)
	}
}

func TestFinViewTTMCrossInstrumentAndValuation(t *testing.T) {
	own := &orm.Instrument{ID: 104, Scope: "XT", Symbol: "AAD"}
	peer := &orm.Instrument{ID: 105, Scope: "XT", Symbol: "AAE"}
	store := &finFakeStore{}
	finStory(store, own.ID)
	ttm := func(end, pub int64, revenue float64) *ormFin.FinRow {
		return &ormFin.FinRow{PubMS: pub, PeriodEnd: end, Period: ormFin.FinPeriodTTM, Currency: "CNY", Items: map[string]float64{"revenue": revenue}}
	}
	store.add(ormFin.FinIncome, ormFin.FinPeriodTTM, own.ID,
		ttm(finQ4y22, finDate(2023, 1, 20)+finTestDay/2, 460), ttm(finQ1y23, finDate(2023, 4, 20)+finTestDay/2, 510))
	store.add(ormFin.FinIncome, "", peer.ID, finQuarter(finQ4y22, finDate(2023, 2, 1)+1, 900, 90))
	val := func(day int64, pe float64) *ormFin.FinRow {
		return &ormFin.FinRow{PubMS: day + finTestDay, PeriodEnd: day, Period: ormFin.FinPeriodDaily, Currency: "CNY",
			Items: map[string]float64{"pe": pe, "float_shares": 1e9}}
	}
	store.add(ormFin.FinValuation, "", own.ID, val(finDate(2023, 1, 30), 11), val(finDate(2023, 1, 31), 12), val(finDate(2023, 2, 1), 13))

	state := NewState()
	state.SetFinLoader(store.load)
	subTTM := strat.FinSub(ormFin.FinIncome, ormFin.FinPeriodTTM, "revenue")
	subPeer := strat.FinSub(ormFin.FinIncome, "", "revenue")
	subPeer.Ins = peer
	subVal := strat.FinSub(ormFin.FinValuation, "", "pe", "float_shares")
	subRep := strat.FinSub(ormFin.FinIncome, "")
	stgy := &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "fin_multi",
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(*strat.StratJob) []*strat.DataSub {
				return []*strat.DataSub{subTTM, subPeer, subVal, subRep}
			},
		},
	}
	job := jobWith(&strat.StratJob{Strat: stgy, Ins: own, TimeFrame: "1d"}, strat.Runtime{Host: state})
	Of(job).Eng().InitDataHub()
	step := func(day int64) { Of(job).Eng().SetData(finBar(own, day, false)) }

	step(finDate(2023, 1, 31)) // ends 02-01 00:00
	if v := job.Feeds().Fin(subTTM); v.Float("revenue") != 460 || v.Period() != ormFin.FinPeriodTTM || v.PeriodEnd() != finQ4y22 {
		t.Fatalf("ttm view: %v %s", v.Float("revenue"), v.Period())
	}
	if v := job.Feeds().Fin(subPeer); v.OK() || v.Instrument() != peer || job.Data(subPeer) == nil || job.Data(subPeer).Has("revenue") {
		t.Fatalf("the peer's report is published 1 ms after this bar")
	}
	// the snapshot of 01-31 is published at the end of this bar; the one of 02-01 a day later
	if v := job.Feeds().Fin(subVal); v.Float("pe") != 12 || v.Currency() != "CNY" || v.Period() != ormFin.FinPeriodDaily ||
		!v.Fresh(finTestDay) || v.AgeMS(v.NowMS()) != 0 {
		t.Fatalf("valuation view: pe=%v", v.Float("pe"))
	}
	step(finDate(2023, 2, 1))
	if v := job.Feeds().Fin(subPeer); v.Float("revenue") != 900 || job.Data(subPeer).Float64("revenue") != 900 || job.Data(subPeer).Symbol != "AAE" {
		t.Fatalf("cross-instrument view: %v", v.Float("revenue"))
	}
	if v := job.Feeds().Fin(subVal); v.Float("pe") != 13 || v.Prev("pe") != 12 || v.Lag(2, "pe") != 11 {
		t.Fatalf("valuation after a day: pe=%v prev=%v lag2=%v", v.Float("pe"), v.Prev("pe"), v.Lag(2, "pe"))
	}
	step(finDate(2023, 3, 20))
	if v := job.Feeds().Fin(subVal); v.Fresh(30*finTestDay) || !v.Fresh(60*finTestDay) || v.AgeMS(v.NowMS()) != 47*finTestDay {
		t.Fatalf("staleness: age=%d", job.Feeds().Fin(subVal).AgeMS(job.Feeds().Fin(subVal).NowMS()))
	}
	// a view declared without fields carries the statement's standard fields
	rep := job.Feeds().Fin(subRep)
	if rep == job.Feeds().Fin(subTTM) || rep.Field("revenue") < 0 || rep.Field("no_such_field") != -1 || rep.Float("revenue") != 130 ||
		!math.IsNaN(rep.Float("no_such_field")) || !slices.Equal(rep.Fields(), ormFin.FinStdFields(ormFin.FinIncome)) {
		t.Fatalf("default-field view: %v", rep.Fields())
	}
	// typed index accessors agree with the named ones
	idx := rep.Field("revenue")
	if rep.At(idx) != 130 || rep.PrevAt(idx) != 120 || rep.GrowthAt(idx) != rep.Growth("revenue") || rep.LagAt(1, idx) != 120 ||
		!math.IsNaN(rep.YoYAt(idx)) || !math.IsNaN(rep.YoYGrowthAt(idx)) || !math.IsNaN(rep.At(99)) {
		t.Fatalf("typed accessors")
	}
	if job.Data(subRep) != rep.Data() || job.Data(subRep).Int64(ormFin.FinColPeriodEnd) != finQ4y22 ||
		job.Data(subRep).String(ormFin.FinColPeriod) != ormFin.FinPeriodQuarter || job.Data(subRep).String(ormFin.FinColCurrency) != "CNY" {
		t.Fatalf("DataFields of the view: %v", job.Data(subRep).RawValues())
	}
	// nil-safe
	var none *strat.FinView
	if none.OK() || !math.IsNaN(none.Float("x")) || none.PubMS() != 0 || none.Fresh(1) || none.AgeMS(5) != -1 || none.Data() != nil {
		t.Fatalf("nil view")
	}
	if job.Feeds().Fin(strat.FinSub(ormFin.FinBalance, "")) != nil || job.Feeds().Fin(nil) != nil {
		t.Fatalf("an undeclared view must be nil")
	}
	// one query per statement view, whatever the number of jobs
	if len(store.calls) != 3 {
		t.Fatalf("loads = %d: %+v", len(store.calls), store.calls)
	}
}

// A strategy with OnBar and no OnData never gets SetData for its main bar: InitBar advances its views.
func TestFinViewAdvancesOnInitBar(t *testing.T) {
	ins := &orm.Instrument{ID: 106, Scope: "XT", Symbol: "AAF"}
	store := &finFakeStore{}
	finStory(store, ins.ID)
	state := NewState()
	state.SetFinLoader(store.load)
	sub := strat.FinSub(ormFin.FinIncome, "", "revenue")
	stgy := &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "fin_onbar",
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(*strat.StratJob) []*strat.DataSub { return []*strat.DataSub{sub} },
			OnBar:      func(*strat.StratJob) {},
		},
	}
	job := jobWith(&strat.StratJob{Strat: stgy, Ins: ins, TimeFrame: "1d", Env: &ta.BarEnv{}}, strat.Runtime{Host: state})
	Of(job).Eng().InitDataHub()
	bar := func(day int64, warm bool) float64 {
		job.Env.TimeStop = day + finTestDay
		Of(job).SetWarmUp(warm)
		Of(job).Eng().InitBar(nil)
		return job.Feeds().Fin(sub).Float("revenue")
	}
	if got := bar(finDate(2022, 7, 19), true); got != 100 {
		t.Fatalf("07-19: %v", got)
	}
	if !job.Data(sub).IsWarmUp {
		t.Fatalf("the warm-up flag of the bar must reach the view")
	}
	if got := bar(finDate(2022, 7, 20), false); got != 110 || job.Data(sub).IsWarmUp {
		t.Fatalf("07-20: %v", got)
	}
}

func TestFinSubsAreNotFeedSubscriptions(t *testing.T) {
	ins := &orm.Instrument{ID: 107, Scope: "XT", Symbol: "AAG"}
	other := &orm.Instrument{ID: 108, Scope: "XT", Symbol: "AAH"}
	fin := strat.FinSub(ormFin.FinIncome, ormFin.FinPeriodTTM, "revenue", "revenue", " net_income ")
	ref := strat.FinSub(ormFin.FinValuation, "")
	ref.Ins = other
	funding := &strat.DataSub{Source: "funding_rate", TimeFrame: "8h"}
	stgy := &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "fin_subs",
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(*strat.StratJob) []*strat.DataSub { return []*strat.DataSub{fin, funding, ref} },
		},
	}
	job := &strat.StratJob{Strat: stgy, Ins: ins, TimeFrame: "1d"}
	feed := strat.CollectDataSubs(job)
	if len(feed) != 1 || feed[0].Source != "funding_rate" {
		t.Fatalf("feed subscriptions = %+v", feed)
	}
	views := strat.CollectFinSubs(job)
	if len(views) != 2 || views[0].Source != "fin_income.ttm" || views[0].Ins != ins || views[0].TimeFrame != ormFin.FinTimeFrame ||
		!slices.Equal(views[0].Fields, []string{"revenue", "net_income"}) || views[1].Source != "fin_valuation" || views[1].Ins != other {
		t.Fatalf("fin subscriptions = %+v", views)
	}
	if fin.Frequency != orm.FrequencyEvent || !strat.IsFinSub(fin) || strat.IsFinSub(funding) || strat.IsFinSub(nil) {
		t.Fatalf("FinSub declaration")
	}
	if _, err := orm.NormalizeSubscription(*views[0]); err != nil {
		t.Fatalf("a bound FinSub is a valid subscription declaration: %v", err)
	}
	for _, bad := range [][2]string{{"incme", ""}, {ormFin.FinBalance, ormFin.FinPeriodTTM}, {ormFin.FinValuation, ormFin.FinPeriodQuarter}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatalf("FinSub(%q, %q) must panic", bad[0], bad[1])
				}
			}()
			strat.FinSub(bad[0], bad[1])
		}()
	}
	// a job without a State has empty views instead of failing
	stgy.OnDataSubs = func(*strat.StratJob) []*strat.DataSub { return []*strat.DataSub{fin, ref} }
	Of(job).Eng().InitDataHub()
	Of(job).Eng().SetData(finBar(ins, finDate(2023, 1, 2), false))
	if v := job.Feeds().Fin(fin); v == nil || v.OK() || !math.IsNaN(v.Float("revenue")) || v.Field("revenue") != 0 {
		t.Fatalf("stateless view")
	}
	if job.Data(fin) == nil || job.Data(fin).Has("revenue") || !job.DataHub.AllReady() {
		t.Fatalf("an empty view exists in the hub and does not block AllReady")
	}
}

// Timelines are shared between jobs and accounts, loaded in batches, and reloaded only when a view grows.
func TestFinStoreSharingAndLoads(t *testing.T) {
	a := &orm.Instrument{ID: 111, Scope: "XT", Symbol: "ABA"}
	b := &orm.Instrument{ID: 112, Scope: "XT", Symbol: "ABB"}
	c := &orm.Instrument{ID: 113, Scope: "XT", Symbol: "ABC"}
	store := &finFakeStore{}
	finStory(store, a.ID)
	finStory(store, b.ID)
	state := NewState()
	state.Core = core.NewStateWith(core.WithMode(core.ModeBacktest))
	state.SetFinLoader(store.load)
	var synced [][]series.FinDemand
	var loadsAtSync []int
	state.SetFinSync(func(_ context.Context, demands []series.FinDemand) {
		loadsAtSync = append(loadsAtSync, len(store.calls))
		synced = append(synced, demands)
	})
	if !state.HasFinSync() {
		t.Fatalf("HasFinSync")
	}
	newJob := func(ins *orm.Instrument, account string, fields ...string) (*strat.StratJob, *strat.DataSub) {
		sub := strat.FinSub(ormFin.FinIncome, "", fields...)
		stgy := &strat.TradeStrat{
			Spec: strat.Spec{
				Name:      "fin_share",
				WarmupNum: 10,
			},
			Handlers: strat.Handlers{
				OnDataSubs: func(*strat.StratJob) []*strat.DataSub { return []*strat.DataSub{sub} },
			},
		}
		job := jobWith(&strat.StratJob{Strat: stgy, Ins: ins, TimeFrame: "1d", Account: account}, strat.Runtime{Host: state})
		Of(job).Eng().InitDataHub()
		return job, sub
	}
	jobA1, subA1 := newJob(a, "acc1", "revenue")
	jobA2, subA2 := newJob(a, "acc2", "revenue")
	jobB, subB := newJob(b, "acc1", "revenue")
	start, end := finDate(2022, 8, 1), finDate(2022, 12, 1)
	if err := LoadJobFundamentals(context.Background(), []*strat.StratJob{jobA1, jobA2, jobB, nil}, start, end); err != nil {
		t.Fatal(err)
	}
	if len(store.calls) != 1 || !slices.Equal(store.calls[0].Sids, []int32{111, 112}) || store.calls[0].ToMS != end ||
		store.calls[0].FromMS != start-10*finTestDay || !slices.Equal(store.calls[0].Fields, []string{"revenue"}) {
		t.Fatalf("batch load: %+v", store.calls)
	}
	if len(synced) != 1 || len(synced[0]) != 2 || synced[0][0].Ins != a || !slices.Equal(synced[0][1].Statements, []string{ormFin.FinIncome}) {
		t.Fatalf("sync demands: %+v", synced)
	}
	for _, job := range []*strat.StratJob{jobA1, jobA2, jobB} {
		Of(job).Eng().SetData(finBar(job.Ins, finDate(2022, 8, 1), false))
	}
	if len(store.calls) != 1 {
		t.Fatalf("the first events must not load again: %d", len(store.calls))
	}
	tlA := state.FinTimeline("fin_income", a.ID)
	if tlA == nil || jobA1.Feeds().Fin(subA1).Timeline() != tlA || jobA2.Feeds().Fin(subA2).Timeline() != tlA || jobB.Feeds().Fin(subB).Timeline() == tlA {
		t.Fatalf("jobs and accounts must share one timeline per instrument")
	}
	// rows published after the end of the back-test are not even loaded
	if tlA.LastPubMS() != finDate(2022, 10, 20)+finTestDay/2 || jobA1.Feeds().Fin(subA1).Float("revenue") != 110 {
		t.Fatalf("window: last pub %d", tlA.LastPubMS())
	}
	// a job added later (pair refresh) loads only its own instrument; an instrument without rows is empty
	jobC, subC := newJob(c, "acc1", "revenue")
	Of(jobC).Eng().SetData(finBar(c, finDate(2022, 8, 2), false))
	if len(store.calls) != 2 || !slices.Equal(store.calls[1].Sids, []int32{113}) || len(synced) != 2 || synced[1][0].Ins != c {
		t.Fatalf("incremental load: %+v", store.calls)
	}
	if v := jobC.Feeds().Fin(subC); v == nil || v.OK() || jobA1.Feeds().Fin(subA1).Timeline() != tlA {
		t.Fatalf("an instrument without rows has an empty view and nothing else is reloaded")
	}
	// a view that needs another field reloads the statement view; the other jobs move to the new timeline
	jobA3, subA3 := newJob(a, "acc3", "net_income")
	Of(jobA3).Eng().SetData(finBar(a, finDate(2022, 8, 2), false))
	if len(store.calls) != 3 || !slices.Equal(store.calls[2].Sids, []int32{111, 112, 113}) ||
		!slices.Equal(store.calls[2].Fields, []string{"revenue", "net_income"}) || len(synced) != 2 {
		t.Fatalf("field growth: %+v", store.calls[len(store.calls)-1])
	}
	Of(jobA1).Eng().SetData(finBar(a, finDate(2022, 8, 2), false))
	if next := state.FinTimeline("fin_income", a.ID); next == tlA || jobA1.Feeds().Fin(subA1).Timeline() != next || jobA3.Feeds().Fin(subA3).Timeline() != next ||
		jobA1.Feeds().Fin(subA1).Float("revenue") != 110 || jobA3.Feeds().Fin(subA3).Float("net_income") != 11 ||
		!math.IsNaN(jobA1.Feeds().Fin(subA1).Float("net_income")) {
		t.Fatalf("views after a reload")
	}
	if !slices.Equal(loadsAtSync, []int{0, 1}) {
		t.Fatalf("new instruments are synced before they are loaded: %v", loadsAtSync)
	}
	demands := state.FinDemands()
	if len(demands) != 3 || demands[2].Ins != c || !slices.Equal(demands[0].Statements, []string{ormFin.FinIncome}) {
		t.Fatalf("demands: %+v", demands)
	}
	// a failed load fails a back-test
	store.err = errs.NewMsg(core.ErrDbReadFail, "down")
	jobD, _ := newJob(&orm.Instrument{ID: 114, Scope: "XT", Symbol: "ABD"}, "acc1", "revenue")
	func() {
		defer func() {
			if recover() == nil {
				t.Fatalf("a back-test must not run without the fundamentals it declared")
			}
		}()
		Of(jobD).Eng().SetData(finBar(jobD.Ins, finDate(2022, 8, 2), false))
	}()
	if _, err := state.RefreshFundamentals(context.Background()); err == nil || state.FinTimeline("fin_income", a.ID) == nil {
		t.Fatalf("a failed refresh keeps the loaded timelines")
	}
	// live retries on the next event instead
	state.Core = core.NewStateWith(core.WithMode(core.ModeLive))
	Of(jobD).Eng().SetData(finBar(jobD.Ins, finDate(2022, 8, 3), false))
	store.err = nil
	Of(jobD).Eng().SetData(finBar(jobD.Ins, finDate(2022, 8, 4), false))
	if !Of(jobD).Eng().FinBound() || Of(jobD).Eng().FinViews() != 1 {
		t.Fatalf("live must bind once the storage answers again")
	}
	state.Reset()
	if state.FinTimeline("fin_income", a.ID) != nil || len(state.FinDemands()) != 0 {
		t.Fatalf("Reset must drop the timelines")
	}
}

func finBenchJob(tb testing.TB, withFin bool) (*strat.StratJob, int64) {
	ins := &orm.Instrument{ID: 121, Scope: "XT", Symbol: "ACA"}
	store := &finFakeStore{}
	finStory(store, ins.ID)
	store.add(ormFin.FinValuation, "", ins.ID, &ormFin.FinRow{PubMS: finDate(2023, 5, 2), PeriodEnd: finDate(2023, 5, 1),
		Period: ormFin.FinPeriodDaily, Items: map[string]float64{"pe": 10}})
	state := NewState()
	state.SetFinLoader(store.load)
	stgy := &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "fin_bench",
		},
	}
	if withFin {
		subs := []*strat.DataSub{strat.FinSub(ormFin.FinIncome, "", "revenue"), strat.FinSub(ormFin.FinValuation, "", "pe")}
		stgy.OnDataSubs = func(*strat.StratJob) []*strat.DataSub { return subs }
	}
	job := jobWith(&strat.StratJob{Strat: stgy, Ins: ins, TimeFrame: "1m"}, strat.Runtime{Host: state})
	Of(job).Eng().InitDataHub()
	start := finDate(2023, 6, 1)
	Of(job).Eng().AdvanceFin(start, false)
	if withFin != (Of(job).Eng().FinViews() == 2) {
		tb.Fatalf("views = %d", Of(job).Eng().FinViews())
	}
	return job, start
}

// The per-bar path of a job with fundamentals views, and of one without, must not allocate.
func TestFinViewAdvanceDoesNotAllocate(t *testing.T) {
	job, now := finBenchJob(t, true)
	view := job.Feeds().Fin(job.Strat.OnDataSubs(job)[0])
	idx := view.Field("revenue")
	var sum float64
	if allocs := testing.AllocsPerRun(1000, func() {
		now += 60000
		Of(job).Eng().AdvanceFin(now, false)
		sum += view.At(idx) + view.YoYGrowthAt(idx) + view.Float("revenue")
	}); allocs != 0 {
		t.Fatalf("advancing two views allocated %v times per bar", allocs)
	}
	if sum == 0 || view.NowMS() != now {
		t.Fatalf("the views were not read")
	}
	plain, now := finBenchJob(t, false)
	if !Of(plain).Eng().FinUnbound() {
		t.Fatalf("a job without fundamentals must share the empty state")
	}
	evt := finBar(plain.Ins, now, false)
	Of(plain).Eng().SetData(evt)
	base := testing.AllocsPerRun(200, func() { evt.TimeMS += finTestDay; evt.EndMS += finTestDay; plain.DataHub.Set(evt) })
	evt.TimeMS, evt.EndMS = evt.TimeMS+finTestDay, evt.EndMS+finTestDay
	if allocs := testing.AllocsPerRun(200, func() { evt.TimeMS += finTestDay; evt.EndMS += finTestDay; Of(plain).Eng().SetData(evt) }); allocs > base {
		t.Fatalf("SetData of a job without fundamentals allocates %v, the hub alone %v", allocs, base)
	}
}

// BenchmarkFinViewAdvance is the per-bar cost of a job with two views while nothing new is published.
func BenchmarkFinViewAdvance(b *testing.B) {
	job, now := finBenchJob(b, true)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		now += 60000
		Of(job).Eng().AdvanceFin(now, false)
	}
}

// BenchmarkFinViewAdvanceNone is the per-bar cost for a job without fundamentals subscriptions.
func BenchmarkFinViewAdvanceNone(b *testing.B) {
	job, now := finBenchJob(b, false)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		now += 60000
		if !Of(job).Eng().FinUnbound() {
			Of(job).Eng().AdvanceFin(now, false)
		}
	}
}

// BenchmarkFinViewRead is a typed read of the current report and its year-ago growth.
func BenchmarkFinViewRead(b *testing.B) {
	job, _ := finBenchJob(b, true)
	view := job.Feeds().Fin(job.Strat.OnDataSubs(job)[0])
	idx := view.Field("revenue")
	var sum float64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sum += view.At(idx) + view.YoYGrowthAt(idx)
	}
	_ = sum
}
