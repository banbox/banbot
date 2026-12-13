package data

import (
	"math"
	"math/rand"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"

	ta "github.com/banbox/banta"
)

const (
	adjMinMS   = int64(60_000)
	adjBaseMS  = int64(1_700_000_100_000) / 300_000 * 300_000
	adjWarmIdx = 60  // the run starts here
	adjExIdx   = 100 // ex-date / roll
	adjLateIdx = 110 // a fresh run starts here
	adjEndIdx  = 160
)

func adjBarMS(idx int) int64 { return adjBaseMS + int64(idx)*adjMinMS }

// adjRawBars is a stored raw 1m history whose price drops to priceRatio of itself at the ex bar (and whose
// volume grows by shareRatio): what a split or a roll looks like in unadjusted data.
func adjRawBars(sid int32, seed int64, priceRatio, shareRatio float64) []*orm.DataSeries {
	rng := rand.New(rand.NewSource(seed))
	rows := make([]*orm.DataSeries, 0, adjEndIdx)
	price := 100.0
	for i := 0; i < adjEndIdx; i++ {
		open := price
		price += rng.Float64()*2 - 1
		vol := 100 + rng.Float64()*50
		scale, volScale := 1.0, 1.0
		if i >= adjExIdx {
			scale, volScale = priceRatio, shareRatio
		}
		rows = append(rows, &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: sid, TimeMS: adjBarMS(i),
			EndMS: adjBarMS(i + 1), TimeFrame: "1m", Closed: true, Values: map[string]any{
				"open": open * scale, "high": (max(open, price) + 0.5) * scale, "low": (min(open, price) - 0.5) * scale,
				"close": price * scale, "volume": vol * volScale, orm.FieldAmount: price * vol,
			}})
	}
	return rows
}

// adjWarmReader serves the warm-up window from the raw history: 1m as stored, 5m aggregated from it.
func adjWarmReader(raw []*orm.DataSeries) func(string, int64, int) ([]*orm.DataSeries, *errs.Error) {
	return func(tf string, endMS int64, limit int) ([]*orm.DataSeries, *errs.Error) {
		var rows []*orm.DataSeries
		switch tf {
		case "1m":
			for _, row := range raw {
				if row.TimeMS < endMS {
					rows = append(rows, row)
				}
			}
		case "5m":
			for i := 0; i+5 <= len(raw) && raw[i+4].TimeMS < endMS; i += 5 {
				first := raw[i]
				vals := map[string]any{"open": first.Values["open"], "close": raw[i+4].Values["close"]}
				high, low, vol, amount := math.Inf(-1), math.Inf(1), 0.0, 0.0
				for _, row := range raw[i : i+5] {
					high = max(high, row.Values["high"].(float64))
					low = min(low, row.Values["low"].(float64))
					vol += row.Values["volume"].(float64)
					amount += row.Values[orm.FieldAmount].(float64)
				}
				vals["high"], vals["low"], vals["volume"], vals[orm.FieldAmount] = high, low, vol, amount
				rows = append(rows, &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: first.Sid, TimeMS: first.TimeMS,
					EndMS: first.TimeMS + 5*adjMinMS, TimeFrame: "5m", Closed: true, Values: vals})
			}
		}
		if limit > 0 && len(rows) > limit {
			rows = rows[len(rows)-limit:]
		}
		return rows, nil
	}
}

type adjRec struct {
	TF                          string
	TimeMS                      int64
	Warm                        bool
	Close, Volume, Factor       float64
	SMA, Highest, VolSMA, HubMA float64
}

// adjRun is a small strategy runtime around feeders: per instrument and timeframe an indicator environment (a
// rolling mean, a rolling maximum, a volume mean) and a DataHub view, one job per instrument holding price
// levels, and an order book of every bar the strategy would have traded on.
type adjRun struct {
	t       *testing.T
	deps    *RuntimeDeps
	state   *strat.State
	jobs    map[int32]*strat.StratJob
	feeders map[int32]*SeriesFeeder
	recs    map[int32][]adjRec
	orders  map[int32][]int64
	events  []*orm.AdjEvent
	envEnds []*orm.DataSeries
	// slAtReplay is the stop-loss of the job when the first replayed bar arrives
	slAtReplay map[int32]float64
	started    bool
}

func newAdjRun(t *testing.T, live bool) *adjRun {
	state := strat.NewState()
	state.BindRuntimeOrders(ormo.NewOrderState())
	coreState := core.NewStateWith(core.WithMode(core.ModeBy(!live, live)))
	r := &adjRun{t: t, state: state, jobs: map[int32]*strat.StratJob{}, feeders: map[int32]*SeriesFeeder{},
		recs: map[int32][]adjRec{}, orders: map[int32][]int64{}, slAtReplay: map[int32]float64{}}
	symbols := catalog.NewCatalogForVenue("test")
	symbols.Cache(adjInsA)
	symbols.Cache(adjInsB)
	r.deps = &RuntimeDeps{
		Env:        &rtenv.Env{Core: coreState, Clock: btime.NewClockState(!live, nil), Symbols: symbols},
		Strategies: state}
	return r
}

func (r *adjRun) add(ins *orm.Instrument, raw []*orm.DataSeries, line *orm.FactorLine, mode int) *SeriesFeeder {
	job := &strat.StratJob{Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "s",
		},
	}, Ins: ins, TimeFrame: "1m", Account: "acc",
		LongSLPrice: 90, LongTPPrice: 120, DataHub: strat.NewDataHub()}
	r.jobs[ins.ID] = job
	r.state.SetJobMap("acc", strat.Key(ins, "1m"), map[string]*strat.StratJob{"s": job})
	for _, tf := range []string{"1m", "5m"} {
		r.state.SetEnv(strat.Key(ins, tf), &ta.BarEnv{TimeFrame: tf, TFMSecs: int64(tfSecsOf(tf)) * 1000, Symbol: ins.Symbol})
	}
	feeder := &SeriesFeeder{Feeder: Feeder{
		Instrument: ins,
		deps:       r.deps,
		States:     []*pipeline.BarAssembler{{TimeFrame: "1m", TFSecs: 60}, {TimeFrame: "5m", TFSecs: 300}},
		tfBars:     make(map[string][]*orm.DataSeries),
		readWarm:   adjWarmReader(raw),
		adjust:     feederAdjust{line: line, mode: mode, appliedMS: math.MinInt64, live: r.deps.isLive()},
		OnAdjEvent: func(evt *orm.AdjEvent) { r.events = append(r.events, evt) },
		OnEnvEnd:   func(evt *orm.DataSeries) { r.envEnds = append(r.envEnds, evt) },
	}}
	feeder.CallBack = func(evt *orm.DataSeries) { r.onBar(ins, job, evt) }
	r.feeders[ins.ID] = feeder
	return feeder
}

func tfSecsOf(tf string) int {
	if tf == "5m" {
		return 300
	}
	return 60
}

func (r *adjRun) onBar(ins *orm.Instrument, job *strat.StratJob, evt *orm.DataSeries) {
	t := r.t
	env, _ := r.state.Env(strat.Key(ins, evt.TimeFrame))
	val := func(key string) float64 {
		num, err := evt.FloatValue(key)
		if err != nil {
			t.Fatalf("%s %s %d: %v", ins.Symbol, evt.TimeFrame, evt.TimeMS, err)
		}
		return num
	}
	if err := env.OnBar(evt.TimeMS, val("open"), val("high"), val("low"), val("close"), val("volume"), 0, 0, 0); err != nil {
		t.Fatalf("env rejected a bar (it was not reset before the replay?): %v", err)
	}
	view := job.DataHub.Set(evt)
	hubMA := math.NaN()
	if view != nil && view.Series("close") != nil {
		hubMA = ta.SMA(view.Series("close"), 5).Get(0)
	}
	rec := adjRec{TF: evt.TimeFrame, TimeMS: evt.TimeMS, Warm: evt.IsWarmUp, Close: val("close"), Volume: val("volume"),
		Factor: evt.AdjFactor(), SMA: ta.SMA(env.Close, 5).Get(0), Highest: ta.Highest(env.High, 8).Get(0),
		VolSMA: ta.SMA(env.Volume, 5).Get(0), HubMA: hubMA}
	r.recs[ins.ID] = append(r.recs[ins.ID], rec)
	if evt.IsWarmUp {
		if _, seen := r.slAtReplay[ins.ID]; r.started && !seen {
			r.slAtReplay[ins.ID] = job.LongSLPrice
		}
		return
	}
	// the strategy trades on every bar that is not a warm-up bar
	if evt.TimeFrame == "1m" {
		r.orders[ins.ID] = append(r.orders[ins.ID], evt.TimeMS)
	}
}

func (r *adjRun) warm(idx int) {
	for _, feeder := range r.feeders {
		if _, _, err := feeder.WarmTfs(adjBarMS(idx), map[string]int{"1m": 30, "5m": 10}, nil); err != nil {
			r.t.Fatal(err)
		}
	}
	r.started = true
}

func (r *adjRun) feed(sid int32, rows []*orm.DataSeries) {
	if _, err := r.feeders[sid].onNewData(adjMinMS, rows); err != nil {
		r.t.Fatalf("feed %d: %v", rows[0].TimeMS, err)
	}
}

// live returns the non-warm records of sid at or after the bar idx.
func (r *adjRun) liveFrom(sid int32, idx int) []adjRec {
	var out []adjRec
	for _, rec := range r.recs[sid] {
		if !rec.Warm && rec.TimeMS >= adjBarMS(idx) {
			out = append(out, rec)
		}
	}
	return out
}

func (r *adjRun) replayed(sid int32) int {
	num, started := 0, false
	for _, rec := range r.recs[sid] {
		if !rec.Warm {
			started = true
		} else if started {
			num++
		}
	}
	return num
}

func adjSameRecs(t *testing.T, name string, got, want []adjRec) {
	t.Helper()
	if len(got) != len(want) || len(want) == 0 {
		t.Fatalf("%s: %d records, want %d", name, len(got), len(want))
	}
	same := func(a, b float64) bool {
		return (math.IsNaN(a) && math.IsNaN(b)) || math.Abs(a-b) <= 1e-9*math.Max(1, math.Abs(b))
	}
	for i := range want {
		g, w := got[i], want[i]
		if g.TF != w.TF || g.TimeMS != w.TimeMS || !same(g.Close, w.Close) || !same(g.Volume, w.Volume) ||
			!same(g.Factor, w.Factor) || !same(g.SMA, w.SMA) || !same(g.Highest, w.Highest) ||
			!same(g.VolSMA, w.VolSMA) || !same(g.HubMA, w.HubMA) {
			t.Fatalf("%s: record %d differs:\n got %+v\nwant %+v", name, i, g, w)
		}
	}
}

var (
	adjInsA = &orm.Instrument{ID: 7, Scope: "test", Asset: "stock", Kind: orm.KindSpot, Symbol: "AAA", Base: "AAA", Quote: "USD"}
	adjInsB = &orm.Instrument{ID: 8, Scope: "test", Asset: "stock", Kind: orm.KindSpot, Symbol: "BBB", Base: "BBB", Quote: "USD"}
)

func adjSplitLine() *orm.FactorLine {
	return orm.NewFactorLine(7, []orm.AdjPoint{{StartMS: adjBarMS(adjExIdx), Factor: 2, Share: 2}})
}

// freshRunAfter is the reference: a run that starts after the ex-date and so never sees the factor change.
func freshRunAfter(t *testing.T, live bool, rawA []*orm.DataSeries, line *orm.FactorLine, mode int) []adjRec {
	fresh := newAdjRun(t, live)
	fresh.add(adjInsA, rawA, line, mode)
	fresh.warm(adjLateIdx)
	for i := adjLateIdx; i < adjEndIdx; i++ {
		fresh.feed(7, rawA[i:i+1])
	}
	if len(fresh.events) != 0 || fresh.replayed(7) != 0 {
		t.Fatalf("the reference run must not cross a factor change: %d events, %d replayed", len(fresh.events), fresh.replayed(7))
	}
	return fresh.liveFrom(7, adjLateIdx)
}

func TestExDateReplaysWarmUpAndRescalesLevelsInBacktest(t *testing.T) {
	rawA, rawB := adjRawBars(7, 1, 0.5, 2), adjRawBars(8, 2, 1, 1)
	run := newAdjRun(t, false)
	run.add(adjInsA, rawA, adjSplitLine(), core.AdjFront)
	run.add(adjInsB, rawB, nil, core.AdjFront)
	// a pending entry and a held position of the adjusted instrument, and one of the other
	pending := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1, Sid: 7, Symbol: "AAA", InitPrice: 98, Status: ormo.InOutStatusInit},
		Enter: &ormo.ExOrder{Price: 98, Amount: 10, Status: ormo.OdStatusInit}}
	held := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 2, Sid: 7, Symbol: "AAA", InitPrice: 100, Status: ormo.InOutStatusFullEnter},
		Enter: &ormo.ExOrder{Price: 100, Average: 100, Amount: 10, Filled: 10, Status: ormo.OdStatusClosed},
		Info:  map[string]interface{}{ormo.OdInfoStopLoss: &ormo.TriggerState{ExitTrigger: &ormo.ExitTrigger{Price: 92}}}}
	other := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 3, Sid: 8, Symbol: "BBB", InitPrice: 98, Status: ormo.InOutStatusInit},
		Enter: &ormo.ExOrder{Price: 98, Amount: 10, Status: ormo.OdStatusInit}}
	run.jobs[7].LongOrders = []*ormo.InOutOrder{pending, held}
	run.jobs[8].LongOrders = []*ormo.InOutOrder{other}

	run.warm(adjWarmIdx)
	clockAtEx := int64(0)
	for i := adjWarmIdx; i < adjEndIdx; i++ {
		run.feed(7, rawA[i:i+1])
		if i == adjExIdx {
			clockAtEx = run.deps.timeMS()
		}
		run.feed(8, rawB[i:i+1])
	}

	// (a) one event for the instrument, with what a ledger needs
	if len(run.events) != 1 {
		t.Fatalf("events: %d", len(run.events))
	}
	evt := run.events[0]
	if evt.Sid != 7 || evt.Ins != adjInsA || evt.TimeMS != adjBarMS(adjExIdx) || evt.Kind != orm.AdjEventCorpAction ||
		evt.PrevFactor != 1 || evt.Factor != 2 || evt.PriceRatio != 0.5 || evt.ShareRatio != 2 || evt.LevelRatio != 0.5 ||
		evt.Mode != orm.AdjModePre || !evt.Replayed {
		t.Fatalf("event: %+v", evt)
	}
	if len(run.envEnds) != 0 {
		t.Fatalf("a corporate action does not end the contract")
	}
	// (b)+(c) the warm-up was replayed as warm-up, and the strategy traded on every bar exactly once
	if run.replayed(7) != 40 {
		t.Fatalf("replayed bars: %d, want 30 of 1m and 10 of 5m", run.replayed(7))
	}
	if len(run.orders[7]) != adjEndIdx-adjWarmIdx {
		t.Fatalf("traded bars: %d", len(run.orders[7]))
	}
	for i, ms := range run.orders[7] {
		if ms != adjBarMS(adjWarmIdx+i) {
			t.Fatalf("bar %d traded at %d: a replayed bar reached the strategy as a live one", i, ms)
		}
	}
	// the replay must not leave the simulated clock in the past
	if clockAtEx != adjBarMS(adjExIdx+1) {
		t.Fatalf("clock after the ex bar: %d want %d", clockAtEx, adjBarMS(adjExIdx+1))
	}
	// (d) levels were rescaled before the replay; fills and quantities were not
	if run.slAtReplay[7] != 45 {
		t.Fatalf("stop-loss when the replay started: %v", run.slAtReplay[7])
	}
	if run.jobs[7].LongSLPrice != 45 || run.jobs[7].LongTPPrice != 60 {
		t.Fatalf("job levels: %v %v", run.jobs[7].LongSLPrice, run.jobs[7].LongTPPrice)
	}
	if pending.InitPrice != 49 || pending.Enter.Price != 49 || pending.Enter.Amount != 10 {
		t.Fatalf("pending entry: %+v %+v", pending.IOrder, pending.Enter)
	}
	if held.GetStopLoss().Price != 46 || held.Enter.Average != 100 || held.Enter.Filled != 10 || held.Enter.Amount != 10 {
		t.Fatalf("held position: sl=%v enter=%+v", held.GetStopLoss().Price, held.Enter)
	}
	// the newest bars are raw; the bars before the ex-date are in the new price space
	for _, rec := range run.liveFrom(7, adjExIdx) {
		if rec.Factor != 1 {
			t.Fatalf("bar after the ex-date is not raw: %+v", rec)
		}
		if rec.TF == "1m" && rec.Close != rawA[(rec.TimeMS-adjBaseMS)/adjMinMS].Values["close"] {
			t.Fatalf("bar after the ex-date differs from the stored one: %+v", rec)
		}
	}
	// (c) indicators and DataHub views after the ex-date equal those of a run started after it
	adjSameRecs(t, "after the ex-date", run.liveFrom(7, adjLateIdx), freshRunAfter(t, false, rawA, adjSplitLine(), core.AdjFront))

	// the other instrument: no replay, no rescale, the same bars as a run without the adjusted instrument
	if run.replayed(8) != 0 || run.jobs[8].LongSLPrice != 90 || other.Enter.Price != 98 {
		t.Fatalf("another instrument was touched: replayed=%d sl=%v od=%v", run.replayed(8), run.jobs[8].LongSLPrice, other.Enter.Price)
	}
	alone := newAdjRun(t, false)
	alone.add(adjInsB, rawB, nil, core.AdjFront)
	alone.warm(adjWarmIdx)
	for i := adjWarmIdx; i < adjEndIdx; i++ {
		alone.feed(8, rawB[i:i+1])
	}
	adjSameRecs(t, "other instrument", run.recs[8], alone.recs[8])
}

// A batch that spans the ex-date is split at it: bars before are fed in the old price space.
func TestExDateInsideOneBatch(t *testing.T) {
	rawA := adjRawBars(7, 1, 0.5, 2)
	run := newAdjRun(t, false)
	run.add(adjInsA, rawA, adjSplitLine(), core.AdjFront)
	run.warm(adjWarmIdx)
	run.feed(7, rawA[adjWarmIdx:adjExIdx-3])
	run.feed(7, rawA[adjExIdx-3:adjLateIdx])
	for i := adjLateIdx; i < adjEndIdx; i++ {
		run.feed(7, rawA[i:i+1])
	}
	if len(run.events) != 1 || run.replayed(7) != 40 || len(run.orders[7]) != adjEndIdx-adjWarmIdx {
		t.Fatalf("events=%d replayed=%d traded=%d", len(run.events), run.replayed(7), len(run.orders[7]))
	}
	for _, rec := range run.liveFrom(7, adjExIdx-3) {
		if rec.TF == "1m" && rec.TimeMS < adjBarMS(adjExIdx) && rec.Close != rawA[(rec.TimeMS-adjBaseMS)/adjMinMS].Values["close"] {
			t.Fatalf("bar before the ex-date was fed in the new price space: %+v", rec)
		}
	}
	adjSameRecs(t, "after the ex-date", run.liveFrom(7, adjLateIdx), freshRunAfter(t, false, rawA, adjSplitLine(), core.AdjFront))
}

// Live: the same path. The factor of an ex-date may also be stored after its first bars were fed; the feeder
// re-anchors on the first bar after the line was reloaded.
func TestExDateReplayInLiveMode(t *testing.T) {
	rawA := adjRawBars(7, 1, 0.5, 2)
	for name, lateBars := range map[string]int{"factor known at the ex bar": 0, "factor stored 4 bars late": 4} {
		t.Run(name, func(t *testing.T) {
			run := newAdjRun(t, true)
			line := adjSplitLine()
			if lateBars > 0 {
				line = nil
			}
			feeder := run.add(adjInsA, rawA, line, core.AdjFront)
			run.warm(adjWarmIdx)
			for i := adjWarmIdx; i < adjEndIdx; i++ {
				if lateBars > 0 && i == adjExIdx+lateBars {
					feeder.adjust.line = adjSplitLine() // what refreshLine loads
				}
				run.feed(7, rawA[i:i+1])
			}
			if len(run.events) != 1 || !run.events[0].Replayed || run.events[0].LevelRatio != 0.5 {
				t.Fatalf("events: %+v", run.events)
			}
			if run.replayed(7) != 40 || run.jobs[7].LongSLPrice != 45 {
				t.Fatalf("replayed=%d sl=%v", run.replayed(7), run.jobs[7].LongSLPrice)
			}
			if len(run.orders[7]) != adjEndIdx-adjWarmIdx {
				t.Fatalf("traded bars: %d", len(run.orders[7]))
			}
			adjSameRecs(t, "after the ex-date", run.liveFrom(7, adjLateIdx), freshRunAfter(t, true, rawA, adjSplitLine(), core.AdjFront))
		})
	}
}

// A roll of a continuous contract is a factor point whose contract changes: the same path.
func TestContinuousContractRollUsesTheSamePath(t *testing.T) {
	// the new contract trades 2% above the old one
	rawA := adjRawBars(7, 1, 1.02, 1)
	rollLine := func() *orm.FactorLine {
		return orm.NewFactorLine(7, []orm.AdjPoint{
			{StartMS: adjBarMS(0), Factor: 1, Share: 1, SubID: 11},
			{StartMS: adjBarMS(adjExIdx), Factor: 1 / 1.02, Share: 1, SubID: 12},
		})
	}
	run := newAdjRun(t, false)
	run.add(adjInsA, rawA, rollLine(), core.AdjFront)
	run.warm(adjWarmIdx)
	for i := adjWarmIdx; i < adjEndIdx; i++ {
		run.feed(7, rawA[i:i+1])
	}
	if len(run.events) != 1 {
		t.Fatalf("events: %d", len(run.events))
	}
	evt := run.events[0]
	if evt.Kind != orm.AdjEventRoll || evt.PrevSubID != 11 || evt.SubID != 12 || evt.ShareRatio != 1 ||
		math.Abs(evt.PriceRatio-1.02) > 1e-12 || math.Abs(evt.LevelRatio-1.02) > 1e-12 || !evt.Replayed {
		t.Fatalf("roll event: %+v", evt)
	}
	// positions on the old contract are the order managers' business (roll handler): the feeder closes nothing
	if len(run.envEnds) != 0 {
		t.Fatalf("a roll must not end the environment: %d OnEnvEnd calls", len(run.envEnds))
	}
	if math.Abs(run.jobs[7].LongSLPrice-90*1.02) > 1e-9 {
		t.Fatalf("levels follow the roll: %v", run.jobs[7].LongSLPrice)
	}
	if run.replayed(7) != 40 || len(run.orders[7]) != adjEndIdx-adjWarmIdx {
		t.Fatalf("replayed=%d traded=%d", run.replayed(7), len(run.orders[7]))
	}
	adjSameRecs(t, "after the roll", run.liveFrom(7, adjLateIdx), freshRunAfter(t, false, rawA, rollLine(), core.AdjFront))
}

// post never changes history and none does not adjust: neither replays, both still tell the event.
func TestExDateWithPostAndNoneModes(t *testing.T) {
	rawA := adjRawBars(7, 1, 0.5, 2)
	for _, c := range []struct {
		name         string
		mode         int
		level, price float64
		sl           float64
	}{{"post", core.AdjBehind, 1, 2, 90}, {"none", core.AdjNone, 0.5, 1, 45}} {
		t.Run(c.name, func(t *testing.T) {
			run := newAdjRun(t, false)
			run.add(adjInsA, rawA, adjSplitLine(), c.mode)
			run.warm(adjWarmIdx)
			for i := adjWarmIdx; i < adjEndIdx; i++ {
				run.feed(7, rawA[i:i+1])
			}
			if len(run.events) != 1 || run.events[0].Replayed || run.events[0].LevelRatio != c.level ||
				run.events[0].Mode != c.name || run.events[0].PriceRatio != 0.5 {
				t.Fatalf("event: %+v", run.events)
			}
			if run.replayed(7) != 0 || run.jobs[7].LongSLPrice != c.sl {
				t.Fatalf("replayed=%d sl=%v", run.replayed(7), run.jobs[7].LongSLPrice)
			}
			for _, rec := range run.liveFrom(7, adjWarmIdx) {
				want := 1.0
				if rec.TimeMS >= adjBarMS(adjExIdx) {
					want = c.price
				}
				if rec.Factor != want {
					t.Fatalf("factor of %+v, want %v", rec, want)
				}
				if rec.TF == "1m" {
					raw := rawA[(rec.TimeMS-adjBaseMS)/adjMinMS].Values["close"].(float64)
					if math.Abs(rec.Close-raw*want) > 1e-9 {
						t.Fatalf("close of %+v, raw %v", rec, raw)
					}
				}
			}
		})
	}
}

// An instrument without factors (every crypto pair) never enters the adjustment path: the rows it feeds are the
// rows it was given, and nothing is allocated for adjustment.
func TestFeederWithoutFactorsIsUntouched(t *testing.T) {
	rawB := adjRawBars(8, 2, 1, 1)
	run := newAdjRun(t, false)
	feeder := run.add(adjInsB, rawB, nil, core.AdjFront)
	if feeder.adjust.active() {
		t.Fatalf("a back-test feeder without factors must not be active")
	}
	run.warm(adjWarmIdx)
	for i := adjWarmIdx; i < adjEndIdx; i++ {
		run.feed(8, rawB[i:i+1])
	}
	if len(run.events) != 0 || run.replayed(8) != 0 {
		t.Fatalf("events=%d replayed=%d", len(run.events), run.replayed(8))
	}
	for _, rec := range run.liveFrom(8, adjWarmIdx) {
		if rec.Factor != 1 || (rec.TF == "1m" && rec.Close != rawB[(rec.TimeMS-adjBaseMS)/adjMinMS].Values["close"]) {
			t.Fatalf("bar changed: %+v", rec)
		}
	}
	rows := rawB[:1]
	if allocs := testing.AllocsPerRun(100, func() { _ = feeder.adjust.apply(rows); _ = feeder.adjust.applyOne(rows[0]) }); allocs != 0 {
		t.Fatalf("adjustment of an instrument without factors allocates: %v", allocs)
	}
}

func benchmarkFeed(b *testing.B, line *orm.FactorLine) {
	raw := adjRawBars(7, 1, 1, 1)
	symbols := catalog.NewCatalogForVenue("test")
	symbols.Cache(adjInsA)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		feeder := &SeriesFeeder{Feeder: Feeder{
			Instrument: adjInsA,
			deps: &RuntimeDeps{
				Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: btime.NewClockState(true, nil), Symbols: symbols},
			},
			States:   []*pipeline.BarAssembler{{TimeFrame: "1m", TFSecs: 60}, {TimeFrame: "5m", TFSecs: 300}},
			tfBars:   make(map[string][]*orm.DataSeries),
			adjust:   feederAdjust{line: line, mode: core.AdjFront, appliedMS: math.MinInt64},
			CallBack: func(*orm.DataSeries) {},
		}}
		for j := range raw {
			if _, err := feeder.onNewData(adjMinMS, raw[j:j+1]); err != nil {
				b.Fatal(err)
			}
		}
	}
}

// BenchmarkFeedNoFactors is the crypto path; BenchmarkFeedNewestSegment an adjusted instrument whose bars are all
// after its last factor point (ratio 1): both must cost the same.
func BenchmarkFeedNoFactors(b *testing.B) { benchmarkFeed(b, nil) }

func BenchmarkFeedNewestSegment(b *testing.B) {
	benchmarkFeed(b, orm.NewFactorLine(7, []orm.AdjPoint{{StartMS: adjBaseMS - adjMinMS, Factor: 2, Share: 2}}))
}
