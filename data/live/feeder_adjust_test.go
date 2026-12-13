package live

import (
	"math"
	"math/rand"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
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
	deps    *data.RuntimeDeps
	state   *engine.State
	jobs    map[int32]*strat.StratJob
	feeders map[int32]*data.SeriesFeeder
	recs    map[int32][]adjRec
	orders  map[int32][]int64
	events  []*orm.AdjEvent
	envEnds []*orm.DataSeries
	// slAtReplay is the stop-loss of the job when the first replayed bar arrives
	slAtReplay map[int32]float64
	started    bool
}

func newAdjRun(t *testing.T, live bool) *adjRun {
	state := engine.NewState()
	state.BindRuntimeOrders(ormo.NewOrderState())
	coreState := core.NewStateWith(core.WithMode(core.ModeBy(!live, live)))
	r := &adjRun{t: t, state: state, jobs: map[int32]*strat.StratJob{}, feeders: map[int32]*data.SeriesFeeder{},
		recs: map[int32][]adjRec{}, orders: map[int32][]int64{}, slAtReplay: map[int32]float64{}}
	symbols := catalog.NewCatalogForVenue("test")
	symbols.Cache(adjInsA)
	symbols.Cache(adjInsB)
	r.deps = &data.RuntimeDeps{
		Env:        &rtenv.Env{Core: coreState, Clock: btime.NewClockState(!live, nil), Symbols: symbols},
		Strategies: state}
	return r
}

func (r *adjRun) add(ins *orm.Instrument, raw []*orm.DataSeries, line *orm.FactorLine, mode int) *data.SeriesFeeder {
	job := &strat.StratJob{Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "s",
		},
	}, Ins: ins, TimeFrame: "1m", Account: "acc",
		DataHub: strat.NewDataHub()}
	engine.Of(job).Eng().SetOrderExtreme(1, 90)
	engine.Of(job).Eng().SetOrderExtreme(2, 120)
	r.jobs[ins.ID] = job
	r.state.SetJobMap("acc", strat.Key(ins, "1m"), map[string]*strat.StratJob{"s": job})
	for _, tf := range []string{"1m", "5m"} {
		r.state.SetEnv(strat.Key(ins, tf), &ta.BarEnv{TimeFrame: tf, TFMSecs: int64(tfSecsOf(tf)) * 1000, Symbol: ins.Symbol})
	}
	feeder := &data.SeriesFeeder{Feeder: data.Feeder{
		Instrument: ins,
		Deps:       r.deps,
		States:     []*pipeline.BarAssembler{{TimeFrame: "1m", TFSecs: 60}, {TimeFrame: "5m", TFSecs: 300}},
		TfBars:     make(map[string][]*orm.DataSeries),
		ReadWarm:   adjWarmReader(raw),
		Adjust:     data.FeederAdjust{Line: line, Mode: mode, AppliedMS: math.MinInt64, Live: r.deps.IsLive()},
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
			r.slAtReplay[ins.ID] = engine.Of(job).Eng().OrderExtreme(1)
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
	if _, err := r.feeders[sid].OnNewData(adjMinMS, rows); err != nil {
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

var (
	adjInsA = &orm.Instrument{ID: 7, Scope: "test", Asset: "stock", Kind: orm.KindSpot, Symbol: "AAA", Base: "AAA", Quote: "USD"}
	adjInsB = &orm.Instrument{ID: 8, Scope: "test", Asset: "stock", Kind: orm.KindSpot, Symbol: "BBB", Base: "BBB", Quote: "USD"}
)

// An instrument without factors (every crypto pair) never enters the adjustment path: the rows it feeds are the
// rows it was given, and nothing is allocated for adjustment.
func TestFeederWithoutFactorsIsUntouched(t *testing.T) {
	rawB := adjRawBars(8, 2, 1, 1)
	run := newAdjRun(t, false)
	feeder := run.add(adjInsB, rawB, nil, core.AdjFront)
	if feeder.Adjust.Active() {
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
	if allocs := testing.AllocsPerRun(100, func() { _ = feeder.Adjust.Apply(rows); _ = feeder.Adjust.ApplyOne(rows[0]) }); allocs != 0 {
		t.Fatalf("adjustment of an instrument without factors allocates: %v", allocs)
	}
}
