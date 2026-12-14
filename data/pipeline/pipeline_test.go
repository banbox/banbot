package pipeline

import (
	"reflect"
	"slices"
	"testing"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

const minute = int64(60000)

func bar(timeMS, tfMS int64) *orm.DataSeries {
	return &orm.DataSeries{TimeMS: timeMS, EndMS: timeMS + tfMS, Closed: true, Values: map[string]any{"close": 1.0}}
}

func TestCompareUsesTimeframeTieBreak(t *testing.T) {
	states := []*BarAssembler{New("4h"), New("60m"), New("1h"), New("15m")}
	slices.SortFunc(states, Compare)
	got := make([]string, len(states))
	for i, state := range states {
		got[i] = state.TimeFrame
	}
	if want := []string{"15m", "1h", "60m", "4h"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("timeframe states = %v, want %v", got, want)
	}
}

// Close keeps the open bucket, delivers closed bars once, and a revisable assembler does neither.
func TestCloseTracksOpenBucketAndDeliveryCursor(t *testing.T) {
	cal := calendar.FullDay
	a := New("5m")
	first := bar(0, 5*minute)
	open := bar(5*minute, 5*minute)
	got := a.Close([]*orm.DataSeries{first, open}, false, cal, Policy{})
	if len(got) != 1 || got[0] != first || a.WaitBar != open || a.Latest != open || a.NextMS != 5*minute {
		t.Fatalf("first close: got=%v wait=%v latest=%v next=%d", got, a.WaitBar, a.Latest, a.NextMS)
	}
	// the open bucket completes: it is delivered once, in front of the bars after it
	next := bar(10*minute, 5*minute)
	got = a.Close([]*orm.DataSeries{next}, true, cal, Policy{})
	if len(got) != 2 || got[0] != open || got[1] != next || a.WaitBar != nil || a.NextMS != 15*minute {
		t.Fatalf("second close: got=%v wait=%v next=%d", got, a.WaitBar, a.NextMS)
	}
	// a bar before the cursor was delivered already
	if got = a.Close([]*orm.DataSeries{first}, true, cal, Policy{}); len(got) != 0 {
		t.Fatalf("duplicate delivered: %v", got)
	}
	// revisable: the duplicate passes and an older open bar does not replace a newer one
	r := New("5m")
	r.Close([]*orm.DataSeries{next}, true, cal, Policy{Revisable: true})
	if got = r.Close([]*orm.DataSeries{first}, true, cal, Policy{Revisable: true}); len(got) != 1 || r.Latest != next {
		t.Fatalf("revisable close: got=%v latest=%v", got, r.Latest)
	}
	r.WaitBar = next
	r.Close([]*orm.DataSeries{first}, false, cal, Policy{Revisable: true})
	if r.WaitBar != next {
		t.Fatalf("older open bar replaced the newer one: %v", r.WaitBar)
	}
}

func TestSettleLeavesOnlyTheLastBarOpen(t *testing.T) {
	a := New("5m")
	rows := []*orm.DataSeries{bar(0, 5*minute), bar(5*minute, 5*minute)}
	if got := a.Settle(slices.Clone(rows), false); len(got) != 1 || a.WaitBar != rows[1] {
		t.Fatalf("open settle: got=%v wait=%v", got, a.WaitBar)
	}
	if got := a.Settle(slices.Clone(rows), true); len(got) != 2 || a.WaitBar != nil {
		t.Fatalf("closed settle: got=%v wait=%v", got, a.WaitBar)
	}
}

type fakeEnv struct {
	gapReads int
	gap      []*orm.DataSeries
	prepare  *errs.Error
}

func (e *fakeEnv) Prepare() *errs.Error         { return e.prepare }
func (e *fakeEnv) Calendar() *calendar.Calendar { return calendar.FullDay }
func (e *fakeEnv) Resample(string, []*orm.DataSeries, int64, float64, []*orm.DataSeries, int64, bool) ([]*orm.DataSeries, bool, *errs.Error) {
	return nil, false, nil
}
func (e *fakeEnv) ReadGap(string, string, int64, int64, int64) ([]*orm.DataSeries, *errs.Error) {
	e.gapReads++
	return e.gap, nil
}
func (e *fakeEnv) Rebase(rows []*orm.DataSeries) []*orm.DataSeries { return rows }
func (e *fakeEnv) RebaseOne(row *orm.DataSeries) *orm.DataSeries   { return row }

// A source bar that starts after the cursor means bars are missing: the open bucket is rebuilt from storage and
// the bars it completed are returned. Without a hole the cursor only moves.
func TestFillLacksRecoversHoleOnly(t *testing.T) {
	done, open := bar(0, 5*minute), bar(5*minute, 5*minute)
	env := &fakeEnv{gap: []*orm.DataSeries{done, open}}
	a := New("5m")
	a.SubNextMS = 10 * minute
	if rows, err := a.FillLacks(env, 60, 10*minute, 11*minute); rows != nil || err != nil || env.gapReads != 0 || a.SubNextMS != 11*minute {
		t.Fatalf("no hole: rows=%v err=%v reads=%d cursor=%d", rows, err, env.gapReads, a.SubNextMS)
	}
	stale := bar(0, 5*minute)
	a.WaitBar = stale
	rows, err := a.FillLacks(env, 60, 15*minute, 16*minute)
	if err != nil || len(rows) != 1 || rows[0] != done || a.WaitBar != open || a.SubNextMS != 16*minute || env.gapReads != 1 {
		t.Fatalf("hole: rows=%v err=%v wait=%v cursor=%d reads=%d", rows, err, a.WaitBar, a.SubNextMS, env.gapReads)
	}
	env.prepare = errs.NewMsg(errs.CodeParamInvalid, "not ready")
	cursor := a.SubNextMS
	if _, err = a.FillLacks(env, 60, 30*minute, 31*minute); err == nil || a.SubNextMS != cursor {
		t.Fatalf("prepare failure must leave the cursor alone: err=%v cursor=%d", err, a.SubNextMS)
	}
}

func TestOpenBarGate(t *testing.T) {
	ins := &orm.Instrument{ID: 1, Symbol: "A"}
	row := func(ms int64) *orm.DataSeries {
		return &orm.DataSeries{TimeMS: ms, EndMS: ms + minute, Values: map[string]any{}}
	}
	barEnd := func(ms int64) int64 { return ms + minute }
	in := func(interval, finest int, now int64, rows ...*orm.DataSeries) GateInput {
		return GateInput{Rows: rows, IntervalSecs: interval, TFSecs: 60, FinestSecs: finest, NowMS: now, BarEnd: barEnd, Ins: ins}
	}
	var g OpenBarGate
	// fast updates, consumer needs minutes: held until the next bar shows up, then released with it
	if got := g.Admit(in(1, 60, 100, row(0))); got != nil || g.Wait() == nil {
		t.Fatalf("fast update released: %v", got)
	}
	if got := g.Admit(in(1, 60, 100, row(0))); got != nil {
		t.Fatalf("same bar released: %v", got)
	}
	if got := g.Admit(in(1, 60, 100, row(minute))); len(got) != 1 || got[0].TimeMS != 0 || g.Wait() != nil {
		t.Fatalf("next bar did not release the held one: %v wait=%v", got, g.Wait())
	}
	// rows before the last are finished at once
	g.Reset()
	if got := g.Admit(in(10, 60, 0, row(0), row(minute), row(2*minute))); len(got) != 2 {
		t.Fatalf("finished rows = %v", got)
	}
	// slow updates: finished when less than half an interval of the bar is left
	if got := g.Admit(in(30, 60, minute-10_000, row(0))); len(got) != 1 {
		t.Fatalf("approximate completion did not release: %v", got)
	}
	if got := g.Admit(in(30, 60, minute-40_000, row(0))); got != nil || g.Wait() == nil {
		t.Fatalf("early update released: %v", got)
	}
	if got := g.Admit(GateInput{}); got != nil {
		t.Fatalf("empty input released: %v", got)
	}
}
