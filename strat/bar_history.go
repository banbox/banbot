package strat

import (
	"math"
	"sync"

	ta "github.com/banbox/banta"
)

const (
	maxBarHistory    = 2304
	trimBarHistoryTo = 1600
)

// BarHistory is the record of the closed bars of one job: bar number and time span of each bar, kept in run-length
// form (a feed without gaps is one run) for the last bars. The engine records every bar of every job (InitBar), so
// derived views such as the session trackers of strat/kit can be built lazily at any later bar and replayed from
// it. All methods with the Locked suffix need Lock to be held.
type BarHistory struct {
	mu         sync.Mutex
	lastBarNum int
	lastStopMS int64
	runs       []barSpanRun // the history the views are rebuilt from (at most maxBarHistory bars)
	count      int
	epoch      uint64
}

type barSpan struct {
	barNum  int
	startMS int64
	stopMS  int64
}

// barSpanRun is n consecutive bars (barNum, barNum+1, ...) of equal length width that start stride apart:
// the bars of a feed without gaps are one run, a session market has one run per session. Recording a bar then
// costs a comparison instead of an append, and the history of a job is a handful of runs.
type barSpanRun struct {
	barNum  int
	startMS int64
	width   int64
	stride  int64 // set by the run's second bar
	n       int
}

func (r *barSpanRun) span(i int) barSpan {
	start := r.startMS + int64(i)*r.stride
	return barSpan{barNum: r.barNum + i, startMS: start, stopMS: start + r.width}
}

// Lock locks the history. Views derived from it hold the same lock while they read and update themselves.
func (st *BarHistory) Lock() { st.mu.Lock() }

// Unlock releases the history.
func (st *BarHistory) Unlock() { st.mu.Unlock() }

// EpochLocked changes whenever the history was reset (the feed went back in time); derived views must rebuild.
func (st *BarHistory) EpochLocked() uint64 { return st.epoch }

// LastBarNumLocked is the bar number of the newest recorded bar.
func (st *BarHistory) LastBarNumLocked() int { return st.lastBarNum }

// CountLocked is the number of recorded bars.
func (st *BarHistory) CountLocked() int { return st.count }

// BarHistory returns the bar record of the job, created on first use.
func (s *StratJob) barHistory() *BarHistory {
	if s == nil {
		return nil
	}
	exec := s.executionState()
	if h := exec.bars.Load(); h != nil {
		return h
	}
	candidate := &BarHistory{}
	if exec.bars.CompareAndSwap(nil, candidate) {
		return candidate
	}
	return exec.bars.Load()
}

// Local returns the per-job value stored under key, creating it with mk on first use. Packages built on the SDK
// (strat/kit) keep their per-job state here. A job is owned by one goroutine, but mk may run twice when readers
// race; the first stored value wins.
func (s *StratJob) local(key any, mk func() any) any {
	exec := s.executionState()
	if v, ok := exec.locals.Load(key); ok {
		return v
	}
	v, _ := exec.locals.LoadOrStore(key, mk())
	return v
}

func (st *BarHistory) resetLocked() {
	st.lastBarNum = 0
	st.lastStopMS = 0
	st.runs, st.count = st.runs[:0], 0
	st.epoch++
}

// ObserveLocked records the current bar of env if it is new and reports whether the bar is usable. A feed that
// goes back in time resets the history first.
func (st *BarHistory) ObserveLocked(env *ta.BarEnv) bool {
	if !validEnvBar(env) {
		return false
	}
	if st.lastStopMS > 0 && (env.TimeStop < st.lastStopMS || env.BarNum < st.lastBarNum) {
		st.resetLocked()
	}
	if st.lastStopMS == env.TimeStop && st.lastBarNum == env.BarNum {
		return true
	}
	st.lastBarNum = env.BarNum
	st.lastStopMS = env.TimeStop
	st.addSpanLocked(barSpan{barNum: env.BarNum, startMS: env.TimeStart, stopMS: env.TimeStop})
	return true
}

// addSpanLocked records a bar of the job's history, keeping the last maxBarHistory bars: when the history
// is longer it is cut to the newest trimBarHistoryTo.
func (st *BarHistory) addSpanLocked(sp barSpan) {
	width := sp.stopMS - sp.startMS
	if n := len(st.runs); n > 0 {
		r := &st.runs[n-1]
		if r.barNum+r.n == sp.barNum && r.width == width {
			if r.n == 1 && sp.startMS > r.startMS {
				r.stride = sp.startMS - r.startMS
				r.n++
				st.count++
				st.trimSpansLocked()
				return
			}
			if r.n > 1 && sp.startMS == r.startMS+int64(r.n)*r.stride {
				r.n++
				st.count++
				st.trimSpansLocked()
				return
			}
		}
	}
	st.runs = append(st.runs, barSpanRun{barNum: sp.barNum, startMS: sp.startMS, width: width, n: 1})
	st.count++
	st.trimSpansLocked()
}

func (st *BarHistory) trimSpansLocked() {
	if st.count <= maxBarHistory {
		return
	}
	excess := st.count - trimBarHistoryTo
	st.count = trimBarHistoryTo
	drop := 0
	for drop < len(st.runs) && st.runs[drop].n <= excess {
		excess -= st.runs[drop].n
		drop++
	}
	if excess > 0 {
		r := &st.runs[drop]
		r.barNum += excess
		r.startMS += int64(excess) * r.stride
		r.n -= excess
		if r.n == 1 {
			r.stride = 0
		}
	}
	if drop > 0 {
		st.runs = st.runs[:copy(st.runs, st.runs[drop:])]
	}
}

// ReplayLocked feeds the OHLCV of every recorded bar with a bar number above after to feed, oldest first. Bars the
// environment no longer holds are skipped.
func (st *BarHistory) ReplayLocked(env *ta.BarEnv, after int, feed func(startMS, stopMS, tfMS int64, o, h, l, c, v float64)) {
	if env == nil || env.Close == nil || st.count == 0 {
		return
	}
	avail := env.Close.Len()
	if env.Open == nil || env.High == nil || env.Low == nil || avail == 0 {
		return
	}
	// start at the oldest run that still has a bar above `after`: catching up one bar costs O(1), not a scan
	first := len(st.runs)
	for first > 0 && st.runs[first-1].barNum+st.runs[first-1].n-1 > after {
		first--
	}
	for ri := first; ri < len(st.runs); ri++ {
		run := &st.runs[ri]
		for i := max(0, after-run.barNum+1); i < run.n; i++ {
			sp := run.span(i)
			offset := env.BarNum - sp.barNum
			if offset < 0 || offset >= avail {
				continue
			}
			o := env.Open.Get(offset)
			h := env.High.Get(offset)
			l := env.Low.Get(offset)
			c := env.Close.Get(offset)
			v := 0.0
			if env.Volume != nil && offset < env.Volume.Len() {
				v = env.Volume.Get(offset)
			}
			feed(sp.startMS, sp.stopMS, env.TFMSecs, o, h, l, c, v)
		}
	}
}

// observeBars records the current bar of the job's environment (InitBar).
func (s *StratJob) observeBars() {
	if s == nil || s.Env == nil || s.Env.BarNum <= 0 || s.Env.TimeStop <= s.Env.TimeStart {
		return
	}
	h := s.barHistory()
	h.Lock()
	h.ObserveLocked(s.Env)
	h.Unlock()
}

// validEnvBar reports whether the current bar of env can be read as OHLC.
func validEnvBar(env *ta.BarEnv) bool {
	if env == nil || env.BarNum <= 0 || env.TimeStop <= env.TimeStart {
		return false
	}
	if env.Open == nil || env.High == nil || env.Low == nil || env.Close == nil || env.Close.Len() == 0 {
		return false
	}
	o, h, l, c := env.Open.Get(0), env.High.Get(0), env.Low.Get(0), env.Close.Get(0)
	for _, v := range [...]float64{o, h, l, c} {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return false
		}
	}
	return h >= l && o > 0 && h > 0 && l > 0 && c > 0
}
