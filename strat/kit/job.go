package kit

import (
	"math"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

// The functions of this file read a job's bar record (strat.BarHistory) and keep their trackers in the job's local
// store, so state is per job and never shared across symbols or jobs. Every bar the engine runs is recorded, so a
// view first asked for at a late bar is rebuilt from the recorded bars and equals one that was updated from the
// first bar on.

type sessionKey struct{}

type sessionState struct {
	epoch         uint64
	fedBar        int // bar number the existing trackers are up to date with
	openingRanges map[orbTrackerKey]*OpeningRangeTracker
	sessionRanges map[sessionTrackerKey]*SessionRangeTracker
	prevPeriods   map[int]*PrevPeriodTracker
}

func sessionOf(job *strat.StratJob) *sessionState {
	return strat.Local(job, sessionKey{}, func() any { return &sessionState{} }).(*sessionState)
}

func (st *sessionState) trackers() int {
	return len(st.openingRanges) + len(st.sessionRanges) + len(st.prevPeriods)
}

// feed gives one recorded bar to every existing tracker.
func (st *sessionState) feed(startMS, stopMS, tfMS int64, o, h, l, c, v float64) {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		v = 0
	}
	for _, tr := range st.openingRanges {
		tr.UpdateBar(startMS, stopMS, tfMS, o, h, l, c, v)
	}
	for _, tr := range st.sessionRanges {
		tr.UpdateBar(startMS, stopMS, tfMS, o, h, l, c, v)
	}
	for _, tr := range st.prevPeriods {
		tr.UpdateBar(startMS, stopMS, tfMS, o, h, l, c, v)
	}
}

// sync records the current bar and brings the existing trackers up to it; false when the bar is unusable.
// The caller holds the history lock.
func (st *sessionState) sync(h *strat.BarHistory, env *ta.BarEnv) bool {
	if !h.ObserveLocked(env) {
		return false
	}
	if st.epoch != h.EpochLocked() {
		st.epoch = h.EpochLocked()
		st.fedBar = 0
		clear(st.openingRanges)
		clear(st.sessionRanges)
		clear(st.prevPeriods)
	}
	if last := h.LastBarNumLocked(); st.fedBar != last {
		if st.trackers() > 0 {
			h.ReplayLocked(env, st.fedBar, st.feed)
		}
		st.fedBar = last
	}
	return true
}

// with runs fn on the job's session state with the bar record locked and current; ok is false when the job has no
// usable bar.
func with(job *strat.StratJob, fn func(h *strat.BarHistory, st *sessionState)) bool {
	if job == nil || job.Env == nil {
		return false
	}
	h := strat.Bars(job)
	h.Lock()
	defer h.Unlock()
	st := sessionOf(job)
	if !st.sync(h, job.Env) {
		return false
	}
	fn(h, st)
	return true
}

// OpeningRange returns the strict no-lookahead OpeningRangeSnapshot of the job on
// [anchorMinutesUTC, anchorMinutesUTC + rangeMinutes).
func OpeningRange(job *strat.StratJob, anchorMinutesUTC, rangeMinutes int) OpeningRangeSnapshot {
	return OpeningRangeWithOpts(job, anchorMinutesUTC, rangeMinutes, OpeningRangeOptions{})
}

// OpeningRangeWithOpts is OpeningRange with explicit OpeningRangeOptions.
func OpeningRangeWithOpts(job *strat.StratJob, anchorMinutesUTC, rangeMinutes int, opts OpeningRangeOptions) OpeningRangeSnapshot {
	normAnchor := calendar.NormalizeDayMinutes(anchorMinutesUTC)
	res := OpeningRangeSnapshot{AnchorMinutesUTC: normAnchor, RequestedRangeMinutes: rangeMinutes}
	with(job, func(h *strat.BarHistory, st *sessionState) {
		key := orbTrackerKey{anchorMin: normAnchor, rangeMin: rangeMinutes, allowSingleBarFallback: opts.AllowSingleBarFallback}
		if st.openingRanges == nil {
			st.openingRanges = make(map[orbTrackerKey]*OpeningRangeTracker, 2)
		}
		tr, exists := st.openingRanges[key]
		if !exists {
			tr = NewOpeningRangeTrackerWithOpts(normAnchor, rangeMinutes, opts)
			h.ReplayLocked(job.Env, 0, func(startMS, stopMS, tfMS int64, o, hi, l, c, v float64) {
				tr.UpdateBar(startMS, stopMS, tfMS, o, hi, l, c, v)
			})
			st.openingRanges[key] = tr
		}
		res = tr.Snapshot()
	})
	return res
}

// SessionRange returns the no-lookahead SessionRangeSnapshot of the job over the recurring UTC window
// [startMinUTC, endMinUTC) (for example the 00:00-08:00 Asian range of a London/NY sweep or breakout strategy).
func SessionRange(job *strat.StratJob, startMinUTC, endMinUTC int) SessionRangeSnapshot {
	sMin := calendar.NormalizeDayMinutes(startMinUTC)
	eMin := calendar.NormalizeDayMinutes(endMinUTC)
	res := SessionRangeSnapshot{StartMinUTC: sMin, EndMinUTC: eMin}
	with(job, func(h *strat.BarHistory, st *sessionState) {
		key := sessionTrackerKey{startMin: sMin, endMin: eMin}
		if st.sessionRanges == nil {
			st.sessionRanges = make(map[sessionTrackerKey]*SessionRangeTracker, 2)
		}
		tr, exists := st.sessionRanges[key]
		if !exists {
			tr = NewSessionRangeTracker(startMinUTC, endMinUTC)
			h.ReplayLocked(job.Env, 0, func(startMS, stopMS, tfMS int64, o, hi, l, c, v float64) {
				tr.UpdateBar(startMS, stopMS, tfMS, o, hi, l, c, v)
			})
			st.sessionRanges[key] = tr
		}
		res = tr.Snapshot()
	})
	return res
}

// prevPeriod returns the previous-period tracker of an anchor that holds at least minDays completed days.
func (st *sessionState) prevPeriod(h *strat.BarHistory, env *ta.BarEnv, anchorMinutesUTC, minDays int) *PrevPeriodTracker {
	anchor := calendar.NormalizeDayMinutes(anchorMinutesUTC)
	if st.prevPeriods == nil {
		st.prevPeriods = make(map[int]*PrevPeriodTracker, 2)
	}
	tr, ok := st.prevPeriods[anchor]
	if !ok {
		tr = NewPrevPeriodTracker(anchor, max(defaultMaxPrevDays, minDays))
		h.ReplayLocked(env, 0, tr.UpdateBar)
		st.prevPeriods[anchor] = tr
	}
	if minDays > tr.maxDays {
		// A later call asks for a deeper window than retained: rebuild from the recorded bars when that
		// provides more history.
		tr.ensureCapacity(minDays)
		if len(tr.completedDays) < minDays && h.CountLocked() > 1 {
			rebuilt := NewPrevPeriodTracker(anchor, tr.maxDays)
			h.ReplayLocked(env, 0, rebuilt.UpdateBar)
			if len(rebuilt.completedDays) > len(tr.completedDays) {
				tr = rebuilt
				st.prevPeriods[anchor] = tr
			}
		}
	}
	return tr
}

// PrevDayOHLC returns the previous completed anchor-aligned session day's OHLCV (PDO / PDH / PDL / PDC) of the job
// without lookahead.
func PrevDayOHLC(job *strat.StratJob, anchorMinutesUTC int) (res PrevOHLC, ok bool) {
	with(job, func(h *strat.BarHistory, st *sessionState) {
		res, ok = st.prevPeriod(h, job.Env, anchorMinutesUTC, 1).PrevDayOHLC()
	})
	return
}

// PrevNDaysStats returns multi-day OHLCV statistics (HH, HC, LC, LL, ADR, DualThrustRange, History) over the last
// nDays completed session days of the job.
func PrevNDaysStats(job *strat.StratJob, anchorMinutesUTC, nDays int) (res PrevNDaysSummary, ok bool) {
	if nDays <= 0 || nDays > maxAllowedPrevDays {
		return PrevNDaysSummary{}, false
	}
	with(job, func(h *strat.BarHistory, st *sessionState) {
		res, ok = st.prevPeriod(h, job.Env, anchorMinutesUTC, nDays).PrevNDaysStats(nDays)
	})
	return
}

// DualThrustBands returns today's Dual Thrust upper/lower bands and today's anchor open price of the job:
//
//	Range = max(HH - LC, HC - LL) over past nDays completed trading days
//	upper = dayOpen + k1 * Range
//	lower = dayOpen - k2 * Range
func DualThrustBands(job *strat.StratJob, anchorMinutesUTC, nDays int, k1, k2 float64) (upper, lower, dayOpen float64, ok bool) {
	if nDays <= 0 || nDays > maxAllowedPrevDays {
		return 0, 0, 0, false
	}
	with(job, func(h *strat.BarHistory, st *sessionState) {
		upper, lower, dayOpen, ok = st.prevPeriod(h, job.Env, anchorMinutesUTC, nDays).DualThrustBands(nDays, k1, k2)
	})
	return
}

// RBreakerLevels returns today's six standard R-Breaker levels (BBreak, SSetup, SEnter, BEnter, BSetup, SBreak)
// computed from the previous completed trading day's (H, L, C), with today's running intraday Open/High/Low.
func RBreakerLevels(job *strat.StratJob, anchorMinutesUTC int) (res RBreakerSnap, ok bool) {
	with(job, func(h *strat.BarHistory, st *sessionState) {
		res, ok = st.prevPeriod(h, job.Env, anchorMinutesUTC, 1).RBreakerLevels()
	})
	return
}

// RBreakerLevelsBy returns today's parameterized R-Breaker levels (f1, f2, f3) computed from the previous
// completed trading day's (H, L, C).
func RBreakerLevelsBy(job *strat.StratJob, anchorMinutesUTC int, f1, f2, f3 float64) (res RBreakerSnap, ok bool) {
	with(job, func(h *strat.BarHistory, st *sessionState) {
		res, ok = st.prevPeriod(h, job.Env, anchorMinutesUTC, 1).RBreakerLevelsBy(f1, f2, f3)
	})
	return
}

// MinutesSinceOpen returns the wall-clock minutes from the open of the current trading day to the end of the
// current bar, e.g. `if m, ok := kit.MinutesSinceOpen(job); ok && m >= 30` runs from 30 minutes after the open.
// ok is false around the clock (no open) and when the bar end is outside a trading day.
func MinutesSinceOpen(job *strat.StratJob) (float64, bool) {
	if job == nil || job.Env == nil {
		return 0, false
	}
	ms, ok := job.Facts().Cal().SinceOpen(job.Env.TimeStop)
	return float64(ms) / 60000, ok
}

// MinutesToClose returns the wall-clock minutes from the end of the current bar to the last close of the current
// trading day (the early close on a half day), e.g. `if m, ok := kit.MinutesToClose(job); ok && m <= 5` acts in
// the last five minutes; 0 on the closing bar. ok is false around the clock and outside trading days.
func MinutesToClose(job *strat.StratJob) (float64, bool) {
	if job == nil || job.Env == nil {
		return 0, false
	}
	ms, ok := job.Facts().Cal().ToClose(job.Env.TimeStop)
	return float64(ms) / 60000, ok
}
