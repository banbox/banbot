package afml

import (
	"errors"
	"math"
	"sort"

	"github.com/banbox/banbot/pkg/stats"
)

type CalendarBarrierRequest struct {
	Start                              int
	HorizonMS                          int64 // zero disables the vertical barrier
	Target, ProfitFactor, StopFactor   float64
	TargetAvailableMS, SideAvailableMS int64
	TargetReceivedMS, SideReceivedMS   int64
	Side                               int
	Meta                               bool
}
type CalendarBarrierOutcome struct {
	Request        int
	StartMS, EndMS int64
	Vertical       int  // -1 when disabled or outside the supplied observation range
	Included       bool // source minRet filtering; a missing target is excluded
	BarrierLabel
}

// CalendarBarrierLabels implements AFML3.4's bulk minRet orchestration and
// next-observation-at-or-after calendar expiry. Target is a published volatility
// estimate, e.g. DailyVolatility; fitting it on future rows is not permitted by
// this API's explicit availability contract. Future outcomes are evaluation
// metadata; inference may use them only after EndMS has matured/published.
// Disabled or unobserved vertical barriers do not manufacture an endpoint.
func CalendarBarrierLabels(times []int64, close []float64, requests []CalendarBarrierRequest, minRet float64, maxPathReads uint64) ([]CalendarBarrierOutcome, error) {
	if len(times) == 0 || len(times) > 1000000 || len(times) != len(close) || len(requests) > 1000000 || !stats.IsFinite(minRet) || minRet < 0 {
		return nil, errors.New("afml: invalid bulk calendar barrier dimensions")
	}
	for i, at := range times {
		if at <= 0 || (i > 0 && at <= times[i-1]) {
			return nil, errors.New("afml: calendar barrier times must increase")
		}
	}
	out := make([]CalendarBarrierOutcome, len(requests))
	work := uint64(0)
	for i, r := range requests {
		if r.Start < 0 || r.Start >= len(times) || r.HorizonMS < 0 || times[r.Start] > math.MaxInt64-r.HorizonMS {
			return nil, errors.New("afml: invalid calendar barrier event")
		}
		out[i] = CalendarBarrierOutcome{Request: i, StartMS: times[r.Start], Vertical: -1, BarrierLabel: BarrierLabel{End: -1}}
		// Source getEvents drops missing/nonqualifying targets before reading
		// the path or side. Equality to minRet is excluded (strict greater).
		if math.IsInf(r.Target, 0) {
			return nil, errors.New("afml: infinite calendar barrier target")
		}
		if math.IsNaN(r.Target) || r.Target <= minRet {
			continue
		}
		if !calendarRequestValid(r, times[r.Start]) {
			return nil, errors.New("afml: invalid or future calendar barrier target/side")
		}
		last := len(times) - 1
		if vertical, ok := calendarVerticalIndex(times, r); ok {
			out[i].Vertical = vertical
			last = vertical
		}
		work += uint64(last - r.Start + 1)
		if work > maxPathReads {
			return nil, errors.New("afml: calendar barrier path budget exceeded")
		}
		out[i].Included = true
	}
	for i, r := range requests {
		if !out[i].Included {
			continue
		}
		label, err := TripleBarrierLabel(close, r.Start, out[i].Vertical, r.Target, r.ProfitFactor, r.StopFactor, r.Side, r.Meta)
		if err != nil {
			return nil, err
		}
		out[i].BarrierLabel = label
		if label.Resolved {
			out[i].EndMS = times[label.End]
		}
	}
	return out, nil
}

// calendarVerticalIndex finds the first observation at or after the calendar
// expiry; ok is false when the barrier is disabled or expires beyond the data.
func calendarVerticalIndex(times []int64, r CalendarBarrierRequest) (int, bool) {
	if r.HorizonMS <= 0 {
		return -1, false
	}
	expiry := times[r.Start] + r.HorizonMS
	vertical := sort.Search(len(times), func(j int) bool { return times[j] >= expiry })
	return vertical, vertical < len(times)
}

// calendarRequestValid checks a qualifying request's availability stamps (all
// no later than the start observation), side, and barrier factors.
func calendarRequestValid(r CalendarBarrierRequest, startMS int64) bool {
	if !stats.IsFinite(r.Target) {
		return false
	}
	if r.TargetAvailableMS <= 0 || r.TargetAvailableMS > startMS || r.TargetReceivedMS < r.TargetAvailableMS || r.TargetReceivedMS > startMS {
		return false
	}
	if r.SideAvailableMS <= 0 || r.SideAvailableMS > startMS || r.SideReceivedMS < r.SideAvailableMS || r.SideReceivedMS > startMS {
		return false
	}
	if r.Side != 1 && r.Side != -1 {
		return false
	}
	if !stats.IsFinite(r.ProfitFactor) || r.ProfitFactor < 0 || !stats.IsFinite(r.StopFactor) || r.StopFactor < 0 {
		return false
	}
	return r.Meta || r.ProfitFactor == r.StopFactor
}

// ExponentialUniquenessDecay is chapter4's requested exponential alternative.
// The source exercise gives no parameterization: halfLifeMass explicitly means
// cumulative event uniqueness units, newest weight1. It is fitted training
// weighting metadata and must not incorporate future event endings at inference.
func ExponentialUniquenessDecay(uniqueness []float64, halfLifeMass float64) ([]float64, error) {
	if len(uniqueness) == 0 || len(uniqueness) > 1000000 || !stats.IsFinite(halfLifeMass) || halfLifeMass <= 0 {
		return nil, errors.New("afml: invalid exponential uniqueness decay")
	}
	total := 0.
	for _, v := range uniqueness {
		if !stats.IsFinite(v) || v < 0 || v > 1 {
			return nil, errors.New("afml: invalid event uniqueness")
		}
		total += v
	}
	if total <= 0 || !stats.IsFinite(total) {
		return nil, errors.New("afml: uniqueness mass must be positive")
	}
	out := make([]float64, len(uniqueness))
	cumulative := 0.
	for i, v := range uniqueness {
		cumulative += v
		out[i] = math.Exp2(-(total - cumulative) / halfLifeMass)
	}
	return out, nil
}
