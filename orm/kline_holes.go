package orm

import (
	"github.com/banbox/banbot/market/calendar"
)

// barHoles returns the ranges of [startMS, endMS), by bar label, where a series with the bars at barTimes
// (ascending labels of timeframe tfMS) lacks bars the calendar expects. Time outside trading sessions holds no
// expected bar and is never a hole. On an always-open calendar this is the plain fixed-step scan.
func BarHoles(cal *calendar.Calendar, barTimes []int64, tfMS, startMS, endMS int64) []MSRange {
	holes := make([]MSRange, 0)
	cur := startMS
	for _, barTime := range barTimes {
		if barTime < cur {
			continue
		}
		if barTime >= endMS {
			break
		}
		if barTime > cur {
			holes = append(holes, MSRange{Start: cur, Stop: barTime})
		}
		cur = cal.Bind(tfMS).Next(barTime)
	}
	if cur < endMS {
		holes = append(holes, MSRange{Start: cur, Stop: endMS})
	}
	return ExpectedHoles(cal, tfMS, holes)
}

// expectedHoles keeps the parts of candidate holes (ranges by bar label) in which the calendar expects bars
// and moves their start to the first expected bar. On a calendar whose holidays are unknown (expanded from
// session templates) a trading day that is missing as a whole is not a hole: it was most likely a holiday.
func ExpectedHoles(cal *calendar.Calendar, tfMS int64, holes []MSRange) []MSRange {
	if cal.Full() || len(holes) == 0 {
		return holes
	}
	out := holes[:0:0]
	add := func(start, stop int64) {
		if start >= stop {
			return
		}
		if n := len(out); n > 0 && out[n-1].Stop >= start {
			out[n-1].Stop = max(out[n-1].Stop, stop)
			return
		}
		out = append(out, MSRange{Start: start, Stop: stop})
	}
	tolerant := !cal.HolidaysKnown()
	for _, hole := range holes {
		first := cal.Bind(tfMS).First(hole.Start)
		if first >= hole.Stop {
			continue
		}
		if !tolerant {
			add(first, hole.Stop)
			continue
		}
		if tfMS >= 86_400_000 {
			// Every missing daily bar is a whole missing day.
			continue
		}
		for first < hole.Stop {
			open, cls, ok := cal.Bind(tfMS).DayOf(first)
			if !ok {
				add(first, hole.Stop)
				break
			}
			if first > open || cal.Bind(tfMS).Count(hole.Stop, cls) > 0 {
				// The day has bars before or after the hole: a real in-session gap.
				add(first, min(hole.Stop, cls))
			}
			first = cal.Bind(tfMS).First(cls)
		}
	}
	return out
}

// ClosedRanges returns the non-trading time of an instrument inside [startMS, stopMS): breaks, nights,
// weekends and holidays of its calendar, nil for instruments that trade around the clock.
func ClosedRanges(ins *Instrument, startMS, stopMS int64) [][2]int64 {
	return ins.Calendar().ClosedRanges(startMS, stopMS)
}

// MissingBars returns how many bars of tfMS with labels in [startMS, endMS) a calendar expects, given that the
// series has none of them: the size of a data hole in trading bars. Breaks, nights, weekends and holidays hold
// no expected bar. On a calendar whose holidays are unknown a trading day that is missing as a whole is not
// counted either (see expectedHoles). Around the clock it is the fixed-step count.
func MissingBars(cal *calendar.Calendar, tfMS, startMS, endMS int64) int {
	if tfMS <= 0 || startMS >= endMS {
		return 0
	}
	if cal.Full() {
		return int((endMS - startMS) / tfMS)
	}
	num := 0
	for _, hole := range ExpectedHoles(cal, tfMS, []MSRange{{Start: startMS, Stop: endMS}}) {
		num += cal.Bind(tfMS).Count(hole.Start, hole.Stop)
	}
	return num
}
