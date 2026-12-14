package readmodel

import (
	"encoding/json"
	"fmt"
	"slices"
	"sort"
)

// Schedule is the decoded weekly session template a calendar stands for (CalendarCoverage.Template): the clock
// times of its bar-forming sessions (regular and night) in the calendar's zone, plus the gaps between them. It
// is nil for calendars without a template, such as provider calendars.
type Schedule struct {
	TZ       string            `json:"tz"`
	Sessions []ScheduleSession `json:"sessions"`
	Breaks   []ScheduleBreak   `json:"breaks"` // gaps between sessions of one kind and weekday set
}

// ScheduleSession is one recurring session. Weekdays are the days it starts on (0 = Sunday .. 6 = Saturday);
// a stored mask of 0 means Monday to Friday. Start and End are local clock times; the session ends on the next
// date when NextDay is set.
type ScheduleSession struct {
	Kind     string `json:"kind"` // regular night
	Weekdays []int  `json:"weekdays"`
	Start    string `json:"start"` // HH:MM
	End      string `json:"end"`   // HH:MM, on the next date when next_day
	StartMin int    `json:"start_min"`
	EndMin   int    `json:"end_min"` // minutes from the local midnight of the start date, > 1440 after midnight
	NextDay  bool   `json:"next_day"`
}

// ScheduleBreak is the gap between two consecutive sessions of one kind that run on the same weekdays.
type ScheduleBreak struct {
	Kind     string `json:"kind"` // always "break"
	Weekdays []int  `json:"weekdays"`
	Start    string `json:"start"`
	End      string `json:"end"`
	StartMin int    `json:"start_min"`
	EndMin   int    `json:"end_min"`
	NextDay  bool   `json:"next_day"`
}

// ParseSchedule decodes a stored calendar template; nil for "".
func ParseSchedule(template string) (*Schedule, error) {
	if template == "" {
		return nil, nil
	}
	var doc struct {
		TZ       string `json:"tz"`
		Sessions []struct {
			Kind  string `json:"kind"`
			Days  uint8  `json:"days"`
			Start int    `json:"start"`
			End   int    `json:"end"`
		} `json:"sessions"`
	}
	if err := json.Unmarshal([]byte(template), &doc); err != nil {
		return nil, fmt.Errorf("readmodel: decode calendar template: %w", err)
	}
	sc := &Schedule{TZ: doc.TZ, Sessions: make([]ScheduleSession, 0, len(doc.Sessions)), Breaks: []ScheduleBreak{}}
	type group struct {
		kind string
		days string
	}
	groups := map[group][]ScheduleSession{}
	for _, t := range doc.Sessions {
		s := ScheduleSession{Kind: t.Kind, Weekdays: weekdaysOf(t.Days), Start: clock(t.Start), End: clock(t.End),
			StartMin: t.Start, EndMin: t.End, NextDay: t.End >= 1440}
		sc.Sessions = append(sc.Sessions, s)
		g := group{s.Kind, fmt.Sprint(s.Weekdays)}
		groups[g] = append(groups[g], s)
	}
	for _, list := range groups {
		sort.SliceStable(list, func(i, j int) bool { return list[i].StartMin < list[j].StartMin })
		for i := 1; i < len(list); i++ {
			prev, next := list[i-1], list[i]
			if prev.EndMin >= next.StartMin {
				continue
			}
			sc.Breaks = append(sc.Breaks, ScheduleBreak{Kind: "break", Weekdays: prev.Weekdays, Start: clock(prev.EndMin), End: clock(next.StartMin),
				StartMin: prev.EndMin, EndMin: next.StartMin, NextDay: next.StartMin >= 1440})
		}
	}
	sort.SliceStable(sc.Breaks, func(i, j int) bool {
		a, b := sc.Breaks[i], sc.Breaks[j]
		if a.StartMin != b.StartMin {
			return a.StartMin < b.StartMin
		}
		return slices.Compare(a.Weekdays, b.Weekdays) < 0
	})
	return sc, nil
}

// weekdaysOf expands a template day mask (bit i = weekday i, 0 = Sunday); 0 means Monday to Friday.
func weekdaysOf(mask uint8) []int {
	if mask == 0 {
		return []int{1, 2, 3, 4, 5}
	}
	out := make([]int, 0, 7)
	for i := 0; i < 7; i++ {
		if mask&(1<<i) != 0 {
			out = append(out, i)
		}
	}
	return out
}

func clock(min int) string {
	min %= 1440
	return fmt.Sprintf("%02d:%02d", min/60, min%60)
}
