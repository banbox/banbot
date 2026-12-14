package entry

import (
	"fmt"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/panel"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
)

// Codes of the Issue a factor run carries when its decision grid cannot be bound to a calendar.
const (
	// CodeFactorGridCalendarRange: the reference calendar does not cover the run window, so the bar ends of the
	// decision grid are unknown there.
	CodeFactorGridCalendarRange = "factor_grid_calendar_range"
)

// bindFactorGridCalendar binds the decision grid of a factor run to the calendar its instruments' bars are labelled
// with. One rule serves the replay, the live engine and the shared live sources (fcore.GridClock): a decision falls
// where a bar of the decision timeframe ends on the reference calendar, the same bar ends the time-series engine
// and the aggregator produce. Around the clock that is the UTC epoch grid.
//
// A universe may span calendars (a crypto reference next to stocks, two exchanges). The grid follows ONE reference
// calendar, the one most instruments trade on (smallest id on a tie, the rule of fpanel.MajorityCalendar);
// instruments of another calendar are read with as-of streams (a plain field of theirs ends off the grid, and the
// run reports it as factor_grid_misaligned). The calendar must cover [startMS, endMS) when the window is known
// (startMS < endMS); live runs pass none.
func bindFactorGridCalendar(c *runner.Config, instruments []*orm.Instrument, startMS, endMS int64, field string) error {
	byID := map[string]*calendar.Calendar{}
	sids := make([]int32, 0, len(instruments))
	own := map[int32]string{}
	for _, ins := range instruments {
		if ins == nil {
			continue
		}
		cal := ins.Calendar()
		id := calendar.FullDayID
		if !cal.Full() {
			id = ins.CalendarID
		}
		byID[id] = cal
		sids = append(sids, ins.ID)
		own[ins.ID] = id
	}
	if len(sids) == 0 {
		return nil
	}
	id := fpanel.MajorityCalendar(sids, func(sid int32) (string, bool) { return own[sid], true })
	cal := byID[id]
	if cal.Full() {
		c.GridCalendar, c.GridCalendarID = nil, ""
		return nil
	}
	if startMS < endMS && (!cal.Covers(startMS) || !cal.Covers(endMS-1)) {
		lo, hi := cal.Range()
		return &config.IssueList{Issues: []config.Issue{*config.NewIssue(CodeFactorGridCalendarRange, field,
			"calendar %s covers [%d, %d) but the run window is [%d, %d): the decision grid of %s bars is unknown outside it; sync the calendar over the window",
			id, lo, hi, startMS, endMS, c.Factor.TimeFrame)}}
	}
	c.GridCalendar, c.GridCalendarID = cal, id
	return nil
}

// bindFactorLiveGrid is bindFactorGridCalendar over the live binding's instruments of the strategy's universe.
func bindFactorLiveGrid(c *runner.Config, symbols map[int32]*orm.Instrument) error {
	var instruments []*orm.Instrument
	for _, pool := range [][]int32{c.Snapshot.Universe.Reference, c.Snapshot.Universe.Investable, c.Snapshot.Universe.Tracked, c.Snapshot.Universe.Evaluation} {
		for _, sid := range pool {
			if ins := symbols[sid]; ins != nil && !slices.Contains(instruments, ins) {
				instruments = append(instruments, ins)
			}
		}
	}
	if err := bindFactorGridCalendar(c, instruments, 0, 0, "decision"); err != nil {
		return fmt.Errorf("factor %s: %w", c.StrategyID, err)
	}
	return nil
}
