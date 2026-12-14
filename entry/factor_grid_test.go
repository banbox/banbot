package entry

import (
	"errors"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
)

func gridInstruments(t *testing.T, cals map[string]*calendar.Calendar, ids map[int32]string) []*orm.Instrument {
	t.Helper()
	service := orm.NewCalendars(nil)
	for id, cal := range cals {
		service.Set(id, cal)
	}
	var out []*orm.Instrument
	for sid, id := range ids {
		out = append(out, service.Bind(&orm.Instrument{ID: sid, Symbol: "S" + id, CalendarID: id}))
	}
	return out
}

func TestBindFactorGridCalendar(t *testing.T) {
	cn := periodsAShare(t)
	const from, to = int64(1706745600000), int64(1709251200000) // 2024-02-01 .. 2024-03-01
	t.Run("one session calendar", func(t *testing.T) {
		c := runner.Config{}
		c.Factor.TimeFrame = "1d"
		ins := gridInstruments(t, map[string]*calendar.Calendar{"XSHG": cn}, map[int32]string{1: "XSHG", 2: "XSHG"})
		if err := bindFactorGridCalendar(&c, ins, from, to, "run_timeframes"); err != nil {
			t.Fatal(err)
		}
		if c.GridCalendar != cn || c.GridCalendarID != "XSHG" {
			t.Fatalf("bound %v %q", c.GridCalendar, c.GridCalendarID)
		}
	})
	t.Run("around the clock stays on the epoch grid", func(t *testing.T) {
		c := runner.Config{}
		ins := gridInstruments(t, nil, map[int32]string{1: "", 2: "24x7"})
		if err := bindFactorGridCalendar(&c, ins, from, to, "run_timeframes"); err != nil {
			t.Fatal(err)
		}
		if c.GridCalendar != nil || c.GridCalendarID != "" {
			t.Fatalf("bound %v %q", c.GridCalendar, c.GridCalendarID)
		}
	})
	t.Run("a mixed universe follows the calendar most instruments trade on", func(t *testing.T) {
		c := runner.Config{}
		ins := gridInstruments(t, map[string]*calendar.Calendar{"XSHG": cn}, map[int32]string{1: "XSHG", 2: "XSHG", 3: ""})
		if err := bindFactorGridCalendar(&c, ins, from, to, "run_timeframes"); err != nil {
			t.Fatal(err)
		}
		if c.GridCalendarID != "XSHG" {
			t.Fatalf("reference %q", c.GridCalendarID)
		}
		// the crypto-side majority keeps the UTC grid
		c = runner.Config{}
		ins = gridInstruments(t, map[string]*calendar.Calendar{"XSHG": cn}, map[int32]string{1: "XSHG", 2: "", 3: ""})
		if err := bindFactorGridCalendar(&c, ins, from, to, "run_timeframes"); err != nil || c.GridCalendar != nil {
			t.Fatalf("majority 24x7: %v %v", err, c.GridCalendar)
		}
	})
	t.Run("a calendar that does not cover the window is a typed error", func(t *testing.T) {
		c := runner.Config{}
		c.Factor.TimeFrame = "1d"
		ins := gridInstruments(t, map[string]*calendar.Calendar{"XSHG": cn}, map[int32]string{1: "XSHG"})
		err := bindFactorGridCalendar(&c, ins, from, int64(1767225600000), "run_timeframes") // to 2026-01-01
		var list *config.IssueList
		if !errors.As(err, &list) || len(list.Issues) != 1 || list.Issues[0].Code != CodeFactorGridCalendarRange || list.Issues[0].Field != "run_timeframes" {
			t.Fatalf("err=%v", err)
		}
	})
}
