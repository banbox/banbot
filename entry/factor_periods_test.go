package entry

import (
	"testing"

	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/market/calendar"
)

func periodsAShare(t *testing.T) *calendar.Calendar {
	t.Helper()
	c, err := calendar.NewFromTemplates(calendar.TemplateSpec{
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 690}, {Kind: calendar.KindRegular, Start: 780, End: 900}},
		TZ:       "Asia/Shanghai", From: 20240101, To: 20241231,
		Holidays: []int32{20240101, 20240209, 20240212, 20240213, 20240214, 20240215, 20240216, 20240404, 20240405, 20240501,
			20240502, 20240503, 20240610, 20240916, 20240917, 20241001, 20241002, 20241003, 20241004, 20241007},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// A label keeps the wall-clock annualisation of a 24x7 universe and re-annualises with the trading calendar of a
// session market; a label whose periods were set explicitly is never touched.
func TestCalendarLabelPeriods(t *testing.T) {
	const hour, day = int64(3600000), int64(86400000)
	endMS := int64(1734681600000) // 2024-12-20
	cn := periodsAShare(t)
	for _, tc := range []struct {
		name         string
		horizon      int64
		cals         []*calendar.Calendar
		explicit     float64
		lo, hi       float64
		wantUnchaged bool
	}{
		{"24x7 hourly keeps the wall clock", hour, []*calendar.Calendar{calendar.FullDay}, 0, 0, 0, true},
		{"no calendar keeps the wall clock", day, nil, 0, 0, 0, true},
		{"a-share daily counts trading days", day, []*calendar.Calendar{cn}, 0, 238, 248, false},
		{"a-share hourly counts trading hours", hour, []*calendar.Calendar{cn}, 0, 238 * 4, 248 * 4, false},
		{"explicit periods are kept", day, []*calendar.Calendar{cn}, 12, 12, 12, false},
	} {
		labels := []research.LabelSpec{{Name: "l", Horizon: tc.horizon, PeriodsPerYear: wallClockPeriodsPerYear(tc.horizon)}}
		if tc.explicit > 0 {
			labels[0].PeriodsPerYear = tc.explicit
		}
		before := labels[0].PeriodsPerYear
		calendarLabelPeriods(labels, endMS, tc.cals)
		got := labels[0].PeriodsPerYear
		if tc.wantUnchaged && got != before {
			t.Errorf("%s: %v changed to %v", tc.name, before, got)
		} else if !tc.wantUnchaged && (got < tc.lo || got > tc.hi) {
			t.Errorf("%s: %v outside [%v, %v]", tc.name, got, tc.lo, tc.hi)
		}
	}
	if got := wallClockPeriodsPerYear(3600000); got != 365.25*86400000/3600000 {
		t.Errorf("default hourly = %v", got)
	}
}
