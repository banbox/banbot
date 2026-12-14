package portfolio

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/ormtest"
)

// Realised profit belongs to the trading day the order exited on, the day /today_num counts it on: an order
// entered on Monday and closed on Tuesday is Tuesday's profit, whatever the calendar.
func TestRealisedByDayUsesTheExitDay(t *testing.T) {
	mon := int64(1_717_372_800_000) // 2024-06-03 00:00 UTC
	day := int64(86_400_000)
	order := func(enter, exit int64) *ormo.InOutOrder {
		return &ormo.InOutOrder{IOrder: &ormo.IOrder{EnterAt: enter, ExitAt: exit}}
	}
	for name, cal := range map[string]*calendar.Calendar{
		"24h": calendar.FullDay, "ashare": ormtest.TestAShareCalendar(t, 20240101, 20241231),
	} {
		d := realisedByDay{}
		d.add(cal, order(mon+2*3600_000, mon+day+2*3600_000), 10)    // entered Monday, exited Tuesday
		d.add(cal, order(mon+day+1*3600_000, mon+day+3*3600_000), 5) // entered and exited Tuesday
		d.add(cal, order(mon+2*3600_000, mon+2*day+3*3600_000), -3)  // entered Monday, exited Wednesday
		if got := d.series(); !slices.Equal(got, []float64{15, -3}) {
			t.Errorf("%s: daily profits = %v, want [15 -3] (Tuesday, Wednesday)", name, got)
		}
	}
}
