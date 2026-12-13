package engine

import (
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
)

// jobWith binds a runtime context to a job literal.
func jobWith(job *strat.StratJob, rt strat.Runtime) *strat.StratJob {
	Of(job).Eng().SetRuntime(rt)
	return job
}

// stratWith binds the runtime dependencies of a strategy literal (what State.NewStrategy does for built ones).
func stratWith(stgy *strat.TradeStrat, cfg *config.Config, accounts *rtenv.AccountBook, coreState *core.State, clock *btime.ClockState) *strat.TradeStrat {
	stgy.BindRuntime(cfg, accounts, coreState, clock)
	return stgy
}

func sessionHubCalendar(t *testing.T) (*ormCatalog.Catalog, *orm.Instrument, func(string) int64) {
	t.Helper()
	const tz = "Asia/Shanghai"
	days, err := calendar.ExpandTemplates(calendar.TemplateSpec{
		TZ: tz, From: 20240301, To: 20240331,
		Sessions: []calendar.Template{
			{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
			{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cal, err := calendar.New(days, tz, &calendar.Options{From: 20240301, To: 20240331})
	if err != nil {
		t.Fatal(err)
	}
	catalog := ormCatalog.NewCatalog()
	catalog.Calendars().Set("XSHG", cal)
	catalog.Cache(&orm.Instrument{ID: 11, Scope: "XSHG", Kind: orm.KindSpot, Symbol: "600000", CalendarID: "XSHG"})
	loc, _ := time.LoadLocation(tz)
	return catalog, catalog.BySID(11), func(text string) int64 {
		ts, err := time.ParseInLocation("2006-01-02 15:04", text, loc)
		if err != nil {
			t.Fatal(err)
		}
		return ts.UnixMilli()
	}
}
