package data

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// EnsureCalendars loads the trading calendars the run of deps needs for instruments into the calendar service
// of the runtime's catalog (ormCatalog.Catalog.Calendars), from where every instrument reads its calendar by a
// pointer load. Instruments that trade around the clock cost nothing.
//
//   - Back-test: the configured time range must be covered, else the error is returned: a session market must
//     not silently run on the round-the-clock grid. One CalendarLiveLookback before the range is loaded as well
//     when it is available, for warm-up; a warm-up that reaches further falls back to fixed-length bars.
//   - Live: CalendarLiveLookback behind and CalendarLiveHorizon ahead of now. Call it again periodically, it
//     extends the horizon when half of it is used up. Errors are returned for the caller to log: a calendar
//     that cannot be extended keeps its loaded range.
//
// Calendars are extended through the data venue of each instrument's market when that venue provides them,
// otherwise the stored calendars are used.
func EnsureCalendars(deps *RuntimeDeps, instruments []*orm.Instrument) *errs.Error {
	if deps == nil || deps.Symbols == nil || len(instruments) == 0 {
		return nil
	}
	calendars := deps.Symbols.Calendars()
	// Group the session-calendar instruments by the venue that serves them.
	groups := make(map[banexg.BanExchange][]*orm.Instrument)
	for _, ins := range instruments {
		if calendars.Ref(ins) == nil {
			continue
		}
		exchange := deps.For(ins).Venue()
		groups[exchange] = append(groups[exchange], ins)
	}
	if len(groups) == 0 {
		return nil
	}
	ctx := deps.Context()
	live := deps.IsLive()
	timeRange := deps.TimeRange()
	var firstErr *errs.Error
	for exchange, group := range groups {
		need := orm.CalendarNeed{Instruments: group}
		if exchange != nil {
			venue := exchange
			need.Venue = venue
			need.MarketOf = func(ins *orm.Instrument) *banexg.Market {
				market, err := download.LookupVenueMarket(venue, ins.Symbol)
				if err != nil {
					return nil
				}
				return market
			}
		}
		var err *errs.Error
		switch {
		case live:
			err = calendars.EnsureLive(ctx, need, deps.UTCStamp())
		case timeRange != nil && timeRange.EndMS > timeRange.StartMS:
			need.StartMS, need.EndMS = timeRange.StartMS, timeRange.EndMS
			if err = calendars.Ensure(ctx, need); err == nil {
				need.StartMS -= orm.CalendarLiveLookback
				if warmErr := calendars.Ensure(ctx, need); warmErr != nil {
					deps.Logger().Info("calendars do not cover the warm-up margin before the back-test range",
						zap.String("detail", warmErr.Short()))
				}
			}
		}
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
