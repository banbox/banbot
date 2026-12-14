package download

import (
	"context"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// RollDay is a trading day of a continuous instrument's calendar that has closed.
type RollDay struct {
	Date    int32 // trading date, YYYYMMDD
	LabelMS int64 // time label of the day's daily bar (the bucket start of the 1d timeframe)
	CloseMS int64 // end of the day's last session
}

// LastClosedRollDay returns the newest trading day of cal whose last session ended at or before nowMS-delayMS: the
// day whose daily bars are final. ok is false while no day has closed inside the calendar's range. An always-open
// calendar closes a day at every UTC midnight.
func LastClosedRollDay(cal *calendar.Calendar, nowMS, delayMS int64) (RollDay, bool) {
	t := nowMS - delayMS
	if cal == nil {
		return RollDay{}, false
	}
	const msDay = int64(86400000)
	if cal.Full() {
		closeMS := (t / msDay) * msDay
		date, ok := cal.TradingDay(closeMS - 1)
		if !ok {
			return RollDay{}, false
		}
		return RollDay{Date: date, LabelMS: closeMS - msDay, CloseMS: closeMS}, true
	}
	prev, ok := cal.PrevClose(t)
	// The newest close may end a break of a day that is still trading: that day is not final, the one before is.
	for range 2 {
		if !ok {
			return RollDay{}, false
		}
		open, closeMS, found := cal.TradingDayAt(prev - 1)
		if !found {
			return RollDay{}, false
		}
		if closeMS > t {
			prev, ok = cal.PrevClose(open - 1)
			continue
		}
		date, found := cal.TradingDay(closeMS - 1)
		if !found {
			return RollDay{}, false
		}
		label, _, found := cal.Bind(86400_000).Bucket(closeMS - 1)
		if !found {
			return RollDay{}, false
		}
		return RollDay{Date: date, LabelMS: label, CloseMS: closeMS}, true
	}
	return RollDay{}, false
}

// rollHasBar tells whether a stored daily bar of ins starts at dayMS. StorageHooks.RollHasBar replaces it in
// tests without bar tables.
func rollHasBar(ctx context.Context, q *storage.Queries, ins *orm.Instrument, dayMS int64) (bool, *errs.Error) {
	if hook := storage.Attached[rollHooks](q.Store).HasBar; hook != nil {
		return hook(ctx, q, ins, dayMS)
	}
	rows, err := series.On(q).Read(ctx, series.ReadRequest{Ins: ins, TimeFrame: "1d", Fields: []string{orm.KlineClose}, StartMS: dayMS, EndMS: dayMS + 1, Limit: 1, WithUnfinished: false})
	if err != nil {
		return false, err
	}
	for _, row := range rows {
		if row != nil && row.TimeMS == dayMS {
			return true, nil
		}
	}
	return false, nil
}

// RollInputGaps lists the contracts of cont that should have a daily bar for the trading day labelled dayMS and
// have none stored yet: contracts listed by then and not expired before it. A contract that did not trade that day
// appears here until the caller decides to give up on it (the live driver asks the venue once and then accepts the
// absence).
func (q Store) RollInputGaps(ctx context.Context, cont *orm.Instrument, dayMS int64) ([]*orm.Instrument, *errs.Error) {
	if err := q.rollCheck(cont); err != nil {
		return nil, err
	}
	var gaps []*orm.Instrument
	for _, ins := range catalog.On(q.Queries).CatalogState().ContractsOf(cont) {
		if ins.ListMs > 0 && ins.ListMs > dayMS+86400000 || ins.Expiry > 0 && ins.Expiry < dayMS {
			continue
		}
		has, err := rollHasBar(ctx, q.Queries, ins, dayMS)
		if err != nil {
			return nil, err
		}
		if !has {
			gaps = append(gaps, ins)
		}
	}
	return gaps, nil
}

// rollHooks are the test seams of the roll sync: HasBar replaces the stored-daily-bar probe, ReadBars the read of
// the raw daily bars of a contract that start before endMS.
type rollHooks struct {
	HasBar   func(ctx context.Context, q *storage.Queries, ins *orm.Instrument, dayMS int64) (bool, *errs.Error)
	ReadBars func(ctx context.Context, q *storage.Queries, ins *orm.Instrument, endMS int64) ([]orm.RollBar, *errs.Error)
}
