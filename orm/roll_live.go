package orm

import (
	"context"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banexg/errs"
)

// Live side of the roll table: which trading day has closed, and which contracts still lack its daily bar. The
// derivation itself (SyncRollTable) is the one the back-test uses; the live driver (data/live_roll_sync.go) only
// decides WHEN to run it, so that the table written after the close of day D holds exactly what a back-test run
// over the same stored bars would write.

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
		label, _, found := cal.Bucket(86400, closeMS-1)
		if !found {
			return RollDay{}, false
		}
		return RollDay{Date: date, LabelMS: label, CloseMS: closeMS}, true
	}
	return RollDay{}, false
}

// rollHasBar tells whether a stored daily bar of ins starts at dayMS. StorageHooks.RollHasBar replaces it in
// tests without bar tables.
func rollHasBar(ctx context.Context, q *Queries, ins *Instrument, dayMS int64) (bool, *errs.Error) {
	if hook := Attached[rollHooks](q.storage).HasBar; hook != nil {
		return hook(ctx, q, ins, dayMS)
	}
	rows, err := q.Read(ctx, ReadRequest{Ins: ins, TimeFrame: "1d", Fields: []string{klineClose}, StartMS: dayMS, EndMS: dayMS + 1, Limit: 1, WithUnfinished: false})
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
func (q *Queries) RollInputGaps(ctx context.Context, cont *Instrument, dayMS int64) ([]*Instrument, *errs.Error) {
	if err := q.rollCheck(cont); err != nil {
		return nil, err
	}
	var gaps []*Instrument
	for _, ins := range q.catalogState().ContractsOf(cont) {
		if ins.ListMs > 0 && ins.ListMs > dayMS+86400000 || ins.Expiry > 0 && ins.Expiry < dayMS {
			continue
		}
		has, err := rollHasBar(ctx, q, ins, dayMS)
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
	HasBar   func(ctx context.Context, q *Queries, ins *Instrument, dayMS int64) (bool, *errs.Error)
	ReadBars func(ctx context.Context, q *Queries, ins *Instrument, endMS int64) ([]RollBar, *errs.Error)
}
