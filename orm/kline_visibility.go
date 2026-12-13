package orm

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/jackc/pgx/v5"
)

// QuestDB K-line and coverage visibility. K-line rows and their sranges coverage are written through WAL tables
// and only become readable after the apply job caught up: every dependent read polls through qdbx.Visibility, and
// a window that expires reports core.ErrTimeout so callers keep their recovery markers and retry later.

// waitRead, waitSeries, waitGrace and waitVerify poll check inside the matching qdbx.Visibility window of the
// storage behind q.
func (q *Queries) waitRead(ctx context.Context, check func() (bool, error)) (bool, error) {
	return q.storage.waitRead(ctx, check)
}

func (q *Queries) waitSeries(ctx context.Context, check func() (bool, error)) (bool, error) {
	return q.storage.waitSeries(ctx, check)
}

func (q *Queries) waitGrace(ctx context.Context, check func() (bool, error)) (bool, error) {
	return q.storage.waitGrace(ctx, check)
}

// waitForQuestTimestampVisible waits for QuestDB's WAL-applied max timestamp. A successful INSERT can be
// temporarily invisible to a subsequent SELECT, so a window that expires is reported through timeoutErr (a
// retryable database-read error) while query failures and context cancellation are returned unchanged.
func waitForQuestTimestampVisible(ctx context.Context, q *Queries, query string, args []any, want time.Time, timeoutErr func() error) error {
	vis := q.storage.visibility()
	err := vis.WaitTimestamp(ctx, q.db, vis.Read(), query, args, want)
	if qdbx.IsTimeout(err) {
		return timeoutErr()
	}
	return err
}

func questKlineWindowVisible(ctx context.Context, q *Queries, sid int32, timeframe string, startMS, endMS int64) (bool, error) {
	return questKlineWindowVisibleWithExSymbol(ctx, q, sid, q.symbolByID(sid), timeframe, startMS, endMS)
}

func questKlineWindowVisibleWithExSymbol(ctx context.Context, q *Queries, sid int32, exs *Instrument, timeframe string, startMS, endMS int64) (bool, error) {
	// The instrument the caller resolved selects the family table; without one the query's catalog does.
	tblName := exs.BarTable(timeframe)
	if exs == nil {
		tblName = q.barTable(sid, timeframe)
	}
	tfMSecs := int64(utils2.TFToSecs(timeframe) * 1000)
	if startMS >= endMS || tfMSecs <= 0 {
		return false, nil
	}
	// A min/max query can mistake an interior WAL hole for a complete range.
	// Stream timestamps instead: recovery is cold-path work, and this preserves
	// the physical-row evidence without loading OHLCV values into memory.
	sqlText := fmt.Sprintf(`SELECT cast(ts as long)/1000 FROM %s
WHERE sid = $1 AND ts >= cast($2 as timestamp) AND ts < cast($3 as timestamp)
ORDER BY ts`, tblName)
	rows, err := q.db.Query(ctx, sqlText, sid, startMS*1000, endMS*1000)
	if err != nil {
		return false, err
	}
	defer rows.Close()

	var (
		firstTime int64
		lastTime  int64
		found     bool
		holes     []MSRange
	)
	for rows.Next() {
		var current int64
		if err := rows.Scan(&current); err != nil {
			return false, err
		}
		if !found {
			firstTime = current
			found = true
		} else if current > lastTime+tfMSecs {
			holes = append(holes, MSRange{Start: lastTime + tfMSecs, Stop: current})
		}
		lastTime = current
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	if !found {
		return false, nil
	}
	if firstTime > startMS {
		holes = append(holes, MSRange{Start: startMS, Stop: firstTime})
	}
	if lastTime+tfMSecs < endMS {
		holes = append(holes, MSRange{Start: lastTime + tfMSecs, Stop: endMS})
	}
	if len(holes) == 0 {
		return true, nil
	}
	return questKlineWindowHolesAllowedWithExSymbol(q.exchange, exs, timeframe, startMS, endMS, tfMSecs, holes)
}

func questKlineWindowHolesAllowedWithExSymbol(exchange banexg.BanExchange, exs *Instrument, timeframe string, startMS, endMS, tfMSecs int64, holes []MSRange) (bool, error) {
	// A missing catalog entry cannot prove that a gap is non-trading time, so
	// fail closed and retain the pending marker for a later recovery pass.
	if exs == nil {
		return false, nil
	}
	// Gaps without expected bars (breaks, nights, weekends, holidays of the instrument's calendar) are not
	// missing rows. A round-the-clock instrument expects a bar at every step.
	cal := exs.Calendar()
	remaining := expectedHoles(cal, tfMSecs, holes)
	if len(remaining) == 0 {
		return true, nil
	}
	if exchange == nil {
		// Without the owner's adapter the tolerated size of a 1m gap is unknown. Report it instead of polling
		// until the visibility timeout.
		return false, fmt.Errorf("QuestDB kline hole check for %s requires an exchange adapter", exs.Key())
	}
	if tfMSecs != 60_000 {
		return false, nil
	}
	minHole := exchange.Info().Min1mHole
	filtered := remaining[:0]
	for _, hole := range remaining {
		if cal.BarCount(tfMSecs, hole.Start, hole.Stop) > minHole {
			filtered = append(filtered, hole)
		}
	}
	return len(filtered) == 0, nil
}

func waitForQuestKlineWindowVisible(ctx context.Context, q *Queries, sid int32, timeframe string, startMS, endMS int64) (bool, *errs.Error) {
	visible, err := q.waitRead(ctx, func() (bool, error) {
		ok, err := questKlineWindowVisible(ctx, q, sid, timeframe, startMS, endMS)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return false, err
		}
		return ok, nil
	})
	if err != nil {
		return false, NewDbErr(core.ErrDbReadFail, err)
	}
	if !visible {
		return false, errs.NewMsg(core.ErrTimeout,
			"questdb kline window not visible before timeout: sid=%d timeframe=%s start=%d end=%d",
			sid, timeframe, startMS, endMS)
	}
	return true, nil
}

func questKlineCoverageVisible(ctx context.Context, q *Queries, sid int32, timeframe string, startMS, endMS int64) (bool, error) {
	unlock := q.LockCompactTableRead("sranges_q")
	defer unlock()
	spans, err := q.loadSRangesSpansFromDB(ctx, sid, q.barTable(sid, timeframe), timeframe, startMS, endMS)
	if err != nil {
		return false, err
	}
	covered := make([]MSRange, 0, len(spans))
	for _, span := range spans {
		if span.StopMs <= span.StartMs {
			continue
		}
		if !span.HasData {
			// A hole recorded between the bars of the insert (updateKHoles) is part of the written coverage.
			// A known-empty span over stored bars is stale: the has-data record that replaces it is not visible yet.
			hasBars, barErr := questKlineBarsStored(ctx, q, sid, timeframe, span.StartMs, span.StopMs)
			if barErr != nil {
				return false, barErr
			}
			if hasBars {
				continue
			}
		}
		covered = append(covered, MSRange{Start: span.StartMs, Stop: span.StopMs})
	}
	missing := subtractMSRanges(MSRange{Start: startMS, Stop: endMS}, mergeMSRanges(covered))
	return len(missing) == 0, nil
}

// questKlineBarsStored reports whether the bar table holds a bar of the sid in [startMS, endMS).
func questKlineBarsStored(ctx context.Context, q *Queries, sid int32, timeframe string, startMS, endMS int64) (bool, error) {
	rows, err := q.db.Query(ctx, fmt.Sprintf(`select cast(ts as long)/1000 from %s
where sid=%d and ts >= cast(%v as timestamp) and ts < cast(%v as timestamp) limit 1`,
		q.barTable(sid, timeframe), sid, startMS*1000, endMS*1000))
	if err != nil {
		return false, err
	}
	defer rows.Close()
	found := rows.Next()
	return found, rows.Err()
}

func waitForQuestKlineCoverageVisible(ctx context.Context, q *Queries, sid int32, timeframe string, startMS, endMS int64) *errs.Error {
	ok, err := q.waitGrace(ctx, func() (bool, error) {
		visible, err := questKlineCoverageVisible(ctx, q, sid, timeframe, startMS, endMS)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return false, err
		}
		return visible, nil
	})
	if err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	if !ok {
		return errs.NewMsg(core.ErrTimeout,
			"questdb kline coverage not visible before timeout: sid=%d timeframe=%s start=%d end=%d",
			sid, timeframe, startMS, endMS)
	}
	return nil
}

// WaitForSeriesCoverageVisible waits until QuestDB's persisted sranges snapshot, rather than the in-process
// cache, answers the complete requested interval. Repositories that are not database-backed answer at once.
func WaitForSeriesCoverageVisible(ctx context.Context, repo SeriesRepo, info *SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	db, ok := repo.(*dbSeriesRepo)
	if !ok || db == nil || db.storage == nil || startMS >= endMS {
		return nil
	}
	return seriesBackendOf(db.storage).AwaitSeriesCoverage(ctx, db, info, sid, startMS, endMS)
}

// awaitSeriesCoverageQuest is WaitForSeriesCoverageVisible of a QuestDB repository.
func awaitSeriesCoverageQuest(ctx context.Context, db *dbSeriesRepo, info *SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	if err := ValidateSeriesInfo(info); err != nil {
		return err
	}
	q, conn, err := db.conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	return waitForQuestSeriesCoverageVisible(ctx, q, info, sid, startMS, endMS)
}

func waitForQuestSeriesCoverageVisible(ctx context.Context, q *Queries, info *SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	binding := normalizedSeriesBinding(info.Binding)
	ok, err := q.waitGrace(ctx, func() (bool, error) {
		unlock := q.LockCompactTableRead("sranges_q")
		defer unlock()
		spans, err := q.loadSRangesSpansFromDB(ctx, sid, binding.Table, info.TimeFrame, startMS, endMS)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return false, err
		}
		answered := make([]MSRange, 0, len(spans))
		for _, span := range spans {
			answered = append(answered, MSRange{Start: span.StartMs, Stop: span.StopMs})
		}
		return len(subtractMSRanges(MSRange{Start: startMS, Stop: endMS}, mergeMSRanges(answered))) == 0, nil
	})
	if err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	if !ok {
		return errs.NewMsg(core.ErrTimeout,
			"questdb series coverage not visible before timeout: table=%s sid=%d timeframe=%s start=%d end=%d",
			binding.Table, sid, info.TimeFrame, startMS, endMS)
	}
	return nil
}

func waitForQuestKlineTimestampVisible(ctx context.Context, q *Queries, sid int32, timeframe string, timeMS int64) *errs.Error {
	tblName := q.barTable(sid, timeframe)
	sqlText := fmt.Sprintf(`SELECT count(*) > 0 FROM %s
	WHERE sid = $1 AND ts = cast($2 as timestamp)`, tblName)
	// The row was just written through WAL; bulk backfill after downtime can keep the
	// apply job behind for longer than the generic read-after-write timeout.
	ok, err := q.waitGrace(ctx, func() (bool, error) {
		var visible bool
		if err := q.db.QueryRow(ctx, sqlText, sid, timeMS*1000).Scan(&visible); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return false, err
		}
		return visible, nil
	})
	if err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	if !ok {
		// A suspended WAL table accepts inserts but never applies them: waiting longer or
		// restarting cannot help, so name the state instead of reporting a plain timeout.
		if _, _, suspended, walErr := queryCompactWalFallback(ctx, q.db, tblName); walErr == nil && suspended {
			return errs.NewMsg(core.ErrDbReadFail,
				"questdb WAL table %s is suspended, written rows stay invisible: sid=%d timeframe=%s time=%d; "+
					"fix the cause in the QuestDB log, then run: ALTER TABLE %s RESUME WAL",
				tblName, sid, timeframe, timeMS, tblName)
		}
		return errs.NewMsg(core.ErrTimeout,
			"questdb kline row not visible before timeout: sid=%d timeframe=%s time=%d", sid, timeframe, timeMS)
	}
	return nil
}

func waitForQuestKlineRangeVisible(ctx context.Context, q *Queries, sid int32, timeframe string, wantStart, wantEnd int64) (int64, int64, *errs.Error) {
	visible, err := q.waitRead(ctx, func() (bool, error) {
		return questKlineWindowVisible(ctx, q, sid, timeframe, wantStart, wantEnd)
	})
	if err != nil {
		return 0, 0, NewDbErr(core.ErrDbReadFail, err)
	}
	if !visible {
		return 0, 0, errs.NewMsg(core.ErrTimeout,
			"questdb kline range not visible before timeout: sid=%d timeframe=%s start=%d end=%d",
			sid, timeframe, wantStart, wantEnd)
	}
	return wantStart, wantEnd, nil
}
