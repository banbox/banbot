package series

import (
	"context"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

// MaxQuietGapMSecs bounds the run of minutes without a trade that is taken as fetched. A longer silence may be
// data the venue did not return, so it stays unknown and is downloaded again.
const MaxQuietGapMSecs = int64(3600_000)

// IsQuietGap reports whether the bars missing in [from, to) may be taken as minutes without a trade: the timeframe
// is below MaxQuietGapMSecs and the calendar expects at most that much trading time there, so breaks, nights,
// weekends and holidays do not count.
func IsQuietGap(cal *calendar.Calendar, tfMSecs, from, to int64) bool {
	return tfMSecs < MaxQuietGapMSecs && int64(orm.MissingBars(cal, tfMSecs, from, to))*tfMSecs <= MaxQuietGapMSecs
}

// CoverQuietGap records [from, to) of the instrument's timeFrame bars as fetched without a bar. Venues publish no
// bar for a minute without trades; a caller may only report such a gap after a fetch of it succeeded and a later
// bar exists (from = end of the stored bar before it, to = the bar after it). Without this record the buckets of
// larger timeframes holding the gap count as never fetched and are never built. Gaps over MaxQuietGapMSecs are
// left alone. The coverage is waited for before returning; a timeout is returned and nothing else is changed.
func (q Store) CoverQuietGap(ctx context.Context, exs *orm.Instrument, timeFrame string, from, to int64) *errs.Error {
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	if exs == nil || from <= 0 || to-from < tfMSecs || to-from > MaxQuietGapMSecs {
		return nil
	}
	if _, err := q.RequireKlineRuntimeOptions(); err != nil {
		return err
	}
	// only a gap behind stored data: the first fetch of an instrument proves nothing about what was before it
	covered, err := q.GetCoveredRanges(ctx, exs.ID, exs.BarTable(timeFrame), timeFrame, from-tfMSecs, from)
	if err != nil {
		return ormStorage.NewDbErr(core.ErrDbReadFail, err)
	}
	if len(covered) == 0 {
		return nil
	}
	if err := q.UpdateSRanges(ctx, exs.ID, exs.BarTable(timeFrame), timeFrame, from, to, true); err != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, err)
	}
	return q.SeriesBackend().AwaitKlineCoverage(ctx, q.Queries, exs.ID, timeFrame, from, to)
}
