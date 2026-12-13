package base

import (
	"context"
	"math"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
)

const maxExcursionBars = 1000

type excursionArgs struct {
	InstrumentRef
	TimeFrame string  `query:"timeframe" validate:"required"`
	EntryMS   int64   `query:"entry_ms" validate:"required"`
	ExitMS    int64   `query:"exit_ms" validate:"required"`
	Entry     float64 `query:"entry_price" validate:"required"`
	Exit      float64 `query:"exit_price" validate:"required"`
	Short     bool    `query:"short"`
}

type orderExcursion struct {
	MAE  float64 `json:"mae"`
	MFE  float64 `json:"mfe"`
	Bars int     `json:"bars"`
}

func (h klineHandlers) getOrderExcursion(c *fiber.Ctx) error {
	if err := h.validate(); err != nil {
		return err
	}
	var args excursionArgs
	if err := VerifyArg(c, &args, ArgQuery); err != nil {
		return err
	}
	seconds, err := utils.TFToSecSafe(args.TimeFrame)
	if err != nil || seconds <= 0 || seconds > 31*24*60*60 ||
		args.EntryMS < 100_000_000_000 || args.ExitMS < args.EntryMS || args.ExitMS >= 10_000_000_000_000 ||
		!positivePrice(args.Entry) || !positivePrice(args.Exit) {
		return fiber.NewError(fiber.StatusBadRequest, "invalid order excursion inputs")
	}
	exs, symbolErr := ResolveInstrument(h.deps.Symbols, args.InstrumentRef)
	if symbolErr != nil {
		return symbolErr
	}
	starts, end, ok := excursionBarStarts(exs.Calendar(), seconds, args.EntryMS, args.ExitMS)
	if !ok || len(starts) < 1 || len(starts) > maxExcursionBars {
		return c.JSON(fiber.Map{"data": nil})
	}
	start := starts[0]
	// only instruments of the runtime's markets are measured
	if _, venueErr := h.exchange(exs); venueErr != nil {
		return fiber.ErrNotFound
	}
	query, release, queryErr := h.queries(exs)
	if queryErr != nil {
		return queryErr
	}
	defer release()
	ctx, cancel := context.WithTimeout(c.UserContext(), 3*time.Second)
	defer cancel()
	rows, readErr := series.On(query.WithReadContext(ctx)).Read(context.Background(), series.ReadRequest{Ins: exs, TimeFrame: args.TimeFrame, Fields: []string{"high", "low"}, StartMS: start, EndMS: end, Limit: maxExcursionBars, WithUnfinished: false})
	if readErr != nil {
		return readErr
	}
	return c.JSON(fiber.Map{"data": measureExcursionBars(args, rows, starts)})
}

// excursionBarStarts lists the start times of the bars of timeframe tfSecs fully after the entry and before the
// bar holding the exit, on the bar grid of the instrument's calendar (a 24x7 market: the epoch-aligned grid; a
// session market: its session buckets, so lunch breaks, closed days and the trading-day roll are skipped). end is
// the exclusive query bound (the start of the bar holding the exit). ok is false when the calendar has no bar for
// the order's times.
func excursionBarStarts(cal *calendar.Calendar, tfSecs int, entryMS, exitMS int64) (starts []int64, end int64, ok bool) {
	period := int64(tfSecs) * 1000
	if cal == nil || cal.Is24x7() {
		start, end := utils.AlignTfMSecs(entryMS, period), utils.AlignTfMSecs(exitMS, period)
		if start < entryMS {
			start += period
		}
		if count := (end - start) / period; count >= 1 && count <= maxExcursionBars {
			for ts := start; ts < end; ts += period {
				starts = append(starts, ts)
			}
		}
		return starts, end, true
	}
	end, ok = excursionBucketStart(cal, tfSecs, exitMS)
	if !ok {
		return nil, 0, false
	}
	cur, ok := excursionBucketStart(cal, tfSecs, entryMS)
	if !ok {
		return nil, 0, false
	}
	if cur < entryMS {
		next, _, nextOK := cal.NextBucket(tfSecs, cur)
		if !nextOK {
			return nil, 0, false
		}
		cur = next
	}
	for cur < end && len(starts) <= maxExcursionBars {
		starts = append(starts, cur)
		next, _, nextOK := cal.NextBucket(tfSecs, cur)
		if !nextOK {
			break
		}
		cur = next
	}
	return starts, end, true
}

// excursionBucketStart is the start of the bucket holding ts, or of the next one when ts is in none.
func excursionBucketStart(cal *calendar.Calendar, tfSecs int, ts int64) (int64, bool) {
	if start, _, ok := cal.Bucket(tfSecs, ts); ok {
		return start, true
	}
	start, _, ok := cal.NextBucket(tfSecs, ts)
	return start, ok
}

func measureOrderExcursion(args excursionArgs, rows []*orm.DataSeries, start, end, period int64) *orderExcursion {
	var starts []int64
	for ts := start; ts < end; ts += period {
		starts = append(starts, ts)
	}
	return measureExcursionBars(args, rows, starts)
}

// measureExcursionBars measures the excursion over exactly the bars that start at starts.
func measureExcursionBars(args excursionArgs, rows []*orm.DataSeries, starts []int64) *orderExcursion {
	if len(rows) == 0 || len(rows) != len(starts) {
		return nil
	}
	low, high := min(args.Entry, args.Exit), max(args.Entry, args.Exit)
	for index, row := range rows {
		if row == nil || row.TimeMS != starts[index] {
			return nil
		}
		barLow, lowOK := row.FloatValueDefault("low")
		barHigh, highOK := row.FloatValueDefault("high")
		if !lowOK || !highOK || !positivePrice(barLow) || !positivePrice(barHigh) || barLow > barHigh {
			return nil
		}
		low, high = min(low, barLow), max(high, barHigh)
	}
	adverse, favorable := (args.Entry-low)/args.Entry, (high-args.Entry)/args.Entry
	if args.Short {
		adverse, favorable = favorable, adverse
	}
	if math.IsInf(adverse, 0) || math.IsInf(favorable, 0) {
		return nil
	}
	return &orderExcursion{MAE: adverse, MFE: favorable, Bars: len(rows)}
}

func positivePrice(value float64) bool { return value > 0 && !math.IsInf(value, 0) }
