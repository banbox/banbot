package base

import (
	"context"
	"math"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
)

const maxExcursionBars = 1000

type excursionArgs struct {
	Exchange  string  `query:"exchange" validate:"required"`
	Symbol    string  `query:"symbol" validate:"required"`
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

func getOrderExcursion(c *fiber.Ctx) error { return (klineHandlers{}).getOrderExcursion(c) }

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
	period := int64(seconds) * 1000
	start, end := utils.AlignTfMSecs(args.EntryMS, period), utils.AlignTfMSecs(args.ExitMS, period)
	if start < args.EntryMS {
		start += period
	}
	if count := (end - start) / period; count < 1 || count > maxExcursionBars {
		return c.JSON(fiber.Map{"data": nil})
	}
	exs, symbolErr := h.parseShort(args.Exchange, args.Symbol)
	if symbolErr != nil {
		return symbolErr
	}
	if h.deps != nil && (exs.Exchange != h.deps.Core.ExgName || exs.Market != h.deps.Core.Market) {
		return fiber.ErrNotFound
	}
	query, release, queryErr := h.queries()
	if queryErr != nil {
		return queryErr
	}
	defer release()
	ctx, cancel := context.WithTimeout(c.UserContext(), 3*time.Second)
	defer cancel()
	rows, readErr := query.WithReadContext(ctx).QuerySeriesFields(exs, args.TimeFrame, []string{"high", "low"}, start, end, maxExcursionBars, false)
	if readErr != nil {
		return readErr
	}
	return c.JSON(fiber.Map{"data": measureOrderExcursion(args, rows, start, end, period)})
}

func measureOrderExcursion(args excursionArgs, rows []*orm.DataSeries, start, end, period int64) *orderExcursion {
	if len(rows) == 0 || int64(len(rows)) != (end-start)/period {
		return nil
	}
	low, high := min(args.Entry, args.Exit), max(args.Entry, args.Exit)
	for index, row := range rows {
		if row == nil || row.TimeMS != start+int64(index)*period {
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
