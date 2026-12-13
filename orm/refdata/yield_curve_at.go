package refdata

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/pricing"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg/errs"
)

// LoadYieldCurve reads the yield curve ins (a YieldCurveInstrument) published as of atMS: the newest stored
// row that ended at or before atMS (a day's curve is usable from the end of the day, so a back-test never sees
// today's curve during today). asOfMS is the start of that row. The curve interpolates linearly between the
// published tenors (pricing.Curve).
func LoadYieldCurve(ctx context.Context, store *series.SeriesStore, ins *orm.Instrument, atMS int64) (curve *pricing.Curve, asOfMS int64, err *errs.Error) {
	if store == nil || ins == nil || ins.ID <= 0 {
		return nil, 0, errs.NewMsg(core.ErrBadConfig, "yield curve: a series store and a registered curve instrument are required")
	}
	rows, err := store.Read(ctx, NewYieldCurveSeriesInfo(), ins, max(atMS-60*refSeriesDayMS, 0), atMS, 0)
	if err != nil {
		return nil, 0, err
	}
	for i := len(rows) - 1; i >= 0; i-- {
		if rows[i].EndMS > atMS {
			continue
		}
		yields, yerr := YieldCurveOf(rows[i])
		if yerr != nil {
			return nil, 0, errs.New(core.ErrRunTime, yerr)
		}
		c, cerr := pricing.NewCurve(yields)
		if cerr != nil {
			return nil, 0, errs.New(core.ErrRunTime, fmt.Errorf("yield curve %s at %d: %w", ins.Symbol, rows[i].TimeMS, cerr))
		}
		return c, rows[i].TimeMS, nil
	}
	return nil, 0, errs.NewMsg(core.ErrRunTime, "yield curve %s: no curve published by %d", ins.Symbol, atMS)
}
