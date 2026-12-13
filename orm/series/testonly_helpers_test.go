package series

import (
	"context"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
)

func (r *dbSeriesRepo) insertSeriesBatch(ctx context.Context, q *ormStorage.Queries, info *orm.SeriesInfo, rows []*orm.DataRecord) *errs.Error {
	binding := orm.NormalizedSeriesBinding(info.Binding)
	unlock, lockErr := q.Store.LockTableRead(ctx, binding.Table)
	if lockErr != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	return r.insertSeriesBatchLocked(ctx, q, info, rows)
}

func waitForQuestKlineWindowVisible(ctx context.Context, q *storage.Queries, sid int32, timeframe string, startMS, endMS int64) (bool, *errs.Error) {
	visible, err := q.WaitRead(ctx, func() (bool, error) {
		ok, err := questKlineWindowVisible(ctx, q, sid, timeframe, startMS, endMS)
		if err != nil {
			if storage.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		return ok, nil
	})
	if err != nil {
		return false, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	if !visible {
		return false, orm.NotVisibleTimeoutErr(
			"questdb kline window not visible before timeout: sid=%d timeframe=%s start=%d end=%d",
			sid, timeframe, startMS, endMS)
	}
	return true, nil
}

func (q Store) UpdateSeries(ctx context.Context, exs *orm.Instrument, timeFrame string, startMS, endMS int64, rows []*orm.DataSeries, aggBig bool, skipHoles ...bool) *errs.Error {
	if _, err := q.RequireKlineRuntimeOptions(); err != nil {
		return err
	}
	if _, err := normalizeOHLCVSeries(rows, exs.ID); err != nil {
		return err
	}
	return q.UpdateKRange(ctx, exs, timeFrame, startMS, endMS, aggBig, skipHoles...)
}

func handleSeriesBatchFields(exsMap map[int32]*orm.Instrument, timeframe string, fields []string, tfMSecs int64, subTF string, pgRows pgx.Rows, err_ error, handle func(int32, []*orm.DataSeries)) *errs.Error {
	return handleSeriesBatchFieldsWithQuery(nil, orm.BarFamilyFor("", ""), exsMap, timeframe, fields, tfMSecs, subTF, pgRows, err_, handle)
}
