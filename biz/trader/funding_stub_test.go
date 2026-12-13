package trader

import (
	"context"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

// stubBizFundingRepo serves stored funding_rate rows to the order manager without a database.
type stubBizFundingRepo struct {
	rows map[int32][]*orm.DataRecord
}

func (r *stubBizFundingRepo) EnsureSeriesTable(context.Context, *orm.SeriesInfo) *errs.Error {
	return nil
}

func (r *stubBizFundingRepo) InsertSeriesBatch(context.Context, *orm.SeriesInfo, []*orm.DataRecord) *errs.Error {
	return nil
}

func (r *stubBizFundingRepo) DeleteSeriesRange(context.Context, *orm.SeriesInfo, int32, int64, int64) *errs.Error {
	return nil
}

func (r *stubBizFundingRepo) UpdateSeriesRange(context.Context, *orm.SeriesInfo, int32, int64, int64) *errs.Error {
	return nil
}

func (r *stubBizFundingRepo) UpdateSeriesCoverage(context.Context, *orm.SeriesInfo, int32, int64, int64, []*orm.DataRecord) *errs.Error {
	return nil
}

func (r *stubBizFundingRepo) GetSeriesRange(context.Context, *orm.SeriesInfo, int32) (int64, int64, *errs.Error) {
	return 0, 0, nil
}

func (r *stubBizFundingRepo) QuerySeriesRange(_ context.Context, _ *orm.SeriesInfo, sid int32, startMS, endMS int64, _ int) ([]*orm.DataRecord, *errs.Error) {
	var out []*orm.DataRecord
	for _, row := range r.rows[sid] {
		if row != nil && row.TimeMS >= startMS && row.TimeMS < endMS {
			out = append(out, row)
		}
	}
	return out, nil
}
