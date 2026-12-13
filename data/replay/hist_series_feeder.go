package replay

import (
	"math"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg/errs"
)

type HistSeriesFeeder struct {
	// BatchRows bounds each page. Zero preserves the legacy 20,000-row page.
	BatchRows  int
	BatchBytes int64
	info       *orm.SeriesInfo
	target     *orm.Instrument
	callback   data.FnDataSeries
	store      *ormSeries.SeriesStore
	source     source.DataSource
	Deps       *data.RuntimeDeps
	warmEndMS  int64
	endMS      int64
	OffsetMS   int64
	RowIdx     int
	NextMS     int64
	rows       []*orm.DataSeries
	LoadErr    *errs.Error
}

// NewHistSeriesFeeder binds reads and callback time to one
// runtime.
func NewHistSeriesFeeder(deps *data.RuntimeDeps, repo ormSeries.SeriesRepo, info *orm.SeriesInfo,
	sub *series.DataSub, callback data.FnDataSeries, warmEndMS int64) (*HistSeriesFeeder, error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "historical series feeder requires explicit runtime dependencies")
	}
	if info == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "series info is required")
	}
	if sub == nil || sub.Ins == nil || sub.Ins.ID <= 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "data sub exsymbol is required")
	}
	if repo == nil {
		repo = ormSeries.NewSeriesRepo(deps.Storage)
	}
	projected, err := source.ProjectSeriesInfo(info, sub.Fields)
	if err != nil {
		return nil, err
	}
	src := deps.Catalog.GetDataSource(info.Name)
	return &HistSeriesFeeder{
		info: projected, target: sub.Ins, callback: callback,
		store: ormSeries.NewSeriesStore(repo), source: src, Deps: deps, warmEndMS: warmEndMS,
	}, nil
}

func (f *HistSeriesFeeder) GetNextMS() int64 { return f.NextMS }

func (f *HistSeriesFeeder) GetSymbol() string {
	return series.DataSubKey(f.info.Name, f.target.ID, f.info.TimeFrame)
}

func (f *HistSeriesFeeder) SetEndMS(ms int64) { f.endMS = ms }

func (f *HistSeriesFeeder) SetSeek(since int64) {
	f.OffsetMS = since
	f.RowIdx = -1
	f.NextMS = 0
	f.rows = nil
	f.LoadErr = nil
	f.CallNext()
}

func (f *HistSeriesFeeder) GetBatch() data.Batch {
	if f.LoadErr != nil {
		return &data.SeriesLoadErrorBatch{Err: f.LoadErr}
	}
	if f.RowIdx < 0 || f.RowIdx >= len(f.rows) {
		return nil
	}
	return data.SeriesBatch{DataSeries: f.rows[f.RowIdx]}
}

func (f *HistSeriesFeeder) RunBatch(batch data.Batch) *errs.Error {
	if failed, ok := batch.(*data.SeriesLoadErrorBatch); ok {
		return failed.Err
	}
	item, ok := batch.(data.SeriesBatch)
	if !ok || item.DataSeries == nil {
		return nil
	}
	evt := item.DataSeries
	evt.IsWarmUp = evt.EndMS <= f.warmEndMS
	f.Deps.SetTimeMS(evt.EndMS)
	if f.callback != nil {
		f.callback(evt)
	}
	return nil
}

func (f *HistSeriesFeeder) CallNext() {
	if f.LoadErr != nil {
		return
	}
	if f.RowIdx+1 < len(f.rows) {
		f.RowIdx++
		f.NextMS = f.rows[f.RowIdx].EndMS
		return
	}
	// Release the previous page before reading its replacement.
	f.rows = nil
	if f.endMS > 0 && f.OffsetMS >= f.endMS {
		f.RowIdx = -1
		f.NextMS = math.MaxInt64
		return
	}
	endMS := f.endMS
	if endMS <= 0 {
		endMS = math.MaxInt64
	}
	ctx := orm.WithSeriesReadByteLimit(f.Deps.Context(), f.BatchBytes)
	if err := ctx.Err(); err != nil {
		f.LoadErr = errs.New(core.ErrDbReadFail, err)
		f.RowIdx = -1
		f.NextMS = f.OffsetMS
		return
	}
	pageRows := f.BatchRows
	if pageRows <= 0 {
		pageRows = 20_000
	}
	rows, err := source.ReadSeriesStoreOrResample(ctx, f.store, f.source, f.info, f.target, f.OffsetMS, endMS, pageRows)
	if err == nil {
		if budgetErr := orm.CheckDataSeriesBytes(ctx, rows); budgetErr != nil {
			err = errs.New(core.ErrDbReadFail, budgetErr)
		}
	}
	if err == nil && ctx.Err() != nil {
		err = errs.New(core.ErrDbReadFail, ctx.Err())
	}
	if err != nil {
		f.LoadErr = err
		f.RowIdx = -1
		f.NextMS = f.OffsetMS
		return
	}
	if len(rows) == 0 {
		f.RowIdx = -1
		f.NextMS = math.MaxInt64
		return
	}
	f.rows = rows
	f.RowIdx = 0
	f.NextMS = rows[0].EndMS
	f.OffsetMS = rows[len(rows)-1].TimeMS + 1
}

func (f *HistSeriesFeeder) Type() string { return f.info.Name }

func (f *HistSeriesFeeder) sameProjection(other *HistSeriesFeeder) bool {
	if f == nil || other == nil || f.target.ID != other.target.ID || f.info.Name != other.info.Name || f.info.TimeFrame != other.info.TimeFrame {
		return false
	}
	a, b := f.info.Binding.Fields, other.info.Binding.Fields
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

var _ data.IHistFeeder = (*HistSeriesFeeder)(nil)
