package orm

import (
	"context"
	"fmt"
	"sort"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

type SeriesStore struct {
	repo SeriesRepo
}

type SeriesFetchFunc func(ctx context.Context, target *Instrument, startMS, endMS int64) ([]*DataRecord, error)

func NewSeriesStore(repo SeriesRepo) *SeriesStore {
	if repo == nil {
		repo = DefaultSeriesRepo()
	}
	return &SeriesStore{repo: repo}
}

func DefaultSeriesStore() *SeriesStore {
	return NewSeriesStore(nil)
}

// SeriesStoreOf is the series store of the runtime that owns the catalog: bound to the catalog's storage (the
// explicit-storage runtimes of a back-test or a bot have no process-wide default pool), the default store for a
// catalog without storage (legacy callers).
func SeriesStoreOf(symbols *Catalog) *SeriesStore {
	if storage := symbols.Storage(); storage != nil {
		return NewSeriesStore(NewSeriesRepo(storage))
	}
	return DefaultSeriesStore()
}

func (s *SeriesStore) Ensure(ctx context.Context, info *SeriesInfo) *errs.Error {
	return s.repoOrDefault().EnsureSeriesTable(ctx, info)
}

func (s *SeriesStore) Write(ctx context.Context, info *SeriesInfo, target *Instrument, row *DataRecord) *errs.Error {
	if row == nil {
		return errs.NewMsg(core.ErrBadConfig, "series row is nil")
	}
	return s.WriteBatch(ctx, info, target, []*DataRecord{row})
}

func (s *SeriesStore) WriteBatch(ctx context.Context, info *SeriesInfo, target *Instrument, rows []*DataRecord) *errs.Error {
	if len(rows) == 0 {
		return nil
	}
	if target == nil || target.ID <= 0 {
		return errs.NewMsg(core.ErrBadConfig, "series target exsymbol is required")
	}
	if err := validateSeriesInfo(info); err != nil {
		return err
	}
	items, err := NormalizeDataRecords(target.ID, rows)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	repo := s.repoOrDefault()
	if writer, ok := repo.(atomicSeriesWriter); ok {
		return writer.WriteSeriesBatch(ctx, info, target.ID, items)
	}
	if err := repo.InsertSeriesBatch(ctx, info, items); err != nil {
		return err
	}
	startMS := items[0].TimeMS
	endMS := items[len(items)-1].EndMS
	return repo.UpdateSeriesCoverage(ctx, info, target.ID, startMS, endMS, items)
}

func (s *SeriesStore) WriteSeries(ctx context.Context, info *SeriesInfo, target *Instrument, evt *DataSeries) *errs.Error {
	if evt == nil {
		return errs.NewMsg(core.ErrBadConfig, "series event is nil")
	}
	return s.WriteSeriesBatch(ctx, info, target, []*DataSeries{evt})
}

func (s *SeriesStore) WriteSeriesBatch(ctx context.Context, info *SeriesInfo, target *Instrument, rows []*DataSeries) *errs.Error {
	if len(rows) == 0 {
		return nil
	}
	if target == nil || target.ID <= 0 {
		return errs.NewMsg(core.ErrBadConfig, "series target exsymbol is required")
	}
	records := make([]*DataRecord, 0, len(rows))
	for _, evt := range rows {
		if evt == nil {
			continue
		}
		cp := evt.CloneWithExSymbol(target)
		records = append(records, SeriesToRecord(cp))
	}
	return s.WriteBatch(ctx, info, target, records)
}

func (s *SeriesStore) Read(ctx context.Context, info *SeriesInfo, target *Instrument, startMS, endMS int64, limit int) ([]*DataSeries, *errs.Error) {
	if target == nil || target.ID <= 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "series target exsymbol is required")
	}
	if err := validateSeriesInfo(info); err != nil {
		return nil, err
	}
	rows, err := s.repoOrDefault().QuerySeriesRange(ctx, info, target.ID, startMS, endMS, limit)
	if err != nil {
		return nil, err
	}
	if err := CheckDataRecordPage(ctx, rows, target.ID, startMS, endMS, limit); err != nil {
		return nil, errs.New(core.ErrDbReadFail, err)
	}
	items := RecordsToSeries(info, target, rows)
	if err := CheckDataSeriesBytes(ctx, items); err != nil {
		return nil, errs.New(core.ErrDbReadFail, err)
	}
	return items, nil
}

// CheckDataRecordPage verifies a complete adapter page before it is retained or
// published. A zero SID remains accepted for legacy target-bound sources.
func CheckDataRecordPage(ctx context.Context, rows []*DataRecord, sid int32, startMS, endMS int64, limit int) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if limit > 0 && len(rows) > limit {
		return fmt.Errorf("series page exceeded row limit: observed=%d limit=%d", len(rows), limit)
	}
	for i, row := range rows {
		if row == nil || row.TimeMS < startMS || row.TimeMS >= endMS || (row.Sid != 0 && row.Sid != sid) || i > 0 && row.TimeMS <= rows[i-1].TimeMS {
			return fmt.Errorf("series page contains a nil, foreign, unordered or out-of-range record")
		}
	}
	return CheckDataRecordBytes(ctx, rows)
}

func (s *SeriesStore) Delete(ctx context.Context, info *SeriesInfo, target *Instrument, startMS, endMS int64) *errs.Error {
	if target == nil || target.ID <= 0 {
		return errs.NewMsg(core.ErrBadConfig, "series target exsymbol is required")
	}
	return s.repoOrDefault().DeleteSeriesRange(ctx, info, target.ID, startMS, endMS)
}

func (s *SeriesStore) Missing(ctx context.Context, info *SeriesInfo, target *Instrument, startMS, endMS int64) ([]MSRange, *errs.Error) {
	if target == nil || target.ID <= 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "series target exsymbol is required")
	}
	if err := validateSeriesInfo(info); err != nil {
		return nil, err
	}
	repo := s.repoOrDefault()
	rangeRepo, ok := repo.(SeriesRangeRepo)
	if !ok {
		return nil, errs.NewMsg(core.ErrBadConfig, "series repository does not support missing range queries")
	}
	return rangeRepo.MissingSeriesRanges(ctx, info, target.ID, startMS, endMS)
}

func (s *SeriesStore) FillMissing(ctx context.Context, info *SeriesInfo, target *Instrument, startMS, endMS int64, fetch SeriesFetchFunc) *errs.Error {
	if fetch == nil {
		return errs.NewMsg(core.ErrBadConfig, "series fetch function is required")
	}
	missing, err := s.Missing(ctx, info, target, startMS, endMS)
	if err != nil || len(missing) == 0 {
		return err
	}
	for _, gap := range missing {
		rows, err_ := fetch(ctx, target, gap.Start, gap.Stop)
		if err_ != nil {
			return errs.New(core.ErrRunTime, err_)
		}
		if len(rows) > 0 {
			if err = s.WriteBatch(ctx, info, target, rows); err != nil {
				return err
			}
			continue
		}
		if err = s.UpdateCoverage(ctx, info, target, gap.Start, gap.Stop, rows); err != nil {
			return err
		}
	}
	return nil
}

func (s *SeriesStore) UpdateCoverage(ctx context.Context, info *SeriesInfo, target *Instrument, startMS, endMS int64, rows []*DataRecord) *errs.Error {
	if target == nil || target.ID <= 0 {
		return errs.NewMsg(core.ErrBadConfig, "series target exsymbol is required")
	}
	if err := validateSeriesInfo(info); err != nil {
		return err
	}
	return s.repoOrDefault().UpdateSeriesCoverage(ctx, info, target.ID, startMS, endMS, rows)
}

func (s *SeriesStore) Coverage(ctx context.Context, info *SeriesInfo, target *Instrument) (int64, int64, *errs.Error) {
	if target == nil || target.ID <= 0 {
		return 0, 0, errs.NewMsg(core.ErrBadConfig, "series target exsymbol is required")
	}
	return s.repoOrDefault().GetSeriesRange(ctx, info, target.ID)
}

func (s *SeriesStore) repoOrDefault() SeriesRepo {
	if s != nil && s.repo != nil {
		return s.repo
	}
	return DefaultSeriesRepo()
}

func NormalizeDataRecords(sid int32, rows []*DataRecord) ([]*DataRecord, *errs.Error) {
	if sid <= 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "series target sid is required")
	}
	items := make([]*DataRecord, 0, len(rows))
	for _, row := range rows {
		if row == nil {
			continue
		}
		cp := *row
		if cp.Sid == 0 {
			cp.Sid = sid
		}
		if cp.Sid != sid {
			return nil, errs.NewMsg(core.ErrBadConfig, "series row sid %d does not match target sid %d", cp.Sid, sid)
		}
		if cp.EndMS <= cp.TimeMS {
			return nil, errs.NewMsg(core.ErrBadConfig, "series row end_ms must be greater than time_ms")
		}
		items = append(items, &cp)
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].TimeMS == items[j].TimeMS {
			return items[i].EndMS < items[j].EndMS
		}
		return items[i].TimeMS < items[j].TimeMS
	})
	return items, nil
}

func RecordToSeries(info *SeriesInfo, target *Instrument, row *DataRecord) *DataSeries {
	if info == nil || target == nil || row == nil {
		return nil
	}
	return &DataSeries{
		Source:    NormalizeSeriesSource(info.Name),
		Sid:       row.Sid,
		TimeMS:    row.TimeMS,
		EndMS:     row.EndMS,
		TimeFrame: info.TimeFrame,
		Closed:    row.Closed,
		Values:    row.Values,
		Ins:       target,
	}
}

func RecordsToSeries(info *SeriesInfo, target *Instrument, rows []*DataRecord) []*DataSeries {
	if len(rows) == 0 {
		return nil
	}
	items := make([]*DataSeries, 0, len(rows))
	for _, row := range rows {
		evt := RecordToSeries(info, target, row)
		if evt != nil {
			items = append(items, evt)
		}
	}
	return items
}

func SeriesToRecord(evt *DataSeries) *DataRecord {
	if evt == nil {
		return nil
	}
	return &DataRecord{
		Sid:    evt.Sid,
		TimeMS: evt.TimeMS,
		EndMS:  evt.EndMS,
		Closed: evt.Closed,
		Values: evt.Values,
	}
}
