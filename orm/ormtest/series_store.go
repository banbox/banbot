package ormtest

import (
	"context"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

type StubStoreRepo struct {
	ensureCalls   int
	InsertCalls   int
	queryCalls    int
	DeleteCalls   int
	CoverageCalls int
	MissingCalls  int
	Inserted      []*orm.DataRecord
	QueryRows     []*orm.DataRecord
	Missing       []orm.MSRange
	CoverageRows  []*orm.DataRecord
	CoverageStart int64
	CoverageEnd   int64
}

func (s *StubStoreRepo) EnsureSeriesTable(ctx context.Context, info *orm.SeriesInfo) *errs.Error {
	s.ensureCalls++
	return nil
}

func (s *StubStoreRepo) InsertSeriesBatch(ctx context.Context, info *orm.SeriesInfo, rows []*orm.DataRecord) *errs.Error {
	s.InsertCalls++
	s.Inserted = append([]*orm.DataRecord(nil), rows...)
	return nil
}

func (s *StubStoreRepo) QuerySeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, limit int) ([]*orm.DataRecord, *errs.Error) {
	s.queryCalls++
	return append([]*orm.DataRecord(nil), s.QueryRows...), nil
}

func (s *StubStoreRepo) DeleteSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	s.DeleteCalls++
	return nil
}

func (s *StubStoreRepo) MissingSeriesRanges(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) ([]orm.MSRange, *errs.Error) {
	s.MissingCalls++
	return append([]orm.MSRange(nil), s.Missing...), nil
}

func (s *StubStoreRepo) UpdateSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	s.CoverageCalls++
	return nil
}

func (s *StubStoreRepo) UpdateSeriesCoverage(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, rows []*orm.DataRecord) *errs.Error {
	s.CoverageCalls++
	s.CoverageStart = startMS
	s.CoverageEnd = endMS
	s.CoverageRows = append([]*orm.DataRecord(nil), rows...)
	return nil
}

func (s *StubStoreRepo) GetSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32) (int64, int64, *errs.Error) {
	return 0, 0, nil
}

func TestSeriesInfo(name string) *orm.SeriesInfo {
	return orm.NewSeriesInfo(name, "1m", []orm.SeriesField{{Name: "value", Type: "float"}})
}

type ContextRecordingSeriesRepo struct {
	*StubStoreRepo
	Contexts []context.Context
}

func (r *ContextRecordingSeriesRepo) InsertSeriesBatch(ctx context.Context, info *orm.SeriesInfo, rows []*orm.DataRecord) *errs.Error {
	r.Contexts = append(r.Contexts, ctx)
	return r.StubStoreRepo.InsertSeriesBatch(ctx, info, rows)
}

func (r *ContextRecordingSeriesRepo) UpdateSeriesCoverage(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, rows []*orm.DataRecord) *errs.Error {
	r.Contexts = append(r.Contexts, ctx)
	return r.StubStoreRepo.UpdateSeriesCoverage(ctx, info, sid, startMS, endMS, rows)
}
