package live

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg/errs"
)

type stubSeriesSource struct {
	info           *orm.SeriesInfo
	version        string
	fetchCount     int
	subscribeCount int
	rows           []*orm.DataRecord
	subscribedSubs [][]*series.DataSub
	subscribeErr   error
	fetchErr       error
}

func newStubRegistrySource(name string) *stubSeriesSource {
	return &stubSeriesSource{
		info: &orm.SeriesInfo{
			Name:      name,
			TimeFrame: "1d",
			Binding: orm.SeriesBinding{
				Table:      name,
				TimeColumn: "ts",
				EndColumn:  "end_ms",
				SIDColumn:  "sid",
				Fields: []orm.SeriesField{
					{Name: "value", Type: "float", Role: "value"},
				},
			},
		},
	}
}

func (s *stubSeriesSource) Info() *orm.SeriesInfo {
	return s.info
}

func (s *stubSeriesSource) Version() string {
	return s.version
}

func (s *stubSeriesSource) FetchHistory(ctx context.Context, sub *series.DataSub, startMS, endMS int64) ([]*orm.DataRecord, error) {
	s.fetchCount++
	if s.fetchErr != nil {
		return nil, s.fetchErr
	}
	return append([]*orm.DataRecord(nil), s.rows...), nil
}

func (s *stubSeriesSource) SubscribeLive(ctx context.Context, subs []*series.DataSub, sink source.DataSink) error {
	s.subscribeCount++
	cp := make([]*series.DataSub, 0, len(subs))
	for _, sub := range subs {
		if sub == nil {
			cp = append(cp, nil)
			continue
		}
		dup := *sub
		cp = append(cp, &dup)
	}
	s.subscribedSubs = append(s.subscribedSubs, cp)
	return s.subscribeErr
}

type stubDataSink struct{}

type stubSeriesRepo struct {
	ensureTableCalls int
	insertCalls      int
	deleteCalls      int
	updateCalls      int
	missingCalls     int
	queryRows        []*orm.DataRecord
	missing          []orm.MSRange
	coverage         map[string][]orm.MSRange
	coverageRows     []*orm.DataRecord
	coverageStart    int64
	coverageEnd      int64
	ensureTableErr   *errs.Error
	insertErr        *errs.Error
	queryErr         *errs.Error
	deleteErr        *errs.Error
	updateErr        *errs.Error
}

func (s *stubSeriesRepo) EnsureSeriesTable(ctx context.Context, info *orm.SeriesInfo) *errs.Error {
	s.ensureTableCalls++
	return s.ensureTableErr
}

func (s *stubSeriesRepo) InsertSeriesBatch(ctx context.Context, info *orm.SeriesInfo, rows []*orm.DataRecord) *errs.Error {
	s.insertCalls++
	return s.insertErr
}

func (s *stubSeriesRepo) QuerySeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, limit int) ([]*orm.DataRecord, *errs.Error) {
	if s.queryErr != nil {
		return nil, s.queryErr
	}
	var out []*orm.DataRecord
	for _, row := range s.queryRows {
		if row == nil || row.TimeMS < startMS || row.TimeMS >= endMS {
			continue
		}
		out = append(out, row)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (s *stubSeriesRepo) DeleteSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	s.deleteCalls++
	return s.deleteErr
}

func (s *stubSeriesRepo) MissingSeriesRanges(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) ([]orm.MSRange, *errs.Error) {
	s.missingCalls++
	if s.queryErr != nil {
		return nil, s.queryErr
	}
	if s.missing != nil {
		return append([]orm.MSRange(nil), s.missing...), nil
	}
	missing := []orm.MSRange{{Start: startMS, Stop: endMS}}
	for _, covered := range s.coverage[fmt.Sprintf("%s:%d", info.Name, sid)] {
		var remaining []orm.MSRange
		for _, item := range missing {
			if covered.Stop <= item.Start || covered.Start >= item.Stop {
				remaining = append(remaining, item)
				continue
			}
			if item.Start < covered.Start {
				remaining = append(remaining, orm.MSRange{Start: item.Start, Stop: covered.Start})
			}
			if covered.Stop < item.Stop {
				remaining = append(remaining, orm.MSRange{Start: covered.Stop, Stop: item.Stop})
			}
		}
		missing = remaining
	}
	return missing, nil
}

func (s *stubSeriesRepo) UpdateSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	s.updateCalls++
	return s.updateErr
}

func (s *stubSeriesRepo) UpdateSeriesCoverage(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, rows []*orm.DataRecord) *errs.Error {
	s.updateCalls++
	s.coverageStart = startMS
	s.coverageEnd = endMS
	s.coverageRows = append([]*orm.DataRecord(nil), rows...)
	if s.updateErr == nil {
		if s.coverage == nil {
			s.coverage = make(map[string][]orm.MSRange)
		}
		key := fmt.Sprintf("%s:%d", info.Name, sid)
		s.coverage[key] = append(s.coverage[key], orm.MSRange{Start: startMS, Stop: endMS})
	}
	return s.updateErr
}

func (s *stubSeriesRepo) GetSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32) (int64, int64, *errs.Error) {
	return 0, 0, nil
}

func (s stubDataSink) Emit(sub *series.DataSub, rows []*orm.DataRecord) error {
	return nil
}
