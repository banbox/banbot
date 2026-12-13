package source

import (
	"context"
	"sort"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

type memMultiTableSeriesRepo struct {
	rows     map[string]map[int32]map[int64]*orm.DataRecord
	coverage map[string]map[int32][]orm.MSRange
}

func newMemMultiTableSeriesRepo() *memMultiTableSeriesRepo {
	return &memMultiTableSeriesRepo{
		rows:     make(map[string]map[int32]map[int64]*orm.DataRecord),
		coverage: make(map[string]map[int32][]orm.MSRange),
	}
}

func (r *memMultiTableSeriesRepo) EnsureSeriesTable(context.Context, *orm.SeriesInfo) *errs.Error {
	return nil
}

func (r *memMultiTableSeriesRepo) InsertSeriesBatch(_ context.Context, info *orm.SeriesInfo, batch []*orm.DataRecord) *errs.Error {
	tbl := info.Binding.Table
	if r.rows[tbl] == nil {
		r.rows[tbl] = make(map[int32]map[int64]*orm.DataRecord)
	}
	for _, row := range batch {
		if row == nil {
			continue
		}
		if r.rows[tbl][row.Sid] == nil {
			r.rows[tbl][row.Sid] = make(map[int64]*orm.DataRecord)
		}
		cp := *row
		vals := make(map[string]any, len(row.Values))
		for k, v := range row.Values {
			vals[k] = v
		}
		cp.Values = vals
		r.rows[tbl][row.Sid][row.TimeMS] = &cp
	}
	return nil
}

func (r *memMultiTableSeriesRepo) QuerySeriesRange(_ context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, limit int) ([]*orm.DataRecord, *errs.Error) {
	byTS := r.rows[info.Binding.Table][sid]
	if len(byTS) == 0 {
		return nil, nil
	}
	keys := make([]int64, 0, len(byTS))
	for ts := range byTS {
		if ts >= startMS && ts < endMS {
			keys = append(keys, ts)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	if limit > 0 && len(keys) > limit {
		keys = keys[:limit]
	}
	out := make([]*orm.DataRecord, 0, len(keys))
	for _, ts := range keys {
		src := byTS[ts]
		cp := *src
		vals := make(map[string]any, len(info.Binding.Fields))
		for _, f := range info.Binding.Fields {
			vals[f.Name] = src.Values[f.Name]
		}
		cp.Values = vals
		out = append(out, &cp)
	}
	return out, nil
}

func (r *memMultiTableSeriesRepo) DeleteSeriesRange(_ context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	byTS := r.rows[info.Binding.Table][sid]
	for ts := range byTS {
		if ts >= startMS && ts < endMS {
			delete(byTS, ts)
		}
	}
	return nil
}

func (r *memMultiTableSeriesRepo) UpdateSeriesRange(_ context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	tbl := info.Binding.Table
	if r.coverage[tbl] == nil {
		r.coverage[tbl] = make(map[int32][]orm.MSRange)
	}
	r.coverage[tbl][sid] = mergeMemRanges(append(r.coverage[tbl][sid], orm.MSRange{Start: startMS, Stop: endMS}))
	return nil
}

func (r *memMultiTableSeriesRepo) UpdateSeriesCoverage(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, _ []*orm.DataRecord) *errs.Error {
	return r.UpdateSeriesRange(ctx, info, sid, startMS, endMS)
}

func (r *memMultiTableSeriesRepo) GetSeriesRange(_ context.Context, info *orm.SeriesInfo, sid int32) (int64, int64, *errs.Error) {
	cov := r.coverage[info.Binding.Table][sid]
	if len(cov) == 0 {
		return 0, 0, nil
	}
	return cov[0].Start, cov[len(cov)-1].Stop, nil
}

func (r *memMultiTableSeriesRepo) MissingSeriesRanges(_ context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) ([]orm.MSRange, *errs.Error) {
	missing := []orm.MSRange{{Start: startMS, Stop: endMS}}
	for _, cov := range r.coverage[info.Binding.Table][sid] {
		var next []orm.MSRange
		for _, m := range missing {
			if cov.Stop <= m.Start || cov.Start >= m.Stop {
				next = append(next, m)
				continue
			}
			if m.Start < cov.Start {
				next = append(next, orm.MSRange{Start: m.Start, Stop: cov.Start})
			}
			if cov.Stop < m.Stop {
				next = append(next, orm.MSRange{Start: cov.Stop, Stop: m.Stop})
			}
		}
		missing = next
	}
	return missing, nil
}

func TestBuiltinOpenInterestRegisteredMultiTimeFrameAndRuntimeIsolated(t *testing.T) {
	names := registeredDataSourceNamesForTest()
	found := false
	for _, name := range names {
		if name == orm.SeriesSourceOpenInterest {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected built-in %q in registeredDataSourceNamesForTest(), got %v", orm.SeriesSourceOpenInterest, names)
	}

	cat1, err := RuntimeCatalogFromRegisteredSources()
	if err != nil {
		t.Fatal(err)
	}
	cat2, err := RuntimeCatalogFromRegisteredSources()
	if err != nil {
		t.Fatal(err)
	}
	src1 := cat1.GetDataSource(orm.SeriesSourceOpenInterest)
	src2 := cat2.GetDataSource(orm.SeriesSourceOpenInterest)
	if src1 == nil || src2 == nil || src1 == src2 {
		t.Fatalf("expected distinct runtime open_interest instances, got %p vs %p", src1, src2)
	}

	tfSrc, ok := src1.(TimeFrameSeriesSource)
	if !ok {
		t.Fatalf("expected OpenInterestDataSource to implement TimeFrameSeriesSource")
	}
	for _, tf := range []string{"5m", "15m", "1h", "4h", "1d"} {
		info, supported := tfSrc.SeriesInfoForTimeFrame(tf)
		if !supported || info == nil || info.Binding.Table != "open_interest_"+tf {
			t.Fatalf("unexpected SeriesInfo for %s: supported=%v info=%+v", tf, supported, info)
		}
	}
	if _, supported := tfSrc.SeriesInfoForTimeFrame("7m"); supported {
		t.Fatalf("expected unsupported timeframe 7m to return false")
	}

	for _, field := range orm.DefaultOpenInterestFields() {
		rule, ok := orm.GetFieldAggRule(field)
		if !ok || rule != "last" {
			t.Fatalf("expected field %q agg rule 'last', got %q (ok=%v)", field, rule, ok)
		}
	}
}
