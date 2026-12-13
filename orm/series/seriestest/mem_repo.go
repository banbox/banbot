package seriestest

import (
	"context"
	"maps"
	"sort"
	"sync"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg/errs"
)

// MemRepo is an in-memory series.SeriesRepo (plus SeriesRangeRepo) for tests that need the repository only to hold
// rows and coverage, not to test a database backend. Rows keep their Values map as written, custom columns and nil
// (NULL) values included; coverage follows the real repositories: a covered span is an answered span even when no row
// falls into it (known-empty), and Missing is the part of a request no span answered.
type MemRepo struct {
	mu      sync.Mutex
	tables  map[string]struct{}
	rows    map[memKey][]*orm.DataRecord // ordered by TimeMS
	covered map[memKey][]orm.MSRange     // answered spans, merged
	data    map[memKey][]orm.MSRange     // answered spans that hold data
}

type memKey struct {
	table, tf string
	sid       int32
}

var (
	_ series.SeriesRepo      = (*MemRepo)(nil)
	_ series.SeriesRangeRepo = (*MemRepo)(nil)
)

func NewMemRepo() *MemRepo {
	return &MemRepo{
		tables:  map[string]struct{}{},
		rows:    map[memKey][]*orm.DataRecord{},
		covered: map[memKey][]orm.MSRange{},
		data:    map[memKey][]orm.MSRange{},
	}
}

func keyOf(info *orm.SeriesInfo, sid int32) memKey {
	return memKey{table: orm.NormalizedSeriesBinding(info.Binding).Table, tf: info.TimeFrame, sid: sid}
}

func cloneRecord(r *orm.DataRecord) *orm.DataRecord {
	cp := *r
	cp.Values = maps.Clone(r.Values)
	return &cp
}

func (m *MemRepo) EnsureSeriesTable(_ context.Context, info *orm.SeriesInfo) *errs.Error {
	if err := series.ValidateSeriesInfo(info); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tables[orm.NormalizedSeriesBinding(info.Binding).Table] = struct{}{}
	return nil
}

// InsertSeriesBatch upserts rows by (sid, TimeMS), as the real tables do.
func (m *MemRepo) InsertSeriesBatch(_ context.Context, info *orm.SeriesInfo, rows []*orm.DataRecord) *errs.Error {
	if err := series.ValidateSeriesInfo(info); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, row := range rows {
		if row == nil {
			continue
		}
		if row.Sid <= 0 {
			return errs.NewMsg(core.ErrBadConfig, "series row sid is required")
		}
		k := keyOf(info, row.Sid)
		list := m.rows[k]
		i := sort.Search(len(list), func(i int) bool { return list[i].TimeMS >= row.TimeMS })
		if i < len(list) && list[i].TimeMS == row.TimeMS {
			list[i] = cloneRecord(row)
			continue
		}
		list = append(list, nil)
		copy(list[i+1:], list[i:])
		list[i] = cloneRecord(row)
		m.rows[k] = list
	}
	return nil
}

// QuerySeriesRange returns the rows of [startMS, endMS) that lie in an answered span, oldest first.
func (m *MemRepo) QuerySeriesRange(_ context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, limit int) ([]*orm.DataRecord, *errs.Error) {
	if err := series.ValidateSeriesInfo(info); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := keyOf(info, sid)
	var out []*orm.DataRecord
	for _, row := range m.rows[k] {
		if row.TimeMS < startMS || row.TimeMS >= endMS || !inRanges(row.TimeMS, m.covered[k]) {
			continue
		}
		out = append(out, cloneRecord(row))
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func inRanges(ts int64, ranges []orm.MSRange) bool {
	for _, r := range ranges {
		if ts >= r.Start && ts < r.Stop {
			return true
		}
	}
	return false
}

// DeleteSeriesRange removes the rows and the coverage of [startMS, endMS).
func (m *MemRepo) DeleteSeriesRange(_ context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	if err := series.ValidateSeriesInfo(info); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := keyOf(info, sid)
	kept := m.rows[k][:0:0]
	for _, row := range m.rows[k] {
		if row.TimeMS < startMS || row.TimeMS >= endMS {
			kept = append(kept, row)
		}
	}
	m.rows[k] = kept
	cut := orm.MSRange{Start: startMS, Stop: endMS}
	m.covered[k] = subtractSpan(m.covered[k], cut)
	m.data[k] = subtractSpan(m.data[k], cut)
	return nil
}

func subtractSpan(ranges []orm.MSRange, cut orm.MSRange) []orm.MSRange {
	var out []orm.MSRange
	for _, r := range ranges {
		if r.Stop <= cut.Start || r.Start >= cut.Stop {
			out = append(out, r)
			continue
		}
		if r.Start < cut.Start {
			out = append(out, orm.MSRange{Start: r.Start, Stop: cut.Start})
		}
		if r.Stop > cut.Stop {
			out = append(out, orm.MSRange{Start: cut.Stop, Stop: r.Stop})
		}
	}
	return out
}

// UpdateSeriesRange marks [startMS, endMS) answered and holding data.
func (m *MemRepo) UpdateSeriesRange(_ context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	if err := series.ValidateSeriesInfo(info); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := keyOf(info, sid)
	span := orm.MSRange{Start: startMS, Stop: endMS}
	m.covered[k] = orm.MergeMSRanges(append(m.covered[k], span))
	m.data[k] = orm.MergeMSRanges(append(m.data[k], span))
	return nil
}

// UpdateSeriesCoverage marks [startMS, endMS) answered; the parts no row spans stay answered but hold no data.
func (m *MemRepo) UpdateSeriesCoverage(_ context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, rows []*orm.DataRecord) *errs.Error {
	if err := series.ValidateSeriesInfo(info); err != nil {
		return err
	}
	holes, err := orm.SeriesCoverageHoles(sid, startMS, endMS, rows)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := keyOf(info, sid)
	span := orm.MSRange{Start: startMS, Stop: endMS}
	m.covered[k] = orm.MergeMSRanges(append(m.covered[k], span))
	filled := []orm.MSRange{span}
	for _, h := range holes {
		filled = subtractSpan(filled, h)
	}
	m.data[k] = orm.MergeMSRanges(append(m.data[k], filled...))
	return nil
}

// GetSeriesRange is the span from the first to the last answered range that holds data; (0, 0) when none.
func (m *MemRepo) GetSeriesRange(_ context.Context, info *orm.SeriesInfo, sid int32) (int64, int64, *errs.Error) {
	if err := series.ValidateSeriesInfo(info); err != nil {
		return 0, 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	d := m.data[keyOf(info, sid)]
	if len(d) == 0 {
		return 0, 0, nil
	}
	return d[0].Start, d[len(d)-1].Stop, nil
}

// MissingSeriesRanges is the part of [startMS, endMS) no answered span covers.
func (m *MemRepo) MissingSeriesRanges(_ context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) ([]orm.MSRange, *errs.Error) {
	if startMS >= endMS {
		return nil, nil
	}
	if err := series.ValidateSeriesInfo(info); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return orm.SubtractMSRanges(orm.MSRange{Start: startMS, Stop: endMS}, append([]orm.MSRange(nil), m.covered[keyOf(info, sid)]...)), nil
}
