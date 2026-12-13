package readmodel

import (
	"context"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"
)

// Coverage is the stored coverage of one series: what the sranges table knows about (sid, table, timeframe) for
// one value of HasData. A covered span without rows (HasData false) is a hole that was checked and found empty.
type Coverage struct {
	Sid       int32  `json:"sid"`
	Table     string `json:"table"`  // physical table: bar_<family>_<tf> for bars, the series table otherwise
	Source    string `json:"source"` // "kline" for the bar tables of every family, else the table name
	Timeframe string `json:"timeframe"`
	HasData   bool   `json:"has_data"`
	StartMs   int64  `json:"start_ms"` // first covered instant, UTC ms
	StopMs    int64  `json:"stop_ms"`  // end of the last covered span (exclusive), UTC ms
	Segments  int64  `json:"segments"` // number of stored spans merged into the row
}

// Segment is one stored span of the coverage map.
type Segment struct {
	Sid       int32  `json:"sid"`
	Table     string `json:"table"`
	Timeframe string `json:"timeframe"`
	StartMs   int64  `json:"start_ms"`
	StopMs    int64  `json:"stop_ms"`
	HasData   bool   `json:"has_data"`
}

// RangeQuery filters the coverage listing. Empty fields do not filter. Rows are ordered by
// (sid, table, timeframe, has_data) and paged with Cursor.
type RangeQuery struct {
	Sid       int32
	Table     string
	Source    string
	Timeframe string
	HasData   *bool
	Cursor    string
	Limit     int
}

// CoveragePage is one page of coverage rows.
type CoveragePage struct {
	Items []Coverage `json:"items"`
	Total int        `json:"total"`
	Next  string     `json:"next"`
}

func parseOffset(cursor string) (int, error) {
	if cursor == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(strings.TrimPrefix(cursor, cursorPrefix))
	if err != nil || n < 0 || !strings.HasPrefix(cursor, cursorPrefix) {
		return 0, argError("invalid cursor")
	}
	return n, nil
}

// ListCoverage lists the stored coverage per (sid, table, timeframe, has_data).
func (r *Reader) ListCoverage(ctx context.Context, q RangeQuery) (*CoveragePage, error) {
	offset, err := parseOffset(q.Cursor)
	if err != nil {
		return nil, err
	}
	limit := q.Limit
	if limit == 0 {
		limit = DefaultLimit
	}
	if limit < 0 || limit > MaxLimit {
		return nil, argError("limit must be between 1 and %d", MaxLimit)
	}
	store := series.On(r.q)
	var all []Coverage
	for fetched := 0; ; {
		rows, total, rerr := store.ListSeriesRangeSummaries(ctx, series.ListSeriesRangeSummariesArgs{
			Source: q.Source, Table: q.Table, TimeFrame: q.Timeframe, Sid: q.Sid, HasData: q.HasData,
			Limit: MaxLimit, Offset: fetched,
		})
		if rerr != nil {
			return nil, rerr
		}
		for _, row := range rows {
			all = append(all, newCoverage(row))
		}
		fetched += len(rows)
		if len(rows) == 0 || int64(fetched) >= total {
			break
		}
	}
	slices.SortFunc(all, func(a, b Coverage) int {
		if a.Sid != b.Sid {
			return int(a.Sid) - int(b.Sid)
		}
		if c := strings.Compare(a.Table, b.Table); c != 0 {
			return c
		}
		if c := strings.Compare(a.Timeframe, b.Timeframe); c != 0 {
			return c
		}
		switch {
		case a.HasData == b.HasData:
			return 0
		case a.HasData:
			return -1
		}
		return 1
	})
	page := &CoveragePage{Items: []Coverage{}, Total: len(all)}
	if offset < len(all) {
		end := min(offset+limit, len(all))
		page.Items = append(page.Items, all[offset:end]...)
		if end < len(all) {
			page.Next = cursorPrefix + strconv.Itoa(end)
		}
	}
	return page, nil
}

func newCoverage(row *orm.SeriesRangeSummary) Coverage {
	return Coverage{
		Sid: row.Sid, Table: row.Table, Source: row.Source, Timeframe: row.Timeframe, HasData: row.HasData,
		StartMs: row.StartMs, StopMs: row.StopMs, Segments: row.Segments,
	}
}

// ListSegments lists every stored span of one instrument, optionally of one table and timeframe, ordered by
// (table, timeframe, start_ms).
func (r *Reader) ListSegments(ctx context.Context, sid int32, table, timeframe string) ([]Segment, error) {
	if sid <= 0 {
		return nil, argError("sid is required")
	}
	rows, err := series.On(r.q).ListSRangesBySid(ctx, sid)
	if err != nil {
		return nil, err
	}
	out := make([]Segment, 0, len(rows))
	for _, row := range rows {
		if table != "" && row.Table != table || timeframe != "" && row.Timeframe != timeframe {
			continue
		}
		out = append(out, Segment{Sid: row.Sid, Table: row.Table, Timeframe: row.Timeframe, StartMs: row.StartMs,
			StopMs: row.StopMs, HasData: row.HasData})
	}
	return out, nil
}
