package symbols

import (
	"context"

	"github.com/banbox/banbot/data"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
)

// OffsetPage is the page of items that start at offset of total rows; the cursor is the next offset.
func OffsetPage[T any](items []T, offset, total int64) op.Page[T] {
	page := op.Page[T]{Items: items}
	if page.Items == nil {
		page.Items = []T{}
	}
	if n := int64(len(items)); n > 0 && offset+n < total {
		page.NextCursor = op.IntCursor(offset + n)
	}
	return page
}

// Page is one page of instruments (SID cursor) with the total of all matches.
type Page struct {
	op.Page[*base.SymbolView]
	Total int `json:"total"`
}

// SearchPage renders the instruments Search finds in the selected markets, after the SID cursor.
func SearchPage(deps *data.RuntimeDeps, selected []*exgmarket.MarketCtx, symbol, settle, cursor string, limit int) (Page, error) {
	afterID, err := op.ParseIntCursor(cursor)
	if err != nil {
		return Page{}, err
	}
	filtered, total := Search(deps.Symbols, selected, symbol, settle, afterID, limit)
	views := make([]*base.SymbolView, len(filtered))
	for i, item := range filtered {
		views[i] = base.NewSymbolView(deps.Symbols, item)
	}
	return Page{Page: op.NewPage(views, limit, func(last *base.SymbolView) string { return op.IntCursor(int64(last.SID)) }), Total: total}, nil
}

// SeriesRangeRow is orm.SeriesRangeSummary with the symbol in the shape the UI reads.
type SeriesRangeRow struct {
	Sid       int32            `json:"sid"`
	Table     string           `json:"table"`
	Source    string           `json:"source"`
	Timeframe string           `json:"timeframe"`
	StartMs   int64            `json:"start_ms"`
	StopMs    int64            `json:"stop_ms"`
	HasData   bool             `json:"has_data"`
	Segments  int64            `json:"segments"`
	Symbol    *base.SymbolView `json:"symbol,omitempty"`
}

// CoverageRanges is one page of stored series coverage; Total counts every match.
type CoverageRanges struct {
	op.Page[*SeriesRangeRow]
	Total int64 `json:"total"`
}

// CoveragePage reads the coverage page at the offset cursor. hasData is "all", "" or a boolean text.
func CoveragePage(ctx context.Context, deps *data.RuntimeDeps, args ormSeries.ListSeriesRangeSummariesArgs, hasData, cursor string) (CoverageRanges, error) {
	offset, err := op.ParseOffsetCursor(cursor)
	if err != nil {
		return CoverageRanges{}, err
	}
	if hasData != "" && hasData != "all" {
		val := hasData == "true" || hasData == "1"
		args.HasData = &val
	}
	args.Offset = offset
	ranges, total, err := Coverage(ctx, deps, args)
	if err != nil {
		return CoverageRanges{}, err
	}
	rows := make([]*SeriesRangeRow, len(ranges))
	for i, item := range ranges {
		rows[i] = &SeriesRangeRow{Sid: item.Sid, Table: item.Table, Source: item.Source, Timeframe: item.Timeframe,
			StartMs: item.StartMs, StopMs: item.StopMs, HasData: item.HasData, Segments: item.Segments,
			Symbol: base.NewSymbolView(deps.Symbols, item.Symbol)}
	}
	return CoverageRanges{Page: OffsetPage(rows, int64(offset), total), Total: total}, nil
}

// InfoView is one symbol with its stored data ranges and adjustment factors.
type InfoView struct {
	Symbol     *base.SymbolView `json:"symbol"`
	SRanges    []*orm.SRange    `json:"sranges"`
	AdjFactors []*orm.AdjInfo   `json:"adjFactors"`
}

// ReadInfo renders ReadDetail for the API.
func ReadInfo(ctx context.Context, deps *data.RuntimeDeps, sid int32) (InfoView, error) {
	detail, err := ReadDetail(ctx, deps, sid)
	if err != nil {
		return InfoView{}, err
	}
	return InfoView{Symbol: base.NewSymbolView(deps.Symbols, detail.Symbol), SRanges: detail.SRanges, AdjFactors: detail.AdjFactors}, nil
}

// GapsPage reads the gap page at the offset cursor.
func GapsPage(ctx context.Context, deps *data.RuntimeDeps, q GapQuery, cursor string) (op.Page[*orm.SRange], int64, error) {
	offset, err := op.ParseOffsetCursor(cursor)
	if err != nil {
		return op.Page[*orm.SRange]{}, 0, err
	}
	q.Offset = offset
	ranges, total, err := ReadGaps(ctx, deps, q)
	if err != nil {
		return op.Page[*orm.SRange]{}, 0, err
	}
	return OffsetPage(ranges, int64(offset), total), total, nil
}
