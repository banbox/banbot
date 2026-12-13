package data

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
	wsymbols "github.com/banbox/banbot/web/workspace/symbols"
	"github.com/banbox/banexg/errs"
)

func AvailableStrategies(ctx context.Context) ([]string, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	output, err := exec.CommandContext(ctx, exe, "tool", "list_strats").Output()
	if err != nil {
		return nil, fmt.Errorf("list strategies: %w", err)
	}
	return strings.Split(strings.TrimSpace(string(output)), "\n"), nil
}

// symbolListIn filters and pages the instruments of the runtime in SID order.
type symbolListIn struct {
	op.PageIn
	// Market is a market label of the runtime; empty = every market.
	Market string `json:"market,omitempty" query:"market" jsonschema:"Market label of this runtime; empty lists every market"`
	Symbol string `json:"symbol,omitempty" query:"symbol" jsonschema:"Case-insensitive substring of the symbol name"`
	Settle string `json:"settle,omitempty" query:"settle" jsonschema:"Settle currency"`
}

// symbolListOut is one page of instruments; Total counts every match, not only this page.
type symbolListOut struct {
	op.Page[*base.SymbolView]
	Total   int              `json:"total"`
	Market  string           `json:"market"`
	Markets []core.MarketRef `json:"markets"`
}

func (s *Handlers) listSymbols(_ context.Context, in symbolListIn) (symbolListOut, error) {
	in.Market = strings.TrimSpace(in.Market)
	afterID, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return symbolListOut{}, err
	}
	symbols := s.Symbols()
	if symbols == nil {
		return symbolListOut{}, fmt.Errorf("dev server symbol state is required")
	}
	// the instruments of the selected market, or of every market of the runtime
	selected := s.Markets().List()
	if in.Market != "" {
		market, err := s.Market(in.Market, "list symbols")
		if err != nil {
			return symbolListOut{}, err
		}
		selected = []*exgmarket.MarketCtx{market}
	}
	filtered, total := wsymbols.Search(symbols, selected, in.Symbol, in.Settle, afterID, in.Limit)
	views := make([]*base.SymbolView, len(filtered))
	for i, item := range filtered {
		views[i] = base.NewSymbolView(symbols, item)
	}
	page := op.NewPage(views, in.Limit, func(last *base.SymbolView) string { return op.IntCursor(int64(last.SID)) })
	return symbolListOut{Page: page, Total: total, Market: in.Market, Markets: s.MarketRefs()}, nil
}

type dataCoverageArgs struct {
	Source    string
	Table     string
	TimeFrame string
	Sid       int32
	HasData   string
	Offset    int
	Limit     int
}

func (s *Handlers) dataCoverage(ctx context.Context, args *dataCoverageArgs) ([]*SeriesRangeRow, int64, error) {
	var hasData *bool
	if args.HasData != "" && args.HasData != "all" {
		val := args.HasData == "true" || args.HasData == "1"
		hasData = &val
	}
	if s == nil || s.Data == nil {
		return nil, 0, errs.NewMsg(errs.CodeParamRequired, "dev server data dependencies are required")
	}
	ranges, total, err := wsymbols.Coverage(ctx, s.Data, ormSeries.ListSeriesRangeSummariesArgs{Source: args.Source, Table: args.Table,
		TimeFrame: args.TimeFrame, Sid: args.Sid, HasData: hasData, Offset: args.Offset, Limit: args.Limit})
	if err != nil {
		return nil, 0, err
	}
	rows := make([]*SeriesRangeRow, len(ranges))
	for i, item := range ranges {
		rows[i] = &SeriesRangeRow{Sid: item.Sid, Table: item.Table, Source: item.Source, Timeframe: item.Timeframe,
			StartMs: item.StartMs, StopMs: item.StopMs, HasData: item.HasData, Segments: item.Segments,
			Symbol: base.NewSymbolView(s.Data.Symbols, item.Symbol)}
	}
	return rows, total, nil
}

// SeriesRangesOut is one page of stored series coverage; Total counts every match.
type SeriesRangesOut struct {
	op.Page[*SeriesRangeRow]
	Total int64 `json:"total"`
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
