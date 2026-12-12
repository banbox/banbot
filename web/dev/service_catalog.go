package dev

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/errs"
)

func availableStrategies(ctx context.Context) ([]string, error) {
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

func (s *DevServer) strategyTree() ([]FileNode, error) {
	baseDir, err := s.getRootDir()
	if err != nil {
		return nil, err
	}

	var files []FileNode
	// 遍历目录
	err = filepath.Walk(baseDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if (info.IsDir() || info.Mode()&os.ModeSymlink != 0) && inPrivateDeployDir(path, s.DataDir()) {
			if info.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(info.Name(), ".") {
			return nil
		}

		// 计算相对路径
		relPath, err := filepath.Rel(baseDir, path)
		if err != nil {
			return err
		}

		if relPath == "." {
			return nil
		}
		relPath = strings.ReplaceAll(relPath, "\\", "/")

		if info.IsDir() {
			// 对于目录，添加末尾斜杠
			files = append(files, FileNode{
				Path: relPath + "/",
			})
		} else {
			files = append(files, FileNode{
				Path:  relPath,
				Size:  info.Size(),
				Stamp: info.ModTime().UnixMilli(),
			})
		}

		return nil
	})

	if err != nil {
		return nil, err
	}

	return files, nil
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

func (s *DevServer) listSymbols(_ context.Context, in symbolListIn) (symbolListOut, error) {
	in.Market = strings.TrimSpace(in.Market)
	afterID, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return symbolListOut{}, err
	}
	symbols := s.symbols()
	if symbols == nil {
		return symbolListOut{}, fmt.Errorf("dev server symbol state is required")
	}
	// the instruments of the selected market, or of every market of the runtime
	selected := s.markets().List()
	if in.Market != "" {
		market, err := s.market(in.Market, "list symbols")
		if err != nil {
			return symbolListOut{}, err
		}
		selected = []*exg.MarketCtx{market}
	}
	allSymbols := make(map[int32]*orm.Instrument)
	for _, market := range selected {
		for sid, ins := range symbols.ListMarket(market) {
			if _, ok := allSymbols[sid]; !ok {
				allSymbols[sid] = ins
			}
		}
	}
	lowSymbol := strings.ToLower(in.Symbol)
	filtered := make([]*orm.Instrument, 0, len(allSymbols))
	for _, ins := range allSymbols {
		if lowSymbol != "" && !strings.Contains(strings.ToLower(ins.Symbol), lowSymbol) {
			continue
		}
		settle := ins.Settle
		if settle == "" {
			settle = ins.Quote
		}
		if in.Settle != "" && settle != in.Settle {
			continue
		}
		filtered = append(filtered, ins)
	}
	sort.Slice(filtered, func(i, j int) bool { return filtered[i].ID < filtered[j].ID })
	total := len(filtered)
	if afterID > 0 {
		index := sort.Search(len(filtered), func(i int) bool { return int64(filtered[i].ID) > afterID })
		filtered = filtered[index:]
	}
	// one extra row tells whether another page follows
	if len(filtered) > in.Limit+1 {
		filtered = filtered[:in.Limit+1]
	}
	views := make([]*base.SymbolView, len(filtered))
	for i, item := range filtered {
		views[i] = base.NewSymbolView(symbols, item)
	}
	page := op.NewPage(views, in.Limit, func(last *base.SymbolView) string { return op.IntCursor(int64(last.SID)) })
	return symbolListOut{Page: page, Total: total, Market: in.Market, Markets: s.marketRefs()}, nil
}

type dataCoverageArgs struct {
	Source    string `query:"source"`
	Table     string `query:"table"`
	TimeFrame string `query:"tf"`
	Sid       int32  `query:"sid"`
	HasData   string `query:"has_data"`
	Offset    int    `query:"offset"`
	Limit     int    `query:"limit"`
}

func (s *DevServer) dataCoverage(ctx context.Context, args *dataCoverageArgs) (*seriesRangesOut, error) {
	var hasData *bool
	if args.HasData != "" && args.HasData != "all" {
		val := args.HasData == "true" || args.HasData == "1"
		hasData = &val
	}
	// coverage is read from the shared storage; the runtime catalog names the instruments of every market
	if s == nil || s.Data == nil {
		return nil, errs.NewMsg(errs.CodeParamRequired, "dev server data dependencies are required")
	}
	deps := s.Data
	sess, conn, err := dataConnFor(ctx, deps)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	ranges, total, err2 := sess.ListSeriesRangeSummaries(orm.ListSeriesRangeSummariesArgs{
		Source:    args.Source,
		Table:     args.Table,
		TimeFrame: args.TimeFrame,
		Sid:       args.Sid,
		HasData:   hasData,
		Offset:    args.Offset,
		Limit:     args.Limit,
	})
	if err2 != nil {
		return nil, err2
	}
	rows := make([]*seriesRangeRow, len(ranges))
	for i, item := range ranges {
		rows[i] = &seriesRangeRow{Sid: item.Sid, Table: item.Table, Source: item.Source, Timeframe: item.Timeframe,
			StartMs: item.StartMs, StopMs: item.StopMs, HasData: item.HasData, Segments: item.Segments,
			Symbol: base.NewSymbolView(deps.Symbols, item.Symbol)}
	}
	return &seriesRangesOut{Data: rows, Total: total}, nil
}

// seriesRangesOut is one page of stored series coverage.
type seriesRangesOut struct {
	Data  []*seriesRangeRow `json:"data"`
	Total int64             `json:"total"`
}

// seriesRangeRow is orm.SeriesRangeSummary with the symbol in the shape the UI reads.
type seriesRangeRow struct {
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
