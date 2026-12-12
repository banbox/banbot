package dev

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"

	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/base"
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

type symbolListArgs struct {
	// Market is a market label of the runtime; empty = every market.
	Market  string `query:"market"`
	Symbol  string `query:"symbol"`
	Settle  string `query:"settle"`
	Limit   int    `query:"limit" validate:"gte=0,lte=5000"`
	AfterID int32  `query:"after_id"`
	Short   bool   `query:"short"`
}

func (s *DevServer) listSymbols(_ context.Context, args *symbolListArgs) (map[string]any, error) {
	args.Market = strings.TrimSpace(args.Market)
	if args.Limit <= 0 && !args.Short {
		args.Limit = 20
	}
	symbols := s.symbols()
	if symbols == nil {
		return nil, fmt.Errorf("dev server symbol state is required")
	}
	// the instruments of the selected market, or of every market of the runtime
	selected := s.markets().List()
	if args.Market != "" {
		market, err := s.market(args.Market, "list symbols")
		if err != nil {
			return nil, err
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

	// 过滤
	var filtered []*orm.Instrument
	if args.Symbol != "" || args.Settle != "" {
		lowSymbol := strings.ToLower(args.Symbol)
		for _, s := range allSymbols {
			if lowSymbol != "" && !strings.Contains(strings.ToLower(s.Symbol), lowSymbol) {
				continue
			}
			settle := s.Settle
			if settle == "" {
				settle = s.Quote
			}
			if args.Settle != "" && settle != args.Settle {
				continue
			}
			filtered = append(filtered, s)
		}
	} else {
		filtered = make([]*orm.Instrument, 0, len(allSymbols))
		for _, exs := range allSymbols {
			filtered = append(filtered, exs)
		}
	}

	// 按ID排序
	sort.Slice(filtered, func(i, j int) bool {
		return filtered[i].ID < filtered[j].ID
	})

	// 获取总数
	total := len(filtered)

	// 根据afterId过滤
	if args.AfterID > 0 {
		index := sort.Search(len(filtered), func(i int) bool { return filtered[i].ID > args.AfterID })
		filtered = filtered[index:]
	}

	// 截取limit个
	if args.Limit > 0 && len(filtered) > args.Limit {
		filtered = filtered[:args.Limit]
	}

	if args.Short {
		dataMap := make(map[string]int32)
		for _, exs := range filtered {
			dataMap[exs.Symbol] = exs.ID
		}
		return map[string]any{
			"total":   total,
			"data":    dataMap,
			"market":  args.Market,
			"markets": s.marketRefs(),
		}, nil
	}

	views := make([]*base.SymbolView, len(filtered))
	for i, item := range filtered {
		views[i] = base.NewSymbolView(symbols, item)
	}
	return map[string]any{
		"total":   total,
		"data":    views,
		"market":  args.Market,
		"markets": s.marketRefs(),
	}, nil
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
