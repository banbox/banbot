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
	"github.com/banbox/banexg"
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
	Exchange string `query:"exchange"`
	Market   string `query:"market"`
	Symbol   string `query:"symbol"`
	Settle   string `query:"settle"`
	Limit    int    `query:"limit"`
	AfterID  int32  `query:"after_id"`
	Short    bool   `query:"short"`
}

func (s *DevServer) listSymbols(ctx context.Context, args *symbolListArgs) (map[string]any, error) {
	if strings.TrimSpace(args.Exchange) == "" {
		args.Exchange, args.Market, _ = s.identity()
	}
	if strings.TrimSpace(args.Market) == "" {
		_, args.Market, _ = s.identity()
	}

	if !exg.IsAllowedExgID(args.Exchange) && args.Exchange != "" {
		return nil, fmt.Errorf("invalid exchange: %s", args.Exchange)
	}
	if _, ok := banexg.AllMarketTypes[args.Market]; !ok && args.Market != "" {
		return nil, fmt.Errorf("invalid market: %s", args.Market)
	}

	if args.Limit <= 0 && !args.Short {
		args.Limit = 20
	}

	deps, cleanup, err := s.dataFor(ctx, args.Exchange, args.Market)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	// 获取所有品种
	symbols := deps.Symbols
	if symbols == nil {
		return nil, fmt.Errorf("dev server symbol state is required")
	}
	allSymbols := symbols.GetExSymbols(args.Exchange, args.Market)

	// 过滤
	var filtered []*orm.ExSymbol
	if args.Symbol != "" || args.Settle != "" {
		lowSymbol := strings.ToLower(args.Symbol)
		for _, s := range allSymbols {
			if lowSymbol != "" && !strings.Contains(strings.ToLower(s.Symbol), lowSymbol) {
				continue
			}
			if args.Settle != "" && !strings.HasSuffix(s.Symbol, args.Settle) {
				continue
			}
			filtered = append(filtered, s)
		}
	} else {
		filtered = make([]*orm.ExSymbol, 0, len(allSymbols))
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
			"total":    total,
			"data":     dataMap,
			"exchange": args.Exchange,
			"market":   args.Market,
		}, nil
	}

	return map[string]any{
		"total":    total,
		"data":     filtered,
		"exchange": args.Exchange,
		"market":   args.Market,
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
	Exchange  string `query:"exchange"`
	Market    string `query:"market"`
}

func (s *DevServer) dataCoverage(ctx context.Context, args *dataCoverageArgs) (map[string]any, error) {
	var hasData *bool
	if args.HasData != "" && args.HasData != "all" {
		val := args.HasData == "true" || args.HasData == "1"
		hasData = &val
	}
	deps, cleanup, err := s.dataFor(ctx, args.Exchange, args.Market)
	if err != nil {
		return nil, err
	}
	defer cleanup()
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
	return map[string]any{"data": ranges, "total": total}, nil
}
