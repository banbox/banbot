package dev

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banbot/web/base"
)

type backtestListArgs struct {
	Mode     string `query:"mode"`
	Path     string `query:"path"`
	Strat    string `query:"strat"`
	Period   string `query:"period"`
	RangeStr string `query:"range"`
	MinStart int64  `query:"minStart"`
	MaxStart int64  `query:"maxStart"`
	MaxID    int64  `query:"maxId"`
	Limit    int64  `query:"limit" validate:"gte=0,lte=500"`
	Assets   bool   `query:"assets"`
}

func (s *DevServer) listBacktests(ctx context.Context, args *backtestListArgs) ([]map[string]any, error) {

	if args.Limit <= 0 {
		args.Limit = 20
	}

	qu, conn, err := s.Conn()
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	var startMS, endMS int64
	if args.RangeStr != "" {
		startMS, endMS, _ = config.ParseTimeRange(args.RangeStr)
	}

	tasks, err := qu.FindTasks(ctx, ormu.FindTasksParams{
		Mode:     args.Mode,
		Path:     args.Path,
		Strat:    args.Strat,
		Period:   args.Period,
		StartAt:  startMS,
		StopAt:   endMS,
		MinStart: args.MinStart,
		MaxStart: args.MaxStart,
		MaxID:    args.MaxID,
		Limit:    args.Limit,
	})
	if err != nil {
		return nil, err
	}

	// 处理返回数据
	result := make([]map[string]interface{}, 0, len(tasks))
	for _, task := range tasks {
		taskMap := task.ToMap()
		appendBacktestMetadata(task, taskMap)
		if args.Assets {
			s.appendTaskAssets(task, taskMap)
		}
		result = append(result, taskMap)
	}

	return result, nil
}

type backtestTaskArgs struct {
	TaskID   int64 `query:"task_id" json:"task_id" validate:"required"`
	Research bool  `query:"research" json:"research,omitempty"`
}

func (s *DevServer) backtestSummary(ctx context.Context, args *backtestTaskArgs) (map[string]any, error) {

	qu, conn, err2 := s.Conn()
	if err2 != nil {
		return nil, err2
	}
	defer conn.Close()
	task, err := qu.GetTask(ctx, args.TaskID)
	if err != nil {
		return nil, fmt.Errorf("query task failed: %v", err)
	}
	basePath, pathErr := s.taskBaseDir(task)
	if pathErr != nil {
		return nil, pathErr
	}
	reportDirs, pathErr := s.taskReportDirs(task)
	if pathErr != nil {
		return nil, pathErr
	}
	btPath := firstReportDir(reportDirs, "detail.json")
	unified, unifiedPath, unifiedErr := readUnifiedBacktestReport(basePath)
	if unifiedErr != nil {
		return nil, unifiedErr
	}
	if unified != nil {
		taskMap := task.ToMap()
		appendBacktestMetadata(task, taskMap)
		result := map[string]any{"path": unifiedPath, "task": taskMap, "unified": unified}
		if args.Research {
			result["research"] = s.researchRunInfo(task)
			result["result_source"] = "run.json"
		}
		return result, nil
	}

	configPath := filepath.Join(basePath, "config.yml")
	if !utils.Exists(configPath) {
		configPath = filepath.Join(btPath, "config.yml")
	}
	var cfg *config.Config
	if utils.Exists(configPath) {
		spec, specErr := config.LoadRunSpec(&config.CmdArgs{Configs: []string{configPath}, NoDefault: true, DataDir: s.DataDir()}, false)
		if specErr != nil {
			return nil, specErr
		}
		cfg = backtestTaskConfig(spec)
	}

	// 读取detail.json
	detailPath := filepath.Join(btPath, "detail.json")
	var detail *opt.BTResult
	resultSource := ""
	if utils.Exists(detailPath) {
		detail, err = parseBtResult(detailPath)
		if err != nil {
			return nil, fmt.Errorf("parse backtest result failed: %v", err)
		}
		resultSource = "detail.json"
	} else if cfg != nil && cfg.TimeRange != nil {
		detail = &opt.BTResult{
			StartMS: cfg.TimeRange.StartMS,
			EndMS:   cfg.TimeRange.EndMS,
			OutDir:  btPath,
		}
	}
	var exsMap map[string]*base.SymbolView
	if cfg != nil && len(cfg.Markets) > 0 {
		// the report's markets, as far as this runtime has them
		if symbols := s.symbols(); symbols != nil {
			exsMap = base.SymbolViewMap(symbols, s.marketSymbols(cfg.MarketLabels()...))
		}
	}

	taskMap := task.ToMap()
	appendBacktestMetadata(task, taskMap)
	result := map[string]any{
		"path":   btPath,
		"detail": detail,
		"task":   taskMap,
		"exsMap": exsMap,
	}
	if args.Research {
		result["research"] = s.researchRunInfo(task)
		result["result_source"] = resultSource
	}
	return result, nil
}

type backtestOrderArgs struct {
	TaskID             int64  `query:"task_id" json:"task_id" validate:"required"`
	Page               int    `query:"page" json:"page,omitempty"`
	PageSize           int    `query:"page_size" json:"page_size,omitempty"`
	Symbol             string `query:"symbol" json:"symbol,omitempty"`
	Strategy           string `query:"strategy" json:"strategy,omitempty"`
	EnterTag           string `query:"enter_tag" json:"enter_tag,omitempty"`
	ExitTag            string `query:"exit_tag" json:"exit_tag,omitempty"`
	StartMS            int64  `query:"start_ms" json:"start_ms,omitempty"`
	EndMS              int64  `query:"end_ms" json:"end_ms,omitempty"`
	SortField          string `query:"sort_field" json:"sort_field,omitempty"`
	SortOrder          string `query:"sort_order" json:"sort_order,omitempty"`
	Summary            bool   `query:"summary" json:"summary,omitempty"`
	IncludeResultIndex bool   `query:"include_result_index" json:"include_result_index,omitempty"`
}

func (s *DevServer) backtestOrders(ctx context.Context, args *backtestOrderArgs) (map[string]any, error) {

	if args.Page <= 0 {
		args.Page = 1
	}
	if args.PageSize <= 0 {
		args.PageSize = 20
	}

	qu, conn, err2 := s.Conn()
	if err2 != nil {
		return nil, err2
	}
	defer conn.Close()

	task, err := qu.GetTask(ctx, args.TaskID)
	if err != nil {
		return nil, fmt.Errorf("query task failed: %v", err)
	}

	reportDirs, pathErr := s.taskReportDirs(task)
	if pathErr != nil {
		return nil, pathErr
	}
	allOrders := make([]*ormo.InOutOrder, 0)
	var resultIndex map[*ormo.InOutOrder]int
	if args.IncludeResultIndex {
		resultIndex = make(map[*ormo.InOutOrder]int)
	}
	for index, reportDir := range reportDirs {
		dbPath := filepath.Join(reportDir, "orders.gob")
		if _, statErr := os.Stat(dbPath); statErr != nil {
			if os.IsNotExist(statErr) && len(reportDirs) > 1 {
				continue
			}
			return nil, statErr
		}
		cached, loadErr := s.getGobOrders(dbPath)
		if loadErr != nil {
			return nil, loadErr
		}
		allOrders = append(allOrders, cached...)
		if resultIndex != nil {
			for _, order := range cached {
				resultIndex[order] = index
			}
		}
	}

	var orders = make([]*ormo.InOutOrder, 0, len(allOrders)/10)
	for _, od := range allOrders {
		if args.Symbol != "" && od.Symbol != args.Symbol {
			continue
		}
		if args.Strategy != "" && od.Strategy != args.Strategy {
			continue
		}
		if args.EnterTag != "" && od.EnterTag != args.EnterTag {
			continue
		}
		if args.ExitTag != "" && od.ExitTag != args.ExitTag {
			continue
		}
		// 时间筛选逻辑：EnterAt < endTime && ExitAt > startTime
		if args.StartMS > 0 && od.ExitAt < args.StartMS {
			continue
		}
		if args.EndMS > 0 && od.EnterAt > args.EndMS {
			continue
		}
		orders = append(orders, od)
	}

	if args.Summary {
		return map[string]any{"data": ormo.SummarizeTrades(orders)}, nil
	}

	// 排序处理
	if args.SortField != "" {
		sort.Slice(orders, func(i, j int) bool {
			var less bool
			switch args.SortField {
			case "symbol":
				less = orders[i].Symbol < orders[j].Symbol
			case "direction":
				less = !orders[i].Short && orders[j].Short // long < short
			case "leverage":
				less = orders[i].Leverage < orders[j].Leverage
			case "enter_at":
				less = orders[i].EnterAt < orders[j].EnterAt
			case "enter_tag":
				less = orders[i].EnterTag < orders[j].EnterTag
			case "enter_price":
				enterPriceI := float64(0)
				enterPriceJ := float64(0)
				if orders[i].Enter != nil {
					if orders[i].Enter.Average > 0 {
						enterPriceI = orders[i].Enter.Average
					} else {
						enterPriceI = orders[i].Enter.Price
					}
				}
				if orders[j].Enter != nil {
					if orders[j].Enter.Average > 0 {
						enterPriceJ = orders[j].Enter.Average
					} else {
						enterPriceJ = orders[j].Enter.Price
					}
				}
				less = enterPriceI < enterPriceJ
			case "enter_amount":
				enterAmountI := float64(0)
				enterAmountJ := float64(0)
				if orders[i].Enter != nil {
					if orders[i].Enter.Filled > 0 {
						enterAmountI = orders[i].Enter.Filled
					} else {
						enterAmountI = orders[i].Enter.Amount
					}
				}
				if orders[j].Enter != nil {
					if orders[j].Enter.Filled > 0 {
						enterAmountJ = orders[j].Enter.Filled
					} else {
						enterAmountJ = orders[j].Enter.Amount
					}
				}
				less = enterAmountI < enterAmountJ
			case "exit_at":
				less = orders[i].ExitAt < orders[j].ExitAt
			case "exit_tag":
				less = orders[i].ExitTag < orders[j].ExitTag
			case "exit_price":
				exitPriceI := float64(0)
				exitPriceJ := float64(0)
				if orders[i].Exit != nil {
					if orders[i].Exit.Average > 0 {
						exitPriceI = orders[i].Exit.Average
					} else {
						exitPriceI = orders[i].Exit.Price
					}
				}
				if orders[j].Exit != nil {
					if orders[j].Exit.Average > 0 {
						exitPriceJ = orders[j].Exit.Average
					} else {
						exitPriceJ = orders[j].Exit.Price
					}
				}
				less = exitPriceI < exitPriceJ
			case "exit_amount":
				exitAmountI := float64(0)
				exitAmountJ := float64(0)
				if orders[i].Exit != nil {
					if orders[i].Exit.Filled > 0 {
						exitAmountI = orders[i].Exit.Filled
					} else {
						exitAmountI = orders[i].Exit.Amount
					}
				}
				if orders[j].Exit != nil {
					if orders[j].Exit.Filled > 0 {
						exitAmountJ = orders[j].Exit.Filled
					} else {
						exitAmountJ = orders[j].Exit.Amount
					}
				}
				less = exitAmountI < exitAmountJ
			case "profit":
				less = orders[i].Profit < orders[j].Profit
			default:
				// 默认按时间排序
				less = orders[i].EnterAt < orders[j].EnterAt
			}

			// 如果是降序，反转结果
			if args.SortOrder == "desc" {
				return !less
			}
			return less
		})
	}

	total := len(orders)
	if args.Page-1 > total/args.PageSize {
		return map[string]any{"total": total, "orders": []*ormo.InOutOrder{}}, nil
	}
	start := (args.Page - 1) * args.PageSize
	end := start + args.PageSize
	if end > total {
		end = total
	}
	if start >= total {
		orders = []*ormo.InOutOrder{}
	} else {
		orders = orders[start:end]
	}

	result := map[string]any{
		"total":  total,
		"orders": orders,
	}
	if resultIndex != nil {
		indices := make([]int, len(orders))
		for i, order := range orders {
			indices[i] = resultIndex[order]
		}
		result["result_indices"] = indices
	}
	return result, nil
}
