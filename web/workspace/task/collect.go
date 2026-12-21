package task

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// infoKeys are the detail.json metrics copied into the info column of a collected backtest row.
var infoKeys = []string{"maxOpenOrders", "showDrawDownPct", "barNum", "maxDrawDownVal", "showDrawDownVal", "totalInvest",
	"totProfit", "totCost", "totFee", "totProfitPct", "sortinoRatio", "steadyScore", "ulcerIndex", "ulcerPerformanceIndex", "ulcerSource"}

// CollectResults reconciles the task table with the report directories below btRoot: reports
// without a row are added, rows whose report vanished are deleted (except interrupted and running
// ones). collect reads one report directory; it decides between regular, separate and unified reports.
func CollectResults(ctx context.Context, qu *ormu.Queries, btRoot string, collect func(rootDir, relPath string) (*ormu.Task, error), log *zap.Logger) error {
	tasks, err2 := qu.FindTasks(ctx, ormu.FindTasksParams{Mode: ModeBacktest})
	if err2 != nil {
		return err2
	}
	taskMap := make(map[string]*ormu.Task)
	for _, t := range tasks {
		taskMap[t.Path] = t
	}

	addNum, delNum := 0, 0
	err := fsx.EnsureDir(btRoot, 0755)
	if err != nil {
		return err
	}
	err = filepath.Walk(btRoot, func(fullPath string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() || fullPath == btRoot {
			return nil
		}

		relPath, err := filepath.Rel(btRoot, fullPath)
		if err != nil {
			return err
		}
		relPath = filepath.ToSlash(relPath)
		if _, ok := taskMap[relPath]; ok {
			// A registered task owns its complete output subtree. Separate
			// policy reports live below this directory and must never be
			// re-discovered as independent tasks.
			delete(taskMap, relPath)
			return filepath.SkipDir
		}

		separateDir, readErr := hasPolicyReportDirs(fullPath)
		if readErr != nil {
			return readErr
		}
		task, err := collect(btRoot, relPath)
		if err != nil || task == nil {
			if err == nil && separateDir {
				// Keep partial --separate output below the parent task. A
				// policy report is not a standalone Web task.
				return filepath.SkipDir
			}
			return err
		}

		_, err = qu.AddTask(ctx, ormu.AddTaskParams{
			Mode:        task.Mode,
			Path:        task.Path,
			Strats:      task.Strats,
			Periods:     task.Periods,
			Pairs:       task.Pairs,
			CreateAt:    task.CreateAt,
			StartAt:     task.StartAt,
			StopAt:      task.StopAt,
			Status:      task.Status,
			Progress:    task.Progress,
			OrderNum:    task.OrderNum,
			ProfitRate:  task.ProfitRate,
			WinRate:     task.WinRate,
			MaxDrawdown: task.MaxDrawdown,
			Sharpe:      task.Sharpe,
			Info:        task.Info,
		})
		addNum += 1
		// A discovered report owns its complete subtree. This is required for
		// --separate runs, where policy_1/policy_2 are reports of the parent
		// task rather than independent tasks.
		if err == nil {
			return filepath.SkipDir
		}
		return err
	})
	if err != nil {
		return err
	}
	if len(taskMap) > 0 {
		delIds := make([]int64, 0, len(taskMap))
		for _, t := range taskMap {
			if t.Status != StatusInterrupted && t.Status != ormu.BtStatusRunning {
				delIds = append(delIds, t.ID)
			}
		}
		if len(delIds) > 0 {
			delNum = len(delIds)
			err = qu.DelTasks(ctx, delIds)
		}
	}

	log.Info("collect backtest tasks", zap.Int("add", addNum), zap.Int("del", delNum))

	return err
}

func CollectTask(rootDir, relPath string) (*ormu.Task, error) {
	btDir, pathErr := ResolveReportRoot(rootDir, relPath)
	if pathErr != nil {
		return nil, pathErr
	}
	fileInfo, err := os.Stat(filepath.Join(btDir, "assets.html"))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	// 读取并解析 detail.json
	detailPath := filepath.Join(btDir, "detail.json")
	detailBytes, err := os.ReadFile(detailPath)
	if err != nil {
		return nil, nil // 如果detail.json不存在则跳过
	}

	var data = make(map[string]interface{})
	if err = utils.Unmarshal(detailBytes, &data, utils.JsonNumDefault); err != nil {
		return nil, nil
	}

	spec, warnings, err2 := config.LoadStored(&config.LoadOptions{
		Configs:   []string{filepath.Join(btDir, "config.yml")},
		NoDefault: true,
	})
	if err2 != nil {
		return nil, err2
	}
	config.LogStoredWarnings(btDir, warnings)
	cfg := spec.View()

	d := make(map[string]interface{})
	for _, k := range infoKeys {
		d[k] = data[k]
	}
	d["leverage"] = cfg.Leverage
	// Only the base currency and the configured pegged tokens have a price without a market runtime.
	walletTot := float64(0)
	// The price state holds no quotes here: it only knows which codes are par with the base currency.
	prices := marketstate.NewPriceState()
	prices.SetParityCurrencies(cfg.ParityCurrencies()...)
	for code, amt := range cfg.WalletAmounts {
		if price := prices.GetCcyPriceAt(0, code, "", marketstate.PriceExpireMS); price > 0 {
			walletTot += price * amt
		}
	}
	d["walletAmount"] = walletTot
	d["stakeAmount"] = cfg.StakeAmount
	infoText, err := utils.MarshalString(d)
	if err != nil {
		return nil, err
	}
	dayMSecs := int64(utils.TFToSecs("1d") * 1000)
	createMS := int64(utils.GetMapVal(data, "createMS", float64(0)))
	if createMS == 0 {
		createMS = fileInfo.ModTime().UnixMilli()
	}
	return &ormu.Task{
		Mode:        "backtest",
		Path:        relPath,
		Strats:      strings.Join(cfg.Strats(), ","),
		Periods:     strings.Join(cfg.RunTimeFrames(), ","),
		Pairs:       cfg.ShowPairs(),
		CreateAt:    createMS,
		StartAt:     utils.AlignTfMSecs(cfg.TimeRange.StartMS, dayMSecs),
		StopAt:      utils.AlignTfMSecs(cfg.TimeRange.EndMS, dayMSecs),
		Status:      ormu.BtStatusDone,
		Progress:    1,
		OrderNum:    int64(utils.GetMapVal(data, "orderNum", float64(0))),
		ProfitRate:  utils.GetMapVal(data, "totProfitPct", float64(0)),
		WinRate:     utils.GetMapVal(data, "winRatePct", float64(0)),
		MaxDrawdown: utils.GetMapVal(data, "maxDrawDownPct", float64(0)),
		Sharpe:      utils.GetMapVal(data, "sharpeRatio", float64(0)),
		Info:        infoText,
	}, nil
}

func CollectSeparate(rootDir, relPath string) (*ormu.Task, error) {
	btDir, pathErr := ResolveReportRoot(rootDir, relPath)
	if pathErr != nil {
		return nil, pathErr
	}
	configPath := filepath.Join(btDir, "config.yml")
	hasPolicyDir, err := hasPolicyReportDirs(btDir)
	if err != nil {
		return nil, err
	}
	if !hasPolicyDir {
		return nil, nil
	}
	spec, warnings, cfgErr := config.LoadStored(&config.LoadOptions{
		Configs:   []string{configPath},
		NoDefault: true,
	})
	if cfgErr != nil {
		return nil, cfgErr
	}
	config.LogStoredWarnings(configPath, warnings)
	cfg := spec.View()
	policies := cfg.TimeSeriesPolicies()
	if len(policies) <= 1 {
		return nil, nil
	}

	// Require the expected contiguous policy directories. This avoids
	// publishing a task while one policy is still running or when an old,
	// unrelated directory happens to be present below the task root.
	children := make([]*ormu.Task, 0, len(policies))
	reportPaths := make([]string, 0, len(policies))
	for i := range policies {
		policyRel := filepath.Join(relPath, fmt.Sprintf("policy_%d", i+1))
		child, childErr := CollectTask(rootDir, policyRel)
		if childErr != nil {
			return nil, childErr
		}
		if child == nil {
			return nil, nil
		}
		children = append(children, child)
		reportPaths = append(reportPaths, filepath.ToSlash(policyRel))
	}

	createMS := int64(0)
	if info, statErr := os.Stat(configPath); statErr == nil {
		createMS = info.ModTime().UnixMilli()
	}
	if createMS == 0 {
		createMS = children[0].CreateAt
	}

	// Metrics from independent policy runs do not have a mathematically
	// correct parent aggregation (each report starts with its own wallet).
	// Keep the order count and explicit child paths, while leaving the
	// per-policy metrics in their own reports for consumers to inspect.
	infoData := map[string]interface{}{
		"separate":    true,
		"reportPaths": reportPaths,
		"policyCount": len(children),
	}
	infoText, marshalErr := utils.MarshalString(infoData)
	if marshalErr != nil {
		return nil, marshalErr
	}
	orderNum := int64(0)
	for _, child := range children {
		orderNum += child.OrderNum
	}
	return &ormu.Task{
		Mode:     "backtest",
		Path:     relPath,
		Strats:   strings.Join(cfg.Strats(), ","),
		Periods:  strings.Join(cfg.RunTimeFrames(), ","),
		Pairs:    cfg.ShowPairs(),
		CreateAt: createMS,
		StartAt:  utils.AlignTfMSecs(cfg.TimeRange.StartMS, int64(utils.TFToSecs("1d")*1000)),
		StopAt:   utils.AlignTfMSecs(cfg.TimeRange.EndMS, int64(utils.TFToSecs("1d")*1000)),
		Status:   ormu.BtStatusDone,
		Progress: 1,
		OrderNum: orderNum,
		Info:     infoText,
	}, nil
}

func hasPolicyReportDirs(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if entry.IsDir() && strings.HasPrefix(entry.Name(), "policy_") {
			return true, nil
		}
	}
	return false, nil
}
