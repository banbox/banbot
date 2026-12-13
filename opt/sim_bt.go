package opt

import (
	"bufio"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

type BTSection struct {
	StartMS int64
	EndMS   int64
	PairMap map[string]bool
}

/*
RunSimBT
Perform rolling simulation backtest, extract trading symbols for each time range from the log file, export orders & enters2.html

执行滚动模拟回测，从日志文件中提取每个区间的交易品种，并进行回测；导出订单记录和enters2.html
*/
// RunSimBT replays report sections through isolated backtest runtimes.
func RunSimBT(args *Options, snapshot *config.Spec, runner *TrialRunner) *errs.Error {
	if args.In == "" {
		log.Warn("-in is required")
		return nil
	}
	if !fsx.Exists(filepath.Join(args.In, "config.yml")) {
		return errs.NewMsg(errs.CodeIOReadFail, "not a valid backtest report dir, `config.yml` not exist!")
	}
	if snapshot == nil || snapshot.View() == nil || runner == nil {
		return errs.NewMsg(errs.CodeParamInvalid, "simulation requires a runtime snapshot and trial runner")
	}
	cfg := snapshot.View()

	logPath := filepath.Join(args.In, "out.log")
	// the log lists the pairs of a section as written (core.FormatPairGroups); one market keeps them unambiguous
	labels := cfg.MarketLabels()
	if len(labels) != 1 {
		return errs.NewMsg(errs.CodeNotSupport, "simulation from a backtest log works on one market, the config has %d (%s)",
			len(labels), strings.Join(labels, ", "))
	}
	sections, err := parseLogFile(logPath, cfg.TimeRange.EndMS)
	if err != nil {
		return err
	}

	// 收集所有订单
	var allOrders []*ormo.InOutOrder
	var reportDeps *ReportDeps
	for i, sec := range sections {
		log.Info("run section", zap.Int64("start", sec.StartMS), zap.Int64("end", sec.EndMS))

		runSnapshot := deriveSimulationSnapshot(snapshot, sec.StartMS, sec.EndMS,
			sectionPairs(sec.PairMap, cfg.BTStrict), cfg.TimeSeriesPolicies())
		bt, cleanup, err := runner.Backtest(runSnapshot, BacktestOptions{Mode: ModeTrial})
		if err != nil {
			return err
		}
		if err = bt.RunContext(bt.backtestSeriesContext()); err != nil {
			if cleanup != nil {
				cleanup()
			}
			return err
		}

		// 收集订单
		runtimeDeps := bt.RuntimeDependencies()
		if runtimeDeps == nil || runtimeDeps.Orders == nil {
			if cleanup != nil {
				cleanup()
			}
			return errs.NewMsg(errs.CodeRunTime, "simulation backtest did not retain runtime orders")
		}
		if reportDeps == nil {
			reportDeps = reportDepsFromRuntime(runtimeDeps)
		}
		orders := runtimeDeps.Orders.HistoricalOrders()
		allOrders = append(allOrders, orders...)
		if cleanup != nil {
			cleanup()
		}

		// 输出进度
		log.Info("finished", zap.Int("current", i+1), zap.Int("total", len(sections)),
			zap.Int("orders", len(orders)))
	}

	// 保存订单
	err = saveOrders(allOrders, filepath.Join(args.In, "orders2"), reportDeps)
	if err != nil {
		return err
	}
	// 生成enters并保存
	outPath := filepath.Join(args.In, "enters2.html")
	err = dumpEnterTagCumProfitsWithDeps(outPath, allOrders, 600, reportDeps)
	if err != nil {
		return err
	}

	log.Info("roll backtest finished",
		zap.Int("total_sections", len(sections)),
		zap.Int("total_orders", len(allOrders)))
	return nil
}

func deriveSimulationSnapshot(source *config.Spec, startMS, endMS int64, pairs []string,
	policies []*config.RunPolicyConfig) *config.Spec {
	derived := deriveBacktestSnapshot(source, startMS, endMS, pairs, policies)
	if derived == nil || derived.View() == nil {
		return derived
	}
	// Simulation sections must replay exactly the pairs captured in the log;
	// runtime pair rotation would change the historical workload.
	return derived.Derive(func(cfg *config.Config) { cfg.PairMgr = &config.PairMgrConfig{} })
}

func sectionPairs(pairMap map[string]bool, strict bool) []string {
	return slices.Collect(colls.MapKeys(pairMap, strict))
}

// parseLogFile 解析日志文件，提取每个回测区间的信息
func parseLogFile(logPath string, endMS int64) ([]*BTSection, *errs.Error) {
	file, err := os.Open(logPath)
	if err != nil {
		return nil, errs.New(errs.CodeIOReadFail, err)
	}
	defer file.Close()

	var sections []*BTSection
	var sec *BTSection

	bulkReg := regexp.MustCompile(`bulk down (\w+) \d+ pairs [\d-]+ \d+:\d+:\d+-(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})`)
	pairReg := regexp.MustCompile(`^\(\d+\): (.+)$`)

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()

		// 解析区间结束时间
		if matches := bulkReg.FindStringSubmatch(line); len(matches) > 2 {
			startTime, err := time.Parse("2006-01-02 15:04:05", matches[2])
			if err != nil {
				continue
			}
			startMS := startTime.UnixMilli()

			// 如果是新区间，创建新的section
			if sec == nil || sec.StartMS != startMS && len(sec.PairMap) > 0 {
				if sec != nil {
					sec.EndMS = startMS
					sections = append(sections, sec)
				}
				sec = &BTSection{
					StartMS: startMS,
					PairMap: make(map[string]bool),
				}
			} else if sec.StartMS > startMS {
				sec.StartMS = startMS
			}
		} else if sec != nil {
			// 解析交易品种
			if matches = pairReg.FindStringSubmatch(line); len(matches) > 1 {
				for _, pair := range strings.Fields(matches[1]) {
					sec.PairMap[pair] = true
				}
			}
		}
	}

	if sec != nil {
		sec.EndMS = endMS
		sections = append(sections, sec)
	}
	return sections, nil
}

// saveOrders 保存订单到CSV和GOB文件
func saveOrders(orders []*ormo.InOutOrder, outPath string, deps *ReportDeps) *errs.Error {
	// 保存为CSV
	csvPath := outPath + ".csv"
	if err := dumpOrdersCSV(orders, csvPath, deps); err != nil {
		return errs.New(errs.CodeIOWriteFail, err)
	}

	// 保存为GOB
	err2 := ormo.DumpOrdersGobItems(outPath+".gob", orders)
	if err2 != nil {
		return err2
	}
	return nil
}
