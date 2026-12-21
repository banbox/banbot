package opt

import (
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banbot/pkg/textx"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

/*
RunBTOverOpt
Backtesting mode based on continuous parameter tuning. Approach the real situation and avoid using future information to adjust parameters for backtesting.
基于持续调参的回测模式。接近实盘情况，避免使用未来信息调参回测。
*/
func RunBTOverOpt(args *Options, snapshot *config.Spec, runner *TrialRunner) *errs.Error {
	t, err := newRollBtOpt(args, snapshot, runner)
	if err != nil || t == nil {
		return err
	}
	workbench := t.settings.workbench
	var lastWal map[string]float64
	var lastRes *BTResult
	var lastOrders []*ormo.InOutOrder
	lastPols := clonePolicies(t.initPols)
	pbar := cliui.NewPrgBar(int((t.allEndMs-t.curMs)/1000), "BtOpt")
	defer pbar.Close()
	for t.curMs < t.allEndMs {
		window := WorkbenchWindow{TrainStartMS: t.curMs - t.reviewMSecs, TrainEndMS: t.curMs,
			TestEndMS: min(t.curMs+t.runMSecs, t.allEndMs), Status: "skipped"}
		pbar.Add(int(t.runMSecs / 1000))
		polStr, err := t.next(args.PairPicker)
		if err != nil {
			return err
		}
		polList, err := parseRunPolicies(polStr)
		if err != nil {
			return err
		}
		if len(polList) == 0 {
			log.Warn("no RunPolicy for ", zap.Int64("start", t.dateRange.StartMS/1000),
				zap.Int64("end", t.curMs/1000))
			if workbench != nil {
				if err := appendWorkbenchRow(filepath.Join(t.outDir, WindowFile), window); err != nil {
					return err
				}
			}
			t.curMs += t.runMSecs
			continue
		}
		lastPols = applyOptPolicies(lastPols, polList, args.Alpha)
		t.setRunRange()
		outDir := filepath.Join(t.outDir, args.Picker)
		runSnapshot := deriveBacktestSnapshot(t.snapshot, t.dateRange.StartMS, t.dateRange.EndMS,
			t.snapshot.View().Pairs, lastPols)
		bt, cleanup, err := t.runner.Backtest(runSnapshot, BacktestOptions{Mode: ModeFull, OutDir: outDir})
		if err != nil {
			return err
		}
		previousOrders := len(lastOrders)
		err = runWithCleanup(cleanup, func() *errs.Error {
			deps := bt.RuntimeDependencies()
			if deps == nil || deps.Trading == nil || deps.Orders == nil {
				return errs.NewMsg(errs.CodeRunTime, "backtest factory returned incomplete runtime dependencies")
			}
			wallets := deps.Trading.Wallet(bt.defaultAccount())
			if lastWal != nil {
				wallets.SetWallets(lastWal)
			}
			if err := restoreRollingResult(bt, lastRes, lastOrders); err != nil {
				return err
			}
			if err := bt.RunContext(bt.backtestSeriesContext()); err != nil {
				return err
			}
			lastRes, lastOrders = detachRollingResult(bt)
			lastWal = wallets.DumpAvas()
			return nil
		})
		if err != nil {
			return err
		}
		if workbench != nil {
			window.Status = "ok"
			window.Policies = make(map[string]map[string]float64, len(lastPols))
			for i, policy := range lastPols {
				window.Policies[fmt.Sprintf("%d · %s", i+1, policy.Key())] = policy.Params
			}
			window.Cumulative = trialMetrics(lastRes)
			window.TestOrders = len(lastOrders) - previousOrders
			if err := appendWorkbenchRow(filepath.Join(t.outDir, WindowFile), window); err != nil {
				return err
			}
		}
		t.curMs += t.runMSecs
	}
	err = t.dumpConfig()
	if err != nil {
		return err
	}
	log.Info("Rolling Optimization Backtesting finished", zap.String("at", t.outDir))
	return nil
}

func restoreRollingResult(bt *BackTest, previous *BTResult, orders []*ormo.InOutOrder) *errs.Error {
	if bt == nil || bt.RuntimeDependencies() == nil || bt.RuntimeDependencies().Orders == nil {
		return errs.NewMsg(errs.CodeRunTime, "rolling backtest requires an order state")
	}
	deps := bt.RuntimeDependencies()
	for _, order := range orders {
		deps.Orders.AddHistoricalOrder(order)
	}
	if previous != nil {
		previous.runtimeDeps = deps
		previous.reportDeps = reportDepsFromRuntime(deps)
		bt.BTResult = previous
	}
	return nil
}

func detachRollingResult(bt *BackTest) (*BTResult, []*ormo.InOutOrder) {
	if bt == nil || bt.BTResult == nil {
		return nil, nil
	}
	result := bt.BTResult
	var orders []*ormo.InOutOrder
	if deps := bt.RuntimeDependencies(); deps != nil && deps.Orders != nil {
		orders = deps.Orders.HistoricalOrders()
	}
	// Cleanup resets the runtime's mutable registries. The next window binds
	// this accumulated result to its own runtime before it is read again.
	result.runtimeDeps = nil
	result.reportDeps = nil
	return result, orders
}

func RunRollBTPicker(args *Options, snapshot *config.Spec, runner *TrialRunner) *errs.Error {
	t, err := newRollBtOpt(args, snapshot, runner)
	if err != nil || t == nil {
		return err
	}
	pbar := cliui.NewPrgBar(int((t.allEndMs-t.curMs)/1000), "RollPicker")
	defer pbar.Close()
	pickers, err := getTestPickers(args.Picker)
	if err != nil {
		return err
	}
	var rows, rows2 [][]string
	head := []string{"date"}
	head = append(head, pickers...)
	rows = append(rows, head)
	rows2 = append(rows2, head)
	for t.curMs < t.allEndMs {
		pbar.Add(int(t.runMSecs / 1000))
		scores := make([]float64, 0, len(pickers))
		row := []string{btime.MSToTime(t.curMs).In(t.snapshot.Location()).Format(core.DateFmt)}
		row2 := []string{row[0]}
		items := make([]*ValItem, 0, len(pickers))
		log.Info("test pickers for", zap.String("dt", row[0]))
		for i, picker := range pickers {
			t.args.Picker = picker
			polStr, err := t.next(args.PairPicker)
			if err != nil {
				return err
			}
			polList, err := parseRunPolicies(polStr)
			if err != nil {
				return err
			}
			if len(polList) == 0 {
				log.Warn("no RunPolicy for ", zap.Int64("start", t.dateRange.StartMS/1000),
					zap.Int64("end", t.curMs/1000))
				t.curMs += t.runMSecs
				continue
			}
			t.setRunRange()
			runSnapshot := deriveBacktestSnapshot(t.snapshot, t.dateRange.StartMS, t.dateRange.EndMS,
				t.snapshot.View().Pairs, polList)
			bt, cleanup, err := t.runner.Backtest(runSnapshot, BacktestOptions{Mode: ModeTrial})
			if err != nil {
				return err
			}
			err = runWithCleanup(cleanup, func() *errs.Error { return bt.RunContext(bt.backtestSeriesContext()) })
			if err != nil {
				return err
			}
			score := bt.Score()
			scores = append(scores, score)
			row = append(row, strconv.FormatFloat(score, 'f', 3, 64))
			items = append(items, &ValItem{Tag: picker, Score: score, Order: i})
		}
		slices.SortFunc(items, func(a, b *ValItem) int {
			return cmp.Compare(b.Score, a.Score)
		})
		for i, it := range items {
			it.Res = i
		}
		slices.SortFunc(items, func(a, b *ValItem) int {
			return a.Order - b.Order
		})
		for _, it := range items {
			row2 = append(row2, strconv.Itoa(it.Res))
		}
		log.Info("scores", zap.Strings("r", row))
		rows = append(rows, row)
		rows2 = append(rows2, row2)
		t.curMs += t.runMSecs
	}
	err = t.dumpConfig()
	if err != nil {
		return err
	}
	csvPath := filepath.Join(t.outDir, "pickerScores.csv")
	err = fsx.WriteCsvFile(csvPath, rows, false)
	if err != nil {
		return err
	}
	csvPath = filepath.Join(t.outDir, "pickerRanks.csv")
	err = fsx.WriteCsvFile(csvPath, rows2, false)
	if err != nil {
		return err
	}
	log.Info("Test Pickers finished", zap.String("at", t.outDir))
	return nil
}

// runWithCleanup scopes a backtest run to its factory-owned cleanup function.
// Keeping cleanup in one helper makes every error path release the isolated
// runtime before the caller advances to the next window.
func runWithCleanup(cleanup func(), run func() *errs.Error) *errs.Error {
	if cleanup != nil {
		defer cleanup()
	}
	if run == nil {
		return errs.NewMsg(errs.CodeRunTime, "backtest run function is required")
	}
	return run()
}

func btOptHash(args *Options, snapshot *config.Spec) string {
	raws := []string{
		args.Sampler,
		args.RunPeriod,
		args.ReviewPeriod,
		strconv.FormatBool(args.EachPairs),
		strconv.Itoa(args.Rounds),
	}
	var ymlData []byte
	var err *errs.Error
	if snapshot != nil {
		ymlData, err = snapshot.View().Desensitize().DumpYaml()
	}
	if ymlData != nil {
		raws = append(raws, string(ymlData))
	} else {
		log.Warn("dump config yaml fail", zap.Error(err))
	}
	if snapshot != nil && snapshot.View() != nil {
		for _, p := range snapshot.View().TimeSeriesPolicies() {
			raws = append(raws, p.Key())
		}
	}
	res := textx.MD5([]byte(strings.Join(raws, "")))
	return res[:10]
}

func pickFromExists(path string, picker, pairPicker string, sources []*config.RunPolicyConfig) (string, *errs.Error) {
	found, err_ := fsx.GetFilesWithPrefix(path)
	if err_ != nil {
		return "", errs.New(errs.CodeIOReadFail, err_)
	}
	// Only logs with their structured trials count as a cache; a log without them is optimized again.
	paths := make([]string, 0, len(found))
	for _, item := range found {
		if strings.HasSuffix(item, TrialFileSuffix) {
			continue
		}
		if _, statErr := os.Stat(item + TrialFileSuffix); statErr != nil {
			return "", nil
		}
		paths = append(paths, item)
	}
	if len(paths) == 0 {
		return "", nil
	}
	return collectOptLogWithHints(paths, 0, picker, pairPicker, sources, indexedLogSourceHints(path, paths, sources))
}

/*
applyOptPolicies
Update strategy group parameters using EMA to avoid significant differences in parameters before and after rolling backtesting
使用EMA更新策略组参数，避免滚动回测前后参数差异较大
*/
func applyOptPolicies(olds, pols []*config.RunPolicyConfig, alpha float64) []*config.RunPolicyConfig {
	if alpha >= 1 {
		return clonePolicies(pols)
	}
	var data = make(map[string]*config.RunPolicyConfig)
	for _, p := range olds {
		data[p.Key()] = p
	}
	var res = make([]*config.RunPolicyConfig, 0, len(pols))
	for _, p := range pols {
		key := p.Key()
		old, _ := data[key]
		if old == nil {
			log.Warn("no match old", zap.String("for", key))
			res = append(res, p)
		} else {
			item := p.Clone()
			for k, v := range item.Params {
				oldV, ok := old.Params[k]
				if ok {
					item.Params[k] = v*alpha + oldV*(1-alpha)
				}
			}
			res = append(res, item)
		}
	}
	return res
}
