package opt

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/anyongjin/go-bayesopt"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/colls"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/fsx"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/textx"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/c-bata/goptuna"
	"github.com/c-bata/goptuna/cmaes"
	"github.com/c-bata/goptuna/tpe"
	"go.uber.org/zap"
)

type FuncOptTask func(params map[string]float64) (float64, *errs.Error)

// optSettings are the process-level controls of an optimize run, resolved once from the command arguments.
type optSettings struct {
	workbench    *WorkbenchOptions // Web workbench task; nil for plain CLI runs
	dataPrepared bool              // the parent process already warmed the kline data
	seed         int64             // seed of the goptuna samplers
}

func newOptSettings(args *config.CmdArgs) (optSettings, *errs.Error) {
	workbench, err := ParseWorkbenchSpec(args.WorkbenchSpec)
	if err != nil {
		return optSettings{}, err
	}
	return optSettings{workbench: workbench, dataPrepared: args.OptDataPrepared, seed: args.SamplerSeed}, nil
}

/*
RunBTOverOpt
Backtesting mode based on continuous parameter tuning. Approach the real situation and avoid using future information to adjust parameters for backtesting.
基于持续调参的回测模式。接近实盘情况，避免使用未来信息调参回测。
*/
func RunBTOverOpt(args *config.CmdArgs, snapshot *config.Snapshot, factory BacktestFactory) *errs.Error {
	t, err := newRollBtOpt(args, snapshot, factory)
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
		bt, cleanup, err := t.factory(runSnapshot, false, outDir)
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
			if err := bt.Run(); err != nil {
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

func RunRollBTPicker(args *config.CmdArgs, snapshot *config.Snapshot, factory BacktestFactory) *errs.Error {
	t, err := newRollBtOpt(args, snapshot, factory)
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
			bt, cleanup, err := t.factory(runSnapshot, true, "")
			if err != nil {
				return err
			}
			err = runWithCleanup(cleanup, bt.Run)
			if err != nil {
				return err
			}
			score := bt.Score()
			scores = append(scores, score)
			row = append(row, strconv.FormatFloat(score, 'f', 1, 64))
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

func btOptHash(args *config.CmdArgs, snapshot *config.Snapshot) string {
	raws := []string{
		args.Sampler,
		args.RunPeriod,
		args.ReviewPeriod,
		strconv.FormatBool(args.EachPairs),
		strconv.Itoa(args.OptRounds),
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
		for _, p := range snapshot.View().RunPolicy {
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

func RunOptimize(args *config.CmdArgs, snapshot *config.Snapshot, factory BacktestFactory) *errs.Error {
	if args.OutPath == "" {
		log.Warn("-out is required")
		return nil
	}
	if snapshot == nil || snapshot.View() == nil || factory == nil {
		return errs.NewMsg(errs.CodeParamInvalid, "optimization requires a runtime snapshot and backtest factory")
	}
	set, err := newOptSettings(args)
	if err != nil {
		return err
	}
	cfgStr, err := runOptimize(args, set, snapshot, factory, 0)
	if err != nil {
		return err
	}
	fmt.Print(cfgStr)
	return nil
}

func runOptimize(args *config.CmdArgs, set optSettings, snapshot *config.Snapshot, factory BacktestFactory, minScore float64) (string, *errs.Error) {
	var err *errs.Error
	if args == nil || snapshot == nil || snapshot.View() == nil || snapshot.View().TimeRange == nil || factory == nil {
		return "", errs.NewMsg(errs.CodeParamInvalid, "optimization requires a runtime snapshot and backtest factory")
	}
	cfg := snapshot.View()
	// 列举所有标的
	allPairs := slices.Clone(cfg.Pairs)
	if len(allPairs) == 0 {
		return "", errs.NewMsg(errs.CodeParamInvalid, "optimization snapshot requires pairs")
	}
	if !set.dataPrepared {
		if err = prepareOptimizeData(snapshot, factory); err != nil {
			return "", err
		}
	}
	var logOuts []string
	var sourceHints map[string]*config.RunPolicyConfig
	groups := clonePolicies(cfg.RunPolicy)
	if len(groups) <= 1 || args.Concur <= 1 {
		logOuts = append(logOuts, args.OutPath)
		tl, err_ := createOptLog(args.OutPath)
		if err_ != nil {
			return "", errs.New(errs.CodeIOWriteFail, err_)
		}
		for _, gp := range groups {
			// Bayesian optimization is carried out separately for each strategy, long and short, to find the best parameters
			// 针对每个策略、多空单独进行贝叶斯优化，寻找最佳参数
			err = optAndPrint(gp.Clone(), args, set, snapshot, factory, allPairs, tl)
			if err != nil {
				tl.Close()
				return "", err
			}
		}
		tl.Close()
		sortOptLogs(args.OutPath)
		if len(groups) == 1 {
			sourceHints = map[string]*config.RunPolicyConfig{args.OutPath: groups[0]}
		}
	} else {
		// Multi-process execution to improve speed.
		// 多进程执行，提高速度。
		log.Warn("running optimize", zap.Int("num", len(groups)), zap.Int("rounds", args.OptRounds))
		cmds, cleanup, cmdErr := optimizeChildBaseArgs(args, set)
		if cmdErr != nil {
			return "", cmdErr
		}
		defer cleanup()
		startStr := strconv.FormatInt(cfg.TimeRange.StartMS/1000, 10)
		endStr := strconv.FormatInt(cfg.TimeRange.EndMS/1000, 10)
		logOuts = optimizeLogPaths(args.OutPath, len(groups))
		sourceHints = mapLogSources(logOuts, groups)
		err = colls.ParallelRun(groups, args.Concur, func(i int, pol *config.RunPolicyConfig) *errs.Error {
			core.Sleep(time.Millisecond * time.Duration(1000*rand.Float64()+100*float64(i)))
			iStr := strconv.Itoa(i + 1)
			cfgFile, err_ := os.CreateTemp("", "ban_opt"+iStr)
			if err_ != nil {
				return errs.New(errs.CodeIOWriteFail, err_)
			}
			defer os.Remove(cfgFile.Name())
			cfgData, err_ := marshalOptimizeChildConfig(args, pol, startStr, endStr)
			if err_ != nil {
				cfgFile.Close()
				return errs.New(errs.CodeMarshalFail, err_)
			}
			if _, err_ = cfgFile.Write(cfgData); err_ != nil {
				cfgFile.Close()
				return errs.New(errs.CodeIOWriteFail, err_)
			}
			if err_ = cfgFile.Close(); err_ != nil {
				return errs.New(errs.CodeIOWriteFail, err_)
			}
			outPath := logOuts[i]
			curCmds := optimizeChildArgs(cmds, cfgFile.Name(), outPath)
			log.Warn("running: " + strings.Join(curCmds, " "))
			var out bytes.Buffer
			excPath, err_ := os.Executable()
			if err_ != nil {
				return errs.New(errs.CodeRunTime, err_)
			}
			cmd := exec.Command(excPath, curCmds...)
			cmd.Stdout = &out
			cmd.Stderr = &out
			err_ = cmd.Run()
			fmt.Println(out.String())
			if err_ != nil {
				return errs.New(errs.CodeRunTime, err_)
			}
			return nil
		})
		if err != nil {
			return "", err
		}
	}
	return collectOptLogWithHints(logOuts, minScore, args.Picker, args.PairPicker, groups, sourceHints)
}

// createOptLog creates (truncating) an optimize log and drops the trial rows of an earlier run next to it.
func createOptLog(path string) (*optLog, error) {
	if err := os.Remove(path + TrialFileSuffix); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &optLog{File: file, detail: filepath.Join(filepath.Dir(path), "detail")}, nil
}

type optimizeChildConfig struct {
	TimeStart     string                    `yaml:"time_start"`
	TimeEnd       string                    `yaml:"time_end"`
	StakeAmount   *float64                  `yaml:"stake_amount,omitempty"`
	StakePct      *float64                  `yaml:"stake_pct,omitempty"`
	RunTimeframes []string                  `yaml:"run_timeframes,omitempty,flow"`
	Pairs         []string                  `yaml:"pairs,omitempty,flow"`
	Database      *optimizeChildDatabase    `yaml:"database,omitempty"`
	RunPolicy     []*config.RunPolicyConfig `yaml:"run_policy"`
}

type optimizeChildDatabase struct {
	MaxPoolSize int `yaml:"max_pool_size"`
}

func optimizeLogPaths(outPath string, count int) []string {
	paths := make([]string, count)
	for i := range paths {
		paths[i] = outPath + "." + strconv.Itoa(i+1)
	}
	return paths
}

func mapLogSources(paths []string, sources []*config.RunPolicyConfig) map[string]*config.RunPolicyConfig {
	if len(paths) != len(sources) {
		return nil
	}
	res := make(map[string]*config.RunPolicyConfig, len(paths))
	for i, path := range paths {
		res[path] = sources[i]
	}
	return res
}

func indexedLogSourceHints(basePath string, paths []string, sources []*config.RunPolicyConfig) map[string]*config.RunPolicyConfig {
	if len(paths) == 1 && len(sources) == 1 {
		return mapLogSources(paths, sources)
	}
	if len(paths) != len(sources) {
		return nil
	}
	pathSet := make(map[string]bool, len(paths))
	for _, path := range paths {
		pathSet[path] = true
	}
	expected := optimizeLogPaths(basePath, len(sources))
	for _, path := range expected {
		if !pathSet[path] {
			return nil
		}
	}
	return mapLogSources(expected, sources)
}

func optimizeChildArgs(base []string, configPath, outPath string) []string {
	args := append(slices.Clone(base), "--config", configPath)
	return append(args, "--out", outPath)
}

func marshalOptimizeChildConfig(args *config.CmdArgs, pol *config.RunPolicyConfig, startStr, endStr string) ([]byte, error) {
	cfg := &optimizeChildConfig{
		TimeStart: startStr,
		TimeEnd:   endStr,
		RunPolicy: []*config.RunPolicyConfig{pol},
	}
	if args.StakeAmount > 0 {
		cfg.StakeAmount = &args.StakeAmount
	}
	if args.StakePct > 0 {
		cfg.StakePct = &args.StakePct
	}
	if len(args.TimeFrames) > 0 {
		cfg.RunTimeframes = args.TimeFrames
	}
	if len(args.Pairs) > 0 {
		cfg.Pairs = args.Pairs
	}
	if args.MaxPoolSize > 0 {
		cfg.Database = &optimizeChildDatabase{MaxPoolSize: args.MaxPoolSize}
	}
	return core.MarshalYaml(cfg)
}

// optimizeChildBaseArgs builds the flags every child optimize process receives. The parent has already warmed the
// data (--data-prepared) and hands the workbench settings over as a spec file (--workbench-spec @file); neither
// travels through the environment.
func optimizeChildBaseArgs(args *config.CmdArgs, set optSettings) ([]string, func(), *errs.Error) {
	cmds := []string{"optimize", "--opt-rounds", strconv.Itoa(args.OptRounds), "--sampler", args.Sampler,
		"--sampler-seed", strconv.FormatInt(set.seed, 10), "--data-prepared"}
	if args.EachPairs {
		cmds = append(cmds, "--each-pairs")
	}
	if args.NoDefault {
		cmds = append(cmds, "--no-default")
	}
	if args.BTStrictSet {
		cmds = append(cmds, "--bt-strict="+strconv.FormatBool(args.BTStrict))
	}
	if args.DataDir != "" {
		cmds = append(cmds, "--datadir", args.DataDir)
	}
	for _, path := range args.Configs {
		cmds = append(cmds, "--config", path)
	}
	var temps []string
	cleanup := func() {
		for _, path := range temps {
			_ = os.Remove(path)
		}
	}
	writeTemp := func(pattern string, data []byte) (string, *errs.Error) {
		file, err := os.CreateTemp("", pattern)
		if err != nil {
			return "", errs.New(errs.CodeIOWriteFail, err)
		}
		temps = append(temps, file.Name())
		if _, err = file.Write(data); err != nil {
			file.Close()
			return "", errs.New(errs.CodeIOWriteFail, err)
		}
		if err = file.Close(); err != nil {
			return "", errs.New(errs.CodeIOWriteFail, err)
		}
		return file.Name(), nil
	}
	if args.ConfigData != "" {
		path, err := writeTemp("ban_opt_parent_config", []byte(args.ConfigData))
		if err != nil {
			cleanup()
			return nil, func() {}, err
		}
		cmds = append(cmds, "--config", path)
	}
	if set.workbench != nil {
		raw, err := json.Marshal(set.workbench)
		if err != nil {
			cleanup()
			return nil, func() {}, errs.New(errs.CodeMarshalFail, err)
		}
		path, werr := writeTemp("ban_opt_workbench", raw)
		if werr != nil {
			cleanup()
			return nil, func() {}, werr
		}
		cmds = append(cmds, "--workbench-spec", "@"+path)
	}
	if args.Picker != "" {
		cmds = append(cmds, "--picker", args.Picker)
	}
	return cmds, cleanup, nil
}

func prepareOptimizeData(snapshot *config.Snapshot, factory BacktestFactory) *errs.Error {
	bt, cleanup, err := factory(snapshot.Clone(), true, "")
	if err != nil {
		return err
	}
	if cleanup != nil {
		defer cleanup()
	}
	bt.dp.SetAllowDownload(true)
	bt.dataPrep = true
	return bt.Run()
}

func sortOptLogs(path string) {
	// 重新读取文件并对loss行排序
	content, err_ := os.ReadFile(path)
	if err_ != nil {
		log.Warn("read output file fail", zap.Error(err_))
		return
	}
	reg := regexp.MustCompile(`^loss:\s*(-?\d+\.\d+)`)
	lines := textx.SplitLines(string(content))
	lines = append(lines, "") // 确保末尾是loss行也能触发排序
	var lossLines []*core.StrFloat
	inLossArea := false
	var result = make([]string, 0, len(lines))
	for _, line := range lines {
		if strings.HasPrefix(line, "loss: ") {
			matches := reg.FindStringSubmatch(line)
			if len(matches) > 1 {
				lossVal, err_ := strconv.ParseFloat(matches[1], 64)
				if err_ == nil {
					lossLines = append(lossLines, &core.StrFloat{
						Str: line,
						Val: lossVal,
					})
					if !inLossArea {
						inLossArea = true
					}
					continue
				}
			}
		}
		if inLossArea {
			inLossArea = false
			sort.SliceStable(lossLines, func(i, j int) bool {
				return lossLines[i].Val < lossLines[j].Val
			})
			for _, it := range lossLines {
				result = append(result, it.Str)
			}
			lossLines = nil
		}
		result = append(result, line)
	}
	// 这里不用再次检查inLossArea，因为前面已添加末尾空行
	err_ = os.WriteFile(path, []byte(strings.Join(result, "\n")), 0644)
	if err_ != nil {
		log.Warn("write sorted file fail", zap.Error(err_))
	}
}

/*
optAndPrint optimize for raw policy group;
write one or multiple optimize result to file.
*/
func optAndPrint(pol *config.RunPolicyConfig, args *config.CmdArgs, set optSettings, snapshot *config.Snapshot, factory BacktestFactory, allPairs []string, file *optLog) *errs.Error {
	file.batch++
	file.source = policySourceKey(pol)
	file.WriteString(fmt.Sprintf("# run hyper optimize: %v, rounds: %v\n", args.Sampler, args.OptRounds))
	timeRange := snapshot.View().TimeRange
	location := snapshot.Location()
	startDt := btime.MSToTime(timeRange.StartMS).In(location).Format(core.DefaultDateFmt)
	endDt := btime.MSToTime(timeRange.EndMS).In(location).Format(core.DefaultDateFmt)
	file.WriteString(fmt.Sprintf("# date range: %v - %v\n", startDt, endDt))
	file.WriteString(optSourceLine(pol) + "\n")
	var res []*GroupScore
	if args.EachPairs {
		pairs := pol.Pairs
		if len(pairs) == 0 {
			pairs = allPairs
		}
		res = make([]*GroupScore, 0, len(pairs))
		for _, p := range pairs {
			pol.Pairs = []string{p}
			item, err := optForGroup(pol, set, snapshot, factory, args.Sampler, args.Picker, args.OptRounds, file)
			if err != nil {
				return err
			}
			if item != nil {
				res = append(res, item)
			}
		}
		sort.Slice(res, func(i, j int) bool {
			return res[i].Score > res[j].Score
		})
	} else {
		item, err := optForGroup(pol, set, snapshot, factory, args.Sampler, args.Picker, args.OptRounds, file)
		if err != nil {
			return err
		}
		if item != nil {
			res = append(res, item)
		}
	}
	for _, gp := range res {
		if gp.Score <= 0 {
			break
		}
		file.WriteString(fmt.Sprintf("\n  # score: %.2f\n", gp.Score))
		for _, p := range gp.Items {
			file.WriteString(p.ToYaml())
		}
	}
	return nil
}

const optSourcePrefix = "# source_policy: "

func optSourceLine(pol *config.RunPolicyConfig) string {
	return optSourcePrefix + policySourceKey(pol)
}

/*
optForGroup
Optimize the hyperparameters of a policy and automatically search for the best combination of long, short, and both.
对某个策略超参数调优，自动搜索long/short/both的最佳组合。
*/
func optForGroup(pol *config.RunPolicyConfig, set optSettings, snapshot *config.Snapshot, factory BacktestFactory, method, picker string, rounds int, flog *optLog) (*GroupScore, *errs.Error) {
	groups := make([]*config.RunPolicyConfig, 0, 3)
	var long, short, both *config.RunPolicyConfig
	if pol.Dirt == "any" {
		long = pol.Clone()
		long.Dirt = "long"
		short = pol.Clone()
		short.Dirt = "short"
		both = pol.Clone()
		both.Dirt = ""
		groups = append(groups, long, short, both)
	} else {
		groups = append(groups, pol.Clone())
	}
	var bestOdNum = 0
	var bestScore = -999.0
	var bestPols []*config.RunPolicyConfig
	for _, p := range groups {
		orderNum, err := optForPol(p, set, snapshot, factory, method, picker, rounds, flog)
		if err != nil {
			return nil, err
		}
		if p.Score > bestScore {
			bestOdNum = orderNum
			bestScore = p.Score
			bestPols = []*config.RunPolicyConfig{p}
		}
	}
	if len(groups) == 1 {
		return &GroupScore{groups, bestScore}, nil
	}
	// long,short,both分别评估
	minScore := min(long.Score, short.Score)
	maxScore := max(long.Score, short.Score)
	if minScore > 0 && maxScore > 0 {
		// 检查组合的是否优于long/short/both
		flog.WriteString("\n========== union long/short ============\n")
		bt, loss, err := runBTOnce(snapshot, factory, []*config.RunPolicyConfig{long, short})
		if err != nil {
			return nil, err
		}
		line := fmt.Sprintf("loss: %5.2f \t%v\n", loss, bt.BriefLine())
		flog.WriteString(line)
		log.Warn(line)
		flog.seq++
		flog.section = ""
		unionID := textx.RandomStr(6)
		detailErr := bt.dumpDetail(filepath.Join(flog.detail, unionID+".json"))
		if err := recordUnionTrial(flog, snapshot.View(), unionID, bt.BTResult, detailErr == nil); err != nil {
			return nil, err
		}
		curScore := -loss
		odNumRate := float64(bt.OrderNum) / float64(bestOdNum)
		scoreRate := curScore / bestScore
		if scoreRate > 1.25 || scoreRate > 1.1 && odNumRate < 1.5 {
			bestScore = curScore
			bestOdNum = bt.OrderNum
			bestPols = []*config.RunPolicyConfig{long, short}
		}
	}
	if minScore < 0 || maxScore > minScore*5 {
		// The long and short returns are seriously unbalanced, the parameters with high fixed returns remain unchanged, and the parameters with low returns are fine-tuned to find the best score of the combination
		// 多空收益严重不均衡，固定收益高的参数不变，微调收益低的参数，寻找组合最佳分数
		var unionScore float64
		if long.Score > short.Score {
			if _, err := optForPol(short, set, deriveBacktestSnapshotForPolicies(snapshot, []*config.RunPolicyConfig{long, short}), factory, method, picker, rounds, flog); err != nil {
				return nil, err
			}
			unionScore = short.Score
		} else {
			if _, err := optForPol(long, set, deriveBacktestSnapshotForPolicies(snapshot, []*config.RunPolicyConfig{long, short}), factory, method, picker, rounds, flog); err != nil {
				return nil, err
			}
			unionScore = long.Score
		}
		if unionScore > bestScore {
			return &GroupScore{[]*config.RunPolicyConfig{long, short}, unionScore}, nil
		}
	}
	if len(bestPols) > 0 {
		return &GroupScore{bestPols, bestScore}, nil
	}
	return nil, nil
}

type GroupScore struct {
	Items []*config.RunPolicyConfig
	Score float64
}

/*
optForPol
Optimize policy tasks and support bayes, tpe, and cames
Before calling this method, you need to set 'config. RunPolicy`
对策略任务执行优化，支持bayes/tpe/cames等
调用此方法前传入当前策略与其运行时快照
*/
func optForPol(pol *config.RunPolicyConfig, set optSettings, snapshot *config.Snapshot, factory BacktestFactory, method, picker string, rounds int, flog *optLog) (int, *errs.Error) {
	title := pol.Key()
	// 重置PairParams，避免影响传入参数
	pol.PairParams = make(map[string]map[string]float64)
	pol.Score = -998
	if err := strat.CheckPolicy(pol); err != nil {
		return 0, err
	}
	params := pol.HyperParams()
	workbench := set.workbench
	if workbench == nil && method == "grid" {
		return 0, errs.NewMsg(errs.CodeParamInvalid, "grid requires optimization workbench options")
	}
	if workbench != nil {
		space, count, spaceErr := WorkbenchSpace(method, params, workbench.Parameters)
		if spaceErr != nil {
			return 0, errs.New(errs.CodeParamInvalid, spaceErr)
		}
		params = space
		if method == "grid" {
			rounds = count
		}
	}
	if len(params) == 0 {
		log.Warn("no hyper params, skip optimize", zap.String("strat", title))
		return 0, nil
	}
	detailDir := flog.detail
	err_ := fsx.EnsureDir(detailDir, 0755)
	if err_ != nil {
		log.Warn("create detail dir fail", zap.String("path", detailDir), zap.Error(err_))
		return 0, errs.New(core.ErrIOWriteFail, err_)
	}
	flog.seq++
	flog.section = title
	flog.WriteString(fmt.Sprintf("\n============== %s =============\n", title))
	var resList = make([]*OptInfo, 0, rounds)
	idLength := 6
	var fixedParams map[string]float64
	if workbench != nil {
		idLength = 12
		if pol.Params == nil {
			pol.Params = make(map[string]float64)
		}
		if method == "grid" {
			fixedParams = maps.Clone(pol.Params)
		}
	}
	runOptJob := func(data map[string]float64) (float64, *errs.Error) {
		if len(fixedParams) != 0 {
			merged := maps.Clone(fixedParams)
			maps.Copy(merged, data)
			data = merged
		}
		jobId := textx.RandomStr(idLength)
		ints := make(map[string]bool)
		for k, v := range data {
			pol.Params[k] = v
			ints[k] = pol.IsInt(k)
		}
		bt, loss, err := runBTOnce(snapshot, factory, []*config.RunPolicyConfig{pol})
		if err != nil {
			if writeErr := recordTrial(flog, pol, snapshot.View(), jobId, data, nil, false, err); writeErr != nil {
				return 0, writeErr
			}
			if workbench != nil && method == "grid" && err.Code == core.ErrBadConfig {
				return 0, nil
			}
			return 0, err
		}
		o := &OptInfo{Score: -loss, Params: data, Ints: ints, BTResult: bt.BTResult, ID: jobId}
		line := o.ToLine()
		flog.WriteString(line + "\n")
		log.Warn(line)
		detailErr := bt.dumpDetail(filepath.Join(detailDir, jobId+".json"))
		if writeErr := recordTrial(flog, pol, snapshot.View(), jobId, data, bt.BTResult, detailErr == nil, nil); writeErr != nil {
			return 0, writeErr
		}
		if workbench != nil && detailErr != nil {
			return 0, detailErr
		}
		o.BTResult.DelBigObjects()
		resList = append(resList, o)
		return loss, nil
	}
	var err *errs.Error
	if method == "grid" {
		err = runWorkbenchGrid(workbench.Parameters, rounds, runOptJob)
	} else if method == "bayes" {
		err = runBayes(rounds, params, runOptJob)
	} else {
		err = runGOptuna(method, set.seed, rounds, params, runOptJob)
	}
	if err != nil {
		return 0, err
	}
	if workbench != nil && len(resList) == 0 {
		return 0, errs.NewMsg(errs.CodeRunTime, "optimization produced no successful trials for %s", title)
	}
	best := calcBestBy(resList, picker)
	if best.BTResult == nil {
		best.ID = textx.RandomStr(6)
		if err = best.runGetBtResult(snapshot, factory, pol); err != nil {
			return 0, err
		}
		best.dumpDetail(filepath.Join(detailDir, best.ID+".json"))
	}
	line := fmt.Sprintf("[%s] %s", picker, best.ToLine())
	flog.WriteString(line + "\n")
	log.Warn(line)
	pol.Params = best.Params
	pol.Score = best.Score
	return best.OrderNum, nil
}

func runBTOnce(snapshot *config.Snapshot, factory BacktestFactory, policies []*config.RunPolicyConfig) (*BackTest, float64, *errs.Error) {
	runSnapshot := deriveBacktestSnapshotForPolicies(snapshot, policies)
	if runSnapshot == nil || factory == nil {
		return nil, 0, errs.NewMsg(errs.CodeParamInvalid, "optimization trial requires a runtime snapshot and backtest factory")
	}
	bt, cleanup, err := factory(runSnapshot, true, "")
	if err != nil {
		return nil, 0, err
	}
	if cleanup != nil {
		defer cleanup()
	}
	if err = bt.Run(); err != nil {
		return nil, 0, err
	}
	var loss = -bt.Score()
	return bt, loss, nil
}

func runGOptuna(name string, seed int64, rounds int, params []*core.Param, loop FuncOptTask) *errs.Error {
	var sampler goptuna.Sampler
	var options []goptuna.StudyOption
	if name == "random" {
		sampler = goptuna.NewRandomSampler(goptuna.RandomSamplerOptionSeed(seed))
	} else if name == "cmaes" {
		sampler = goptuna.NewRandomSampler(goptuna.RandomSamplerOptionSeed(seed))
		rs := cmaes.NewSampler(cmaes.SamplerOptionSeed(seed))
		options = append(options, goptuna.StudyOptionRelativeSampler(rs))
	} else if name == "ipop-cmaes" {
		sampler = goptuna.NewRandomSampler(goptuna.RandomSamplerOptionSeed(seed))
		rs := cmaes.NewSampler(cmaes.SamplerOptionSeed(seed),
			cmaes.SamplerOptionIPop(2))
		options = append(options, goptuna.StudyOptionRelativeSampler(rs))
	} else if name == "bipop-cmaes" {
		sampler = goptuna.NewRandomSampler(goptuna.RandomSamplerOptionSeed(seed))
		rs := cmaes.NewSampler(cmaes.SamplerOptionSeed(seed),
			cmaes.SamplerOptionBIPop(2))
		options = append(options, goptuna.StudyOptionRelativeSampler(rs))
	} else if name == "tpe" {
		sampler = tpe.NewSampler(tpe.SamplerOptionSeed(seed))
	} else {
		return errs.NewMsg(errs.CodeParamInvalid, "invalid sampler: %s", name)
	}
	options = append(options, goptuna.StudyOptionSampler(sampler))
	study, err_ := goptuna.CreateStudy("optimize", options...)
	if err_ != nil {
		return errs.New(errs.CodeRunTime, err_)
	}
	err_ = study.Optimize(func(trial goptuna.Trial) (float64, error) {
		var data = make(map[string]float64)
		for _, p := range params {
			minVal, maxVal := p.OptSpace()
			var val float64
			var valid bool
			for i := 0; i < 100; i++ {
				val, _ = trial.SuggestFloat(p.Name, minVal, maxVal)
				val, valid = p.ToRegular(val)
				if valid {
					break
				}
			}
			data[p.Name] = val
		}
		score, err := loop(data)
		if err != nil {
			return 0, err
		}
		return score, nil
	}, rounds)
	if err_ != nil {
		return errs.New(errs.CodeRunTime, err_)
	}
	return nil
}

func runBayes(rounds int, params []*core.Param, loop FuncOptTask) *errs.Error {
	bysParams := make([]bayesopt.Param, 0, len(params))
	for _, p := range params {
		minVal, maxVal := p.OptSpace()
		bysParams = append(bysParams, bayesopt.UniformParam{
			Name: p.Name,
			Min:  minVal,
			Max:  maxVal,
		})
	}
	options := []bayesopt.OptimizerOption{
		bayesopt.WithParallel(1),
		bayesopt.WithRounds(rounds),
		bayesopt.WithRandomRounds(rounds / 2),
	}
	opt := bayesopt.New(bysParams, options...)
	var runErr *errs.Error
	_, _, err_ := opt.Optimize(func(m map[bayesopt.Param]float64) float64 {
		if runErr != nil {
			return 0
		}
		var data = make(map[string]float64)
		for k, v := range m {
			data[k.GetName()] = v
		}
		for _, p := range params {
			data[p.Name], _ = p.ToRegular(data[p.Name])
		}
		score, err := loop(data)
		if err != nil {
			// bayesopt objectives cannot return errors, so stop and return it after Optimize unwinds.
			runErr = err
			opt.Stop()
			return 0
		}
		return score
	})
	if runErr != nil {
		return runErr
	}
	if err_ != nil {
		return errs.New(errs.CodeRunTime, err_)
	}
	err_ = opt.ExplorationErr()
	if err_ != nil {
		log.Warn("bayes early stop", zap.String("err", err_.Error()))
	}
	return nil
}

/*
CollectOptLog
Collect and analyze the logs generated by RunOptimize
Sorts all policy tasks in reverse score order of output.
收集分析RunOptimize生成的日志
将所有策略任务按分数倒序排列输出。
*/
func CollectOptLog(args *config.CmdArgs, snapshot *config.Snapshot, factory BacktestFactory) *errs.Error {
	if args.InPath == "" {
		log.Warn("-in is required")
		return nil
	}
	if snapshot == nil || snapshot.View() == nil || factory == nil {
		return errs.NewMsg(errs.CodeParamInvalid, "optimization result collection requires a runtime snapshot and backtest factory")
	}
	info, err_ := os.Stat(args.InPath)
	if err_ != nil {
		return errs.New(errs.CodeIOReadFail, err_)
	}
	if !info.IsDir() {
		sortOptLogs(args.InPath)
		return nil
	}
	paths := make([]string, 0)
	filepath.WalkDir(args.InPath, func(path string, d fs.DirEntry, err error) error {
		if strings.HasSuffix(path, ".log") {
			paths = append(paths, path)
		}
		return nil
	})
	res, err := collectOptLogWithRuntime(paths, 0, args.Picker, args.PairPicker,
		clonePolicies(snapshot.View().RunPolicy), nil, snapshot, factory)
	if err != nil {
		return err
	}
	fmt.Print(res)
	return nil
}

func collectOptLog(paths []string, minScore float64, picker, pairSel string, sources []*config.RunPolicyConfig) (string, *errs.Error) {
	return collectOptLogWithRuntime(paths, minScore, picker, pairSel, sources, nil, nil, nil)
}

func collectOptLogWithHints(paths []string, minScore float64, picker, pairSel string, sources []*config.RunPolicyConfig,
	sourceHints map[string]*config.RunPolicyConfig) (string, *errs.Error) {
	return collectOptLogWithRuntime(paths, minScore, picker, pairSel, sources, sourceHints, nil, nil)
}

func collectOptLogWithRuntime(paths []string, minScore float64, picker, pairSel string, sources []*config.RunPolicyConfig,
	sourceHints map[string]*config.RunPolicyConfig, snapshot *config.Snapshot, factory BacktestFactory) (string, *errs.Error) {
	res := make([]*OptGroup, 0)
	detailDir := ""
	for _, path := range paths {
		var name, pair, dirt, tfStr string
		var source *config.RunPolicyConfig
		var runPolicies []*config.RunPolicyConfig
		originSource := sourceHints[path]
		var items []*OptInfo
		var long, short, both, union, longMain, shortMain *OptInfo
		rows, rowsErr := readTrialRows(path)
		if rowsErr != nil {
			return "", rowsErr
		}
		if detailDir == "" {
			detailDir = filepath.Join(filepath.Dir(path), "detail")
			_ = fsx.EnsureDir(detailDir, 0755)
		}
		saveGroup := func() {
			if name == "" {
				return
			}
			var oneSide = long
			if short != nil && (oneSide == nil || short.Score > oneSide.Score) {
				oneSide = short
			}
			var twoSide = both
			if union != nil && (twoSide == nil || union.Score > twoSide.Score) {
				twoSide = union
			}
			sideMain := 0
			if longMain != nil && (twoSide == nil || longMain.Score > twoSide.Score) {
				twoSide = longMain
				sideMain = 1
			}
			if shortMain != nil && (twoSide == nil || shortMain.Score > twoSide.Score) {
				twoSide = shortMain
				sideMain = 2
			}
			var pols []*OptInfo
			var bestScore float64
			var useOne = true
			if twoSide == nil {
				useOne = true
			} else if oneSide == nil {
				useOne = false
			} else {
				scoreRate := twoSide.Score / oneSide.Score
				odNumRate := float64(twoSide.OrderNum) / float64(oneSide.OrderNum)
				if scoreRate > 1.25 || scoreRate > 1.1 && odNumRate < 1.5 {
					useOne = false
				}
			}
			if !useOne {
				bestScore = twoSide.Score
				if twoSide.Dirt == "long" {
					long.Params = twoSide.Params
				} else if twoSide.Dirt == "short" {
					short.Params = twoSide.Params
				}
				if twoSide.Dirt == "" {
					pols = []*OptInfo{twoSide}
				} else if sideMain == 1 {
					pols = []*OptInfo{long, longMain}
				} else if sideMain == 2 {
					pols = []*OptInfo{short, shortMain}
				} else {
					pols = []*OptInfo{long, short}
				}
			} else {
				bestScore = oneSide.Score
				pols = []*OptInfo{oneSide}
			}
			res = append(res, &OptGroup{
				Items:  pols,
				Source: source,
				Score:  bestScore,
				Name:   name,
				Pair:   pair,
				TFStr:  tfStr,
			})
			long, short, both, union, longMain, shortMain = nil, nil, nil, nil, nil, nil
			name, pair, dirt, tfStr = "", "", "", ""
			source = nil
			items = nil
			runPolicies = nil
		}
		// endSection picks the winner among the evaluations of the section that just ended.
		endSection := func(inUnion bool) *errs.Error {
			defer func() { items = nil }()
			best := calcBestBy(items, picker)
			if best == nil {
				return nil
			}
			needRun := best.ID == ""
			if inUnion {
				union = best
				union.Dirt = "union"
				if needRun {
					runPolicies = []*config.RunPolicyConfig{
						long.ToPol(source, 0, name, dirt, tfStr, pair),
						short.ToPol(source, 1, name, dirt, tfStr, pair),
					}
				}
			} else if dirt == "long" {
				best.Dirt = dirt
				if long == nil {
					long = best
					if needRun {
						runPolicies = []*config.RunPolicyConfig{long.ToPol(source, 0, name, dirt, tfStr, pair)}
					}
				} else {
					shortMain = best
					if needRun {
						runPolicies = []*config.RunPolicyConfig{
							short.ToPol(source, 0, name, dirt, tfStr, pair),
							shortMain.ToPol(source, 1, name, dirt, tfStr, pair),
						}
					}
				}
			} else if dirt == "short" {
				best.Dirt = dirt
				if short == nil {
					short = best
					if needRun {
						runPolicies = []*config.RunPolicyConfig{short.ToPol(source, 0, name, dirt, tfStr, pair)}
					}
				} else {
					longMain = best
					if needRun {
						runPolicies = []*config.RunPolicyConfig{
							long.ToPol(source, 0, name, dirt, tfStr, pair),
							longMain.ToPol(source, 1, name, dirt, tfStr, pair),
						}
					}
				}
			} else {
				both = best
				if needRun {
					runPolicies = []*config.RunPolicyConfig{both.ToPol(source, 0, name, dirt, tfStr, pair)}
				}
			}
			if best.ID != "" {
				dumpPath := filepath.Join(detailDir, best.ID+".json")
				btRes, err := ParseBtResult(dumpPath)
				if err != nil {
					log.Warn("parse BtResult fail", zap.String("err", err.Short()))
					needRun = true
				} else {
					best.BTResult = btRes
				}
			}
			if needRun && (best.BTResult == nil || len(best.PairGrps) == 0) {
				best.ID = textx.RandomStr(6)
				if len(runPolicies) == 0 {
					return errs.NewMsg(errs.CodeRunTime, "missing policy for optimize detail replay")
				}
				if err := best.runGetBtResult(snapshot, factory, runPolicies[len(runPolicies)-1]); err != nil {
					return err
				}
				best.dumpDetail(filepath.Join(detailDir, best.ID+".json"))
			}
			return nil
		}
		// A section is a run of rows sharing batch and seq; batches mark the source run policy they optimized.
		batch, seq, phase := -1, -1, ""
		for _, row := range rows {
			if row.Status == "failed" {
				continue
			}
			if row.Batch != batch || row.Seq != seq {
				if seq >= 0 {
					if err := endSection(phase == "union"); err != nil {
						return "", err
					}
				}
				if row.Batch != batch {
					saveGroup()
					if err := resolveOptSource(row.Source, path, sourceHints, sources, &originSource); err != nil {
						return "", err
					}
				}
				batch, seq, phase = row.Batch, row.Seq, row.Phase
				if phase != "union" {
					n, d, t, p := parseSectionTitle(row.Section)
					if p != pair || n != name || t != tfStr {
						saveGroup()
					}
					name, dirt, tfStr, pair = n, d, t, p
					var err *errs.Error
					if source, err = matchOptSection(originSource, sources, row.Section, n, d, t, p); err != nil {
						return "", err
					}
				}
			}
			items = append(items, trialToOptInfo(&row))
		}
		if seq >= 0 {
			if err := endSection(phase == "union"); err != nil {
				return "", err
			}
		}
		saveGroup()
	}
	sort.Slice(res, func(i, j int) bool {
		return res[i].Score > res[j].Score
	})
	var b strings.Builder
	b.WriteString("run_policy:\n")
	for _, gp := range res {
		if gp.Score < minScore {
			break
		}
		b.WriteString(fmt.Sprintf("\n  # score: %.2f\n", gp.Score))
		for i, p := range gp.Items {
			pairStr := gp.Pair
			if pairSel != "" {
				pairs := selectPairs(p.BTResult, pairSel)
				if len(pairs) > 0 {
					pairStr = strings.Join(pairs, "|")
				}
			}
			b.WriteString(p.ToPol(gp.Source, i, gp.Name, "", gp.TFStr, pairStr).ToYaml())
		}
	}
	return b.String(), nil
}

// resolveOptSource finds the source run policy of an optimize batch from its marker key: the hinted policy of the
// log when there is one, otherwise the unique source whose key matches. Rows without a key keep the current source.
func resolveOptSource(key, path string, hints map[string]*config.RunPolicyConfig, sources []*config.RunPolicyConfig,
	origin **config.RunPolicyConfig) *errs.Error {
	if key == "" {
		return nil
	}
	if hinted := hints[path]; hinted != nil {
		if policySourceKey(hinted) != key {
			return errs.NewMsg(errs.CodeRunTime, "source run policy marker mismatch in %s", path)
		}
		*origin = hinted
		return nil
	}
	found, ambiguous := findSourcePolicyByKey(sources, key)
	if ambiguous {
		return errs.NewMsg(errs.CodeRunTime, "multiple source run policies match marker %s", key)
	}
	if found == nil && len(sources) > 0 {
		return errs.NewMsg(errs.CodeRunTime, "no source run policy matches marker %s", key)
	}
	*origin = found
	return nil
}

// matchOptSection returns the source run policy a section belongs to.
func matchOptSection(origin *config.RunPolicyConfig, sources []*config.RunPolicyConfig, title, name, dirt, tfStr, pair string) (*config.RunPolicyConfig, *errs.Error) {
	if origin != nil {
		if !sourcePolicyMatchesSection(origin, name, dirt, tfStr, pair) {
			return nil, errs.NewMsg(errs.CodeRunTime, "source run policy does not match optimize section %s", title)
		}
		return origin, nil
	}
	found, ambiguous := findSourcePolicy(sources, name, dirt, tfStr, pair)
	if ambiguous {
		return nil, errs.NewMsg(errs.CodeRunTime, "multiple source run policies match optimize section %s", title)
	}
	if found == nil && len(sources) > 0 {
		return nil, errs.NewMsg(errs.CodeRunTime, "no source run policy matches optimize section %s", title)
	}
	return found, nil
}

// trialToOptInfo rebuilds an optimization result from its structured trial row.
func trialToOptInfo(row *WorkbenchTrial) *OptInfo {
	res := &OptInfo{ID: row.ID, Score: math.Inf(-1), Params: maps.Clone(row.Params), Ints: make(map[string]bool), BTResult: &BTResult{}}
	if res.Params == nil {
		res.Params = make(map[string]float64)
	}
	if row.Score != nil {
		res.Score = *row.Score
	}
	if m := row.Metrics; m != nil {
		res.OrderNum = m.Orders
		res.UlcerIndex, res.UlcerPerformanceIndex = m.Ulcer, m.UPI
		if m.Return != nil {
			res.TotProfitPct = *m.Return
		}
		if m.Drawdown != nil {
			res.ShowDrawDownPct = *m.Drawdown
		}
		if m.Sharpe != nil {
			res.SharpeRatio = *m.Sharpe
		}
	}
	return res
}

func findSourcePolicy(sources []*config.RunPolicyConfig, name, dirt, tfStr, pairStr string) (*config.RunPolicyConfig, bool) {
	var matches []*config.RunPolicyConfig
	for _, pol := range sources {
		if sourcePolicyMatchesSection(pol, name, dirt, tfStr, pairStr) {
			matches = append(matches, pol)
		}
	}
	if len(matches) > 1 {
		return nil, true
	}
	if len(matches) == 1 {
		return matches[0], false
	}
	return nil, false
}

func sourcePolicyMatchesSection(pol *config.RunPolicyConfig, name, dirt, tfStr, pairStr string) bool {
	polDirt := strings.TrimSpace(pol.Dirt)
	if pol.Name != name || strings.Join(pol.RunTimeframes, "|") != tfStr || polDirt != "any" && polDirt != dirt {
		return false
	}
	if len(pol.Pairs) == 0 || pairStr == "" || strings.Join(pol.Pairs, "|") == pairStr {
		return true
	}
	pairMap := make(map[string]bool, len(pol.Pairs))
	for _, pair := range pol.Pairs {
		pairMap[pair] = true
	}
	for _, pair := range strings.Split(pairStr, "|") {
		if !pairMap[pair] {
			return false
		}
	}
	return true
}

func policySourceKey(pol *config.RunPolicyConfig) string {
	return textx.MD5([]byte(pol.ToYaml()))
}

func findSourcePolicyByKey(sources []*config.RunPolicyConfig, key string) (*config.RunPolicyConfig, bool) {
	var match *config.RunPolicyConfig
	for _, pol := range sources {
		if policySourceKey(pol) != key {
			continue
		}
		if match != nil {
			return nil, true
		}
		match = pol
	}
	return match, false
}

/*
Parse the header and return: policy name, direction, tfStr, pairStr
解析标题，返回：策略名，方向，tfStr，pairStr
*/
func parseSectionTitle(title string) (string, string, string, string) {
	arr := strings.SplitN(title, "/", 3)
	name, dirt := parsePolID(arr[0])
	return name, dirt, arr[1], arr[2]
}

func parsePolID(id string) (string, string) {
	arr := strings.Split(id, ":")
	last := arr[len(arr)-1]
	var name, dirt string
	name = strings.Join(arr[:len(arr)-1], ":")
	if last == "l" {
		dirt = "long"
	} else if last == "s" {
		dirt = "short"
	} else {
		name = strings.Join(arr, ":")
	}
	return name, dirt
}
