package opt

import (
	"errors"
	"fmt"

	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/defs"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/opt/search"
	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banbot/pkg/textx"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// optSettings are the process-level controls of an optimize run, resolved once from the command arguments.
type optSettings struct {
	workbench *WorkbenchOptions // Web workbench task; nil for plain CLI runs
	seed      int64             // seed of the samplers
}

func newOptSettings(args *Options) (optSettings, *errs.Error) {
	workbench, err := ParseWorkbenchSpec(args.WorkbenchSpec)
	if err != nil {
		return optSettings{}, err
	}
	return optSettings{workbench: workbench, seed: args.SamplerSeed}, nil
}

// optRun is one optimize run: its settings and the trial slots every policy group shares. Trials of all groups are
// evaluated by goroutines that take one slot each, so at most Parallel back-tests run at the same time.
type optRun struct {
	args     *Options
	set      optSettings
	snapshot *config.Spec
	runner   *TrialRunner
	slots    chan struct{}
	// eval evaluates policies as one trial; nil runs a back-test on the runner (runBTOnce). Tests replace it.
	eval func(snapshot *config.Spec, policies []*config.RunPolicyConfig) (*BackTest, float64, *errs.Error)
}

func newOptRun(args *Options, set optSettings, snapshot *config.Spec, runner *TrialRunner) *optRun {
	return &optRun{args: args, set: set, snapshot: snapshot, runner: runner, slots: make(chan struct{}, runner.Parallel())}
}

func RunOptimize(args *Options, snapshot *config.Spec, runner *TrialRunner) *errs.Error {
	if args.Out == "" {
		log.Warn("-out is required")
		return nil
	}
	if snapshot == nil || snapshot.View() == nil || runner == nil {
		return errs.NewMsg(errs.CodeParamInvalid, "optimization requires a runtime snapshot and trial runner")
	}
	set, err := newOptSettings(args)
	if err != nil {
		return err
	}
	cfgStr, err := runOptimize(args, set, snapshot, runner, 0)
	if err != nil {
		return err
	}
	fmt.Print(cfgStr)
	return nil
}

func runOptimize(args *Options, set optSettings, snapshot *config.Spec, runner *TrialRunner, minScore float64) (string, *errs.Error) {
	var err *errs.Error
	if args == nil || snapshot == nil || snapshot.View() == nil || snapshot.View().TimeRange == nil || runner == nil {
		return "", errs.NewMsg(errs.CodeParamInvalid, "optimization requires a runtime snapshot and trial runner")
	}
	cfg := snapshot.View()
	// 列举所有标的
	allPairs := slices.Clone(cfg.Pairs)
	if len(allPairs) == 0 {
		return "", errs.NewMsg(errs.CodeParamInvalid, "optimization snapshot requires pairs")
	}
	if _, err = runner.Prepare(snapshot); err != nil {
		return "", err
	}
	run := newOptRun(args, set, snapshot, runner)
	var logOuts []string
	var sourceHints map[string]*config.RunPolicyConfig
	groups := clonePolicies(cfg.TimeSeriesPolicies())
	inFlight := min(max(args.Concur, 1), len(groups))
	if inFlight <= 1 {
		logOuts = append(logOuts, args.Out)
		tl, err_ := createOptLog(args.Out)
		if err_ != nil {
			return "", errs.New(errs.CodeIOWriteFail, err_)
		}
		for _, gp := range groups {
			// Bayesian optimization is carried out separately for each strategy, long and short, to find the best parameters
			// 针对每个策略、多空单独进行贝叶斯优化，寻找最佳参数
			err = run.optAndPrint(gp.Clone(), allPairs, tl)
			if err != nil {
				tl.Close()
				return "", err
			}
		}
		tl.Close()
		sortOptLogs(args.Out)
		if len(groups) == 1 {
			sourceHints = map[string]*config.RunPolicyConfig{args.Out: groups[0]}
		}
	} else {
		// The policy groups run at the same time, each with its own log; their trials share the run's slots.
		log.Warn("running optimize", zap.Int("num", len(groups)), zap.Int("rounds", args.Rounds))
		logOuts = optimizeLogPaths(args.Out, len(groups))
		sourceHints = mapLogSources(logOuts, groups)
		err = colls.ParallelRun(groups, inFlight, func(i int, pol *config.RunPolicyConfig) *errs.Error {
			tl, err_ := createOptLog(logOuts[i])
			if err_ != nil {
				return errs.New(errs.CodeIOWriteFail, err_)
			}
			err := run.optAndPrint(pol.Clone(), allPairs, tl)
			tl.Close()
			if err != nil {
				return err
			}
			sortOptLogs(logOuts[i])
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
func (o *optRun) optAndPrint(pol *config.RunPolicyConfig, allPairs []string, file *optLog) *errs.Error {
	args := o.args
	file.batch++
	file.source = policySourceKey(pol)
	file.WriteString(fmt.Sprintf("# run hyper optimize: %v, rounds: %v\n", args.Sampler, args.Rounds))
	timeRange := o.snapshot.View().TimeRange
	location := o.snapshot.Location()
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
			item, err := o.optForGroup(pol, file)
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
		item, err := o.optForGroup(pol, file)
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
func (o *optRun) optForGroup(pol *config.RunPolicyConfig, flog *optLog) (*GroupScore, *errs.Error) {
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
		orderNum, err := o.optForPol(p, o.snapshot, flog)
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
		bt, loss, err := o.runTrial(o.snapshot, []*config.RunPolicyConfig{long, short})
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
		if err := recordUnionTrial(flog, o.snapshot.View(), unionID, bt.BTResult, detailErr == nil); err != nil {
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
		unionSnapshot := deriveBacktestSnapshotForPolicies(o.snapshot, []*config.RunPolicyConfig{long, short})
		if long.Score > short.Score {
			if _, err := o.optForPol(short, unionSnapshot, flog); err != nil {
				return nil, err
			}
			unionScore = short.Score
		} else {
			if _, err := o.optForPol(long, unionSnapshot, flog); err != nil {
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

// trialJob is one asked trial of a policy: the policy clone that carries its parameters and the id it is stored under.
type trialJob struct {
	trial search.Trial
	id    string
	pol   *config.RunPolicyConfig
}

// trialOutcome is the result of evaluating a trialJob.
type trialOutcome struct {
	bt        *BackTest
	loss      float64
	err       *errs.Error
	detailErr *errs.Error
}

/*
optForPol
Optimize policy tasks and support bayes, tpe, and cames
Before calling this method, you need to set 'config. RunPolicy`
The sampler is driven in batches: ask a batch of trials, evaluate the batch on the run's slots, store the trials and
tell the results in the order they were asked, so a run is deterministic for a given seed and parallelism.
对策略任务执行优化，支持bayes/tpe/cames等
调用此方法前传入当前策略与其运行时快照
*/
func (o *optRun) optForPol(pol *config.RunPolicyConfig, snapshot *config.Spec, flog *optLog) (int, *errs.Error) {
	method, picker, rounds := o.args.Sampler, o.args.Picker, o.args.Rounds
	title := pol.Key()
	// 重置PairParams，避免影响传入参数
	pol.PairParams = make(map[string]map[string]float64)
	pol.Score = -998
	if err := engine.CheckPolicy(pol); err != nil {
		return 0, err
	}
	params := defs.SchemaFromHyper(pol.HyperParams())
	workbench := o.set.workbench
	if workbench == nil && method == "grid" {
		return 0, errs.NewMsg(errs.CodeParamInvalid, "grid requires optimization workbench options")
	}
	var points []map[string]float64
	if workbench != nil {
		space, count, spaceErr := WorkbenchSpace(method, params, workbench.Parameters)
		if spaceErr != nil {
			return 0, errs.New(errs.CodeParamInvalid, spaceErr)
		}
		params = space
		if method == "grid" {
			rounds = count
			points = workbenchGridPoints(workbench.Parameters)
		}
	}
	if len(params) == 0 {
		log.Warn("no hyper params, skip optimize", zap.String("strategy", title))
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
	sampler, samplerErr := search.New(method, search.Spec{Schema: params, Rounds: rounds, Seed: o.set.seed, Points: points})
	if samplerErr != nil {
		return 0, errs.New(errs.CodeParamInvalid, samplerErr)
	}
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
	batch := o.runner.Parallel()
	for {
		asked := sampler.Ask(batch)
		if len(asked) == 0 {
			break
		}
		jobs := make([]trialJob, len(asked))
		for i, trial := range asked {
			data := trial.Params
			if len(fixedParams) != 0 {
				merged := maps.Clone(fixedParams)
				maps.Copy(merged, data)
				data = merged
			}
			trialPol := pol.Clone()
			if trialPol.Params == nil {
				trialPol.Params = make(map[string]float64, len(data))
			}
			maps.Copy(trialPol.Params, data)
			trial.Params = data
			jobs[i] = trialJob{trial: trial, id: textx.RandomStr(idLength), pol: trialPol}
		}
		outcomes := o.evaluate(jobs, snapshot, detailDir)
		results := make([]search.Result, 0, len(jobs))
		for i, job := range jobs {
			oc := outcomes[i]
			if oc.err != nil {
				if writeErr := recordTrial(flog, job.pol, snapshot.View(), job.id, job.trial.Params, nil, false, oc.err); writeErr != nil {
					return 0, writeErr
				}
				if workbench != nil && method == "grid" && oc.err.Code == core.ErrBadConfig {
					results = append(results, search.Result{Number: job.trial.Number, Failed: true})
					continue
				}
				return 0, oc.err
			}
			ints := make(map[string]bool, len(job.trial.Params))
			for k := range job.trial.Params {
				ints[k] = job.pol.IsInt(k)
			}
			info := &OptInfo{Score: -oc.loss, Params: job.trial.Params, Ints: ints, BTResult: oc.bt.BTResult, ID: job.id}
			line := info.ToLine()
			flog.WriteString(line + "\n")
			log.Warn(line)
			if writeErr := recordTrial(flog, job.pol, snapshot.View(), job.id, job.trial.Params, oc.bt.BTResult, oc.detailErr == nil, nil); writeErr != nil {
				return 0, writeErr
			}
			if workbench != nil && oc.detailErr != nil {
				return 0, oc.detailErr
			}
			info.BTResult.DelBigObjects()
			resList = append(resList, info)
			results = append(results, search.Result{Number: job.trial.Number, Loss: oc.loss})
		}
		sampler.Tell(results)
	}
	if stopped, ok := sampler.(interface{ ExplorationErr() error }); ok && stopped.ExplorationErr() != nil {
		log.Warn("bayes early stop", zap.String("error", stopped.ExplorationErr().Error()))
	}
	if workbench != nil && len(resList) == 0 {
		return 0, errs.NewMsg(errs.CodeRunTime, "optimization produced no successful trials for %s", title)
	}
	best := calcBestBy(resList, picker)
	if best.BTResult == nil {
		best.ID = textx.RandomStr(6)
		if err := best.runGetBtResult(o.runner, snapshot, pol); err != nil {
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

// evaluate runs the jobs, each on its own goroutine holding one slot of the run. A single job runs inline.
func (o *optRun) evaluate(jobs []trialJob, snapshot *config.Spec, detailDir string) []trialOutcome {
	outcomes := make([]trialOutcome, len(jobs))
	one := func(i int) {
		defer func() {
			if r := recover(); r != nil {
				outcomes[i] = trialOutcome{err: errs.NewMsg(errs.CodeRunTime, "trial %d panicked: %v", jobs[i].trial.Number, r)}
			}
		}()
		bt, loss, err := o.runTrial(snapshot, []*config.RunPolicyConfig{jobs[i].pol})
		if err != nil {
			outcomes[i] = trialOutcome{err: err}
			return
		}
		outcomes[i] = trialOutcome{bt: bt, loss: loss, detailErr: bt.dumpDetail(filepath.Join(detailDir, jobs[i].id+".json"))}
	}
	if len(jobs) == 1 {
		o.slots <- struct{}{}
		one(0)
		<-o.slots
		return outcomes
	}
	var wg sync.WaitGroup
	for i := range jobs {
		o.slots <- struct{}{}
		wg.Add(1)
		goroutine.Detached("opt.optRun.evaluate", func() {
			defer func() {
				<-o.slots
				wg.Done()
			}()
			one(i)
		})
	}
	wg.Wait()
	return outcomes
}

func (o *optRun) runTrial(snapshot *config.Spec, policies []*config.RunPolicyConfig) (*BackTest, float64, *errs.Error) {
	if o.eval != nil {
		return o.eval(snapshot, policies)
	}
	return runBTOnce(o.runner, snapshot, policies)
}

// runBTOnce evaluates the policies as one trial over the snapshot's time range and pairs.
func runBTOnce(runner *TrialRunner, snapshot *config.Spec, policies []*config.RunPolicyConfig) (*BackTest, float64, *errs.Error) {
	runSnapshot := deriveBacktestSnapshotForPolicies(snapshot, policies)
	if runSnapshot == nil || runner == nil {
		return nil, 0, errs.NewMsg(errs.CodeParamInvalid, "optimization trial requires a runtime snapshot and trial runner")
	}
	bt, cleanup, err := runner.Backtest(runSnapshot, BacktestOptions{Mode: ModeTrial})
	if err != nil {
		return nil, 0, err
	}
	if cleanup != nil {
		defer cleanup()
	}
	if err = bt.RunContext(bt.backtestSeriesContext()); err != nil {
		return nil, 0, err
	}
	var loss = -bt.Score()
	return bt, loss, nil
}
