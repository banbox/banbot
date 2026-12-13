package entry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/task/sched"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// idleGroupTTL is how long the base runtime of an in-process back-test group stays open after its last run.
const idleGroupTTL = 5 * time.Minute

// InProcessBacktests runs the queued back-tests of a workspace server inside the server process (sched.Executor).
// The runs whose venue sessions, database and data directory agree form a group: the group opens one base
// runtime and one history cache (opt.TrialRunner) and forks it for every run, so research trials and repeated
// back-tests do not re-sync markets or re-read the same bars. Every run owns its fork, its logger and its
// output directory; out.log carries the run's log exactly as the child process would have written it.
//
// Runs this executor cannot serve (factor engines, a task without --out) return sched.ErrNotInProcess before
// they touch anything, so the scheduler runs them as a child process.
type InProcessBacktests struct {
	ctx         context.Context
	cancel      context.CancelFunc
	dataDir     string
	strategyDir string
	logger      *zap.Logger
	idle        time.Duration

	mu     sync.Mutex
	groups map[string]*backtestGroup
}

// NewInProcessBacktests creates the executor of a workspace. logger receives the group-level (not per run) log.
func NewInProcessBacktests(dataDir, strategyDir string, logger *zap.Logger) *InProcessBacktests {
	if logger == nil {
		logger = zap.NewNop()
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &InProcessBacktests{ctx: ctx, cancel: cancel, dataDir: dataDir, strategyDir: strategyDir, logger: logger,
		idle: idleGroupTTL, groups: map[string]*backtestGroup{}}
}

// Close ends every group. Runs still in flight must have been cancelled by their contexts.
func (e *InProcessBacktests) Close() {
	e.cancel()
	e.mu.Lock()
	groups := e.groups
	e.groups = map[string]*backtestGroup{}
	e.mu.Unlock()
	for _, group := range groups {
		group.close()
	}
}

type backtestGroup struct {
	key     string
	session *explicitEntrySession
	runner  *opt.TrialRunner
	refs    int
	timer   *time.Timer
}

func (g *backtestGroup) close() {
	g.runner.Close()
	g.session.close()
}

// backtestBinders are the flags of the `backtest` subcommand; TestInProcessBacktestFlagsMatchCommand keeps them
// equal to newStrategyBacktestCommand.
var backtestBinders = []flagBinder{bindOut, bindTimeRange, bindTimeStart, bindTimeEnd, bindStakeAmount, bindPairs, bindProgress,
	bindSeparate, bindBTStrict, bindOrderLifecycle}

// parseBacktestArgs parses the stored command line of a backtest task like the `backtest` subcommand does.
func parseBacktestArgs(argv []string) (*config.CmdArgs, string, error) {
	var got *config.CmdArgs
	command := newConfigCommandContext("backtest", "", func(_ context.Context, args *config.CmdArgs) error {
		got = args
		return nil
	}, true, backtestBinders...)
	var mode string
	command.Flags().StringVar(&mode, "mode", "", "")
	command.SilenceUsage, command.SilenceErrors = true, true
	command.SetOut(io.Discard)
	command.SetErr(io.Discard)
	command.SetArgs(argv)
	if err := command.Execute(); err != nil {
		return nil, "", err
	}
	return got, mode, nil
}

// Run implements sched.Executor.
func (e *InProcessBacktests) Run(ctx context.Context, task *ormu.Task, progress func(float64)) error {
	args, mode, err := parseBacktestArgs(strings.Split(task.Args, " "))
	if err != nil {
		return err
	}
	if args.DataDir == "" {
		args.DataDir = e.dataDir
	}
	if mode != "" || args.OutPath == "" {
		return sched.ErrNotInProcess
	}
	spec, specErr := loadCommandRunSpec(args)
	if specErr != nil {
		return specErr
	}
	if slices.Contains(spec.Engines(), config.EngineFactor) {
		return sched.ErrNotInProcess
	}
	if err := validateLegacyHistory(spec); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	snapshot, snapErr := spec.ForRuntime()
	if snapErr != nil {
		return snapErr
	}
	// the workspace of the server decides the directories, not the environment of this process
	snapshot = config.NewSpecWithDirs(snapshot.View(), e.dataDir, e.strategyDir, snapshot.Location())
	cfg := snapshot.View()
	outPath := snapshot.ParsePath(args.OutPath)
	logArgs := config.CmdArgs{LogLevel: args.LogLevel, BufferedLog: true, Logfile: filepath.Join(outPath, "out.log")}
	logger, closeLogger, logErr := openLogger(logArgs, snapshot.Location(), false)
	if logErr != nil {
		return logErr
	}
	defer closeLogger()
	group, groupErr := e.acquire(spec, args, snapshot)
	if groupErr != nil {
		return groupErr
	}
	defer e.release(group)
	orderLifecycle := orderLifecycleEnabled(args)
	if args.Separate && len(cfg.TimeSeriesPolicies()) > 1 {
		logger.Info("run backtest separately for policies", zap.Int("num", len(cfg.TimeSeriesPolicies())))
		for i, policy := range cfg.TimeSeriesPolicies() {
			if policy == nil {
				return errs.NewMsg(core.ErrBadConfig, "nil run policy")
			}
			logger.Info("start backtest", zap.Int("id", i+1), zap.String("name", policy.Name))
			policyCfg := cfg.CloneForRun()
			policyCfg.Policies = []*config.RunPolicyConfig{policy.Clone()}
			policySnapshot := config.NewSpecWithDirs(policyCfg, snapshot.DataDir(), snapshot.StrategyDir(), snapshot.Location())
			policyOut := filepath.Join(outPath, fmt.Sprintf("policy_%d", i+1))
			if runErr := e.runOne(ctx, group, policySnapshot, policyOut, orderLifecycle, logger, progress); runErr != nil {
				return runErr
			}
		}
		if configErr := writeDesensitizedBacktestConfig(outPath, cfg); configErr != nil {
			return configErr
		}
		return nil
	}
	if runErr := e.runOne(ctx, group, snapshot, outPath, orderLifecycle, logger, progress); runErr != nil {
		return runErr
	}
	return nil
}

// runOne runs one full back-test on a fork of the group's base runtime. *errs.Error stays in its own variable
// so a nil pointer never becomes a non-nil error.
func (e *InProcessBacktests) runOne(ctx context.Context, group *backtestGroup, snapshot *config.Spec, outDir string, orderLifecycle bool, logger *zap.Logger, progress func(float64)) error {
	b, cleanup, err := group.runner.Backtest(snapshot, opt.BacktestOptions{Mode: opt.ModeFull, OutDir: outDir, Logger: logger})
	if err != nil {
		return err
	}
	defer cleanup()
	b.OrderLifecycle = orderLifecycle
	if progress != nil {
		lastSave := btime.UTCStamp()
		b.PBar.AddTrigger("", func(_ string, rate float64) {
			cur := btime.UTCStamp()
			if cur-lastSave < 200 && rate < 1 {
				return
			}
			lastSave = cur
			progress(rate)
		})
	}
	if runErr := b.RunContext(ctx); runErr != nil {
		return runErr
	}
	return nil
}

// groupKey fingerprints what the runs of a group must share: the synced markets (venue sessions, data
// directory, rule policy) and the database.
func groupKey(snapshot *config.Spec, netDisable bool) string {
	db, err := json.Marshal(snapshot.View().Database)
	if err != nil {
		return fmt.Sprintf("%p", snapshot)
	}
	return symbolsKey(snapshot, core.RunModeBackTest, netDisable) + "|" + string(db)
}

// acquire returns the group of the run, opening it (session, storage, base runtime on first fork) when the run
// is the first of its key.
func (e *InProcessBacktests) acquire(spec *config.Spec, args *config.CmdArgs, snapshot *config.Spec) (*backtestGroup, error) {
	key := groupKey(snapshot, args.NetDisable)
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ctx.Err() != nil {
		return nil, errors.New("in-process backtests are closed")
	}
	group := e.groups[key]
	if group == nil {
		// the session's own log (base runtime start-up) goes to the server's logger, never to a run's out.log
		sessionArgs := *args
		sessionArgs.Logfile, sessionArgs.BufferedLog = "", false
		session, _, err := openExplicitEntrySessionFromSpecContext(e.ctx, &sessionArgs, spec)
		if err != nil {
			return nil, err
		}
		if session.closeLogger != nil {
			session.closeLogger()
			session.closeLogger = nil
		}
		session.logger = e.logger
		group = &backtestGroup{key: key, session: session, runner: session.trialRunner(1)}
		e.groups[key] = group
	}
	group.refs++
	if group.timer != nil {
		group.timer.Stop()
		group.timer = nil
	}
	return group, nil
}

// release drops one run of the group; an idle group closes after the idle time.
func (e *InProcessBacktests) release(group *backtestGroup) {
	e.mu.Lock()
	defer e.mu.Unlock()
	group.refs--
	if group.refs > 0 || e.groups[group.key] != group {
		return
	}
	group.timer = time.AfterFunc(e.idle, func() {
		e.mu.Lock()
		if group.refs > 0 || e.groups[group.key] != group {
			e.mu.Unlock()
			return
		}
		delete(e.groups, group.key)
		e.mu.Unlock()
		group.close()
	})
}

// BacktestExecutorEnv selects the back-test backend of the workspace servers: "subprocess" runs every queued
// back-test as a child process of the executable; anything else (the default) runs them in-process.
const BacktestExecutorEnv = "BANBOT_BACKTEST_EXECUTOR"

// newBacktestExecutor is the scheduler executor of a workspace server and the function that closes it. A nil
// executor keeps the child-process backend.
func newBacktestExecutor(snapshot *config.Spec, logger *zap.Logger) (sched.Executor, func()) {
	if strings.EqualFold(os.Getenv(BacktestExecutorEnv), "subprocess") || snapshot == nil {
		return nil, func() {}
	}
	executor := NewInProcessBacktests(snapshot.DataDir(), snapshot.StrategyDir(), logger)
	return executor, executor.Close
}
