// Package optimize holds the workspace rules of hyperparameter optimization tasks that do not depend
// on the web server: validating a request into a launch plan, and reading the trial files the
// optimization process writes below the task directory. Running the process is done by sched.
package optimize

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/defs"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/strat"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
	utils2 "github.com/banbox/banexg/utils"
	"gopkg.in/yaml.v3"
)

// MaxTrials bounds rounds x policy groups x rolling windows of one optimization.
const MaxTrials = 10000

// Samplers lists the supported sampler names.
func Samplers() []string {
	return []string{"bayes", "tpe", "random", "cmaes", "ipop-cmaes", "bipop-cmaes", "grid"}
}

var trialID = regexp.MustCompile(`^[a-zA-Z0-9]{12}$`)

// ValidTrialID reports whether id has the shape of a trial file name.
func ValidTrialID(id string) bool { return trialID.MatchString(id) }

// Request is an optimization submission. Zero Sampler, Picker, Rounds and Concurrency select defaults.
type Request struct {
	Strategy       string                        `json:"strategy,omitempty"`
	Sampler        string                        `json:"sampler,omitempty"`
	Rounds         int                           `json:"rounds,omitempty"`
	Concurrency    int                           `json:"concurrency,omitempty"`
	Picker         string                        `json:"picker,omitempty"`
	ReviewPeriod   string                        `json:"review_period,omitempty"`
	RunPeriod      string                        `json:"run_period,omitempty"`
	Parameters     map[string]opt.TrialParameter `json:"parameters,omitempty"`
	Paths          []string                      `json:"paths,omitempty"`
	Configs        map[string]string             `json:"configs,omitempty"`
	IdempotencyKey string                        `json:"idempotency_key"`
}

// Task is the compact view of an optimization row.
type Task struct {
	ID       int64   `json:"id"`
	Strategy string  `json:"strategy"`
	Status   int64   `json:"status"`
	Progress float64 `json:"progress"`
	Created  int64   `json:"created_ms"`
	Error    string  `json:"error,omitempty"`
}

// Results are the trials and rolling windows an optimization has produced so far.
type Results struct {
	Task    Task                  `json:"task"`
	Trials  []opt.WorkbenchTrial  `json:"trials"`
	Windows []opt.WorkbenchWindow `json:"windows"`
}

// TaskView summarizes a stored optimization row.
func TaskView(task *ormu.Task) Task {
	return Task{ID: task.ID, Strategy: task.Strats, Status: task.Status,
		Progress: task.Progress, Created: task.CreateAt, Error: task.Info}
}

// PrepareLaunch validates req against the effective configuration and returns the launch plan: the
// stored command line, the workbench settings and the expected number of trials. Errors are
// user-facing validation messages.
func PrepareLaunch(req Request, cfg *config.Config) (sched.OptimizeLaunch, error) {
	launch := sched.OptimizeLaunch{Settings: opt.WorkbenchOptions{Parameters: req.Parameters}}
	if req.Sampler == "" {
		req.Sampler = "bayes"
	}
	if req.Picker == "" {
		req.Picker = opt.DefCalcOptBest
	}
	if req.Rounds == 0 {
		req.Rounds = 30
	}
	if req.Concurrency == 0 {
		req.Concurrency = 1
	}
	if !slices.Contains(Samplers(), req.Sampler) || !opt.HasOptPicker(req.Picker) {
		return launch, fmt.Errorf("unsupported sampler or selection objective")
	}
	if req.Rounds < 1 || req.Rounds > 500 || req.Concurrency < 1 || req.Concurrency > 4 {
		return launch, fmt.Errorf("rounds must be 1–500 and concurrency 1–4")
	}
	if cfg.TimeRange.EndMS <= cfg.TimeRange.StartMS {
		return launch, fmt.Errorf("optimization needs an increasing time range")
	}
	groups, maxGroups := 0, 0
	factories := strat.SnapshotStrategyFactories()
	for _, policy := range cfg.TimeSeriesPolicies() {
		if factories[policy.Name] == nil {
			return launch, fmt.Errorf("unknown strategy %q", policy.Name)
		}
		probe := policy.Clone()
		probe.PairParams = nil
		if err := engine.CheckPolicy(probe); err != nil {
			return launch, err
		}
		space := defs.SchemaFromHyper(probe.HyperParams())
		if len(space) == 0 {
			return launch, fmt.Errorf("strategy %q has no hyperparameters", probe.Name)
		}
		_, count, err := opt.WorkbenchSpace(req.Sampler, space, req.Parameters)
		if err != nil {
			return launch, fmt.Errorf("%s: %w", probe.Name, err)
		}
		if req.Sampler == "grid" {
			req.Rounds = count
		}
		groups++
		maxGroups++
		if policy.Dirt == "any" {
			groups += 2
			maxGroups += 3
		}
	}
	windows := int64(1)
	if req.ReviewPeriod != "" || req.RunPeriod != "" {
		review, err := utils2.TFToSecSafe(req.ReviewPeriod)
		run, runErr := utils2.TFToSecSafe(req.RunPeriod)
		span := (cfg.TimeRange.EndMS - cfg.TimeRange.StartMS) / 1000
		if err != nil || runErr != nil || review < 3600 || run < 3600 || int64(review) >= span {
			return launch, fmt.Errorf("rolling optimization requires review and test periods of at least 1h and room for a test window")
		}
		windows = 1 + (span-int64(review)-1)/int64(run)
	}
	if int64(maxGroups)*int64(req.Rounds)*windows > MaxTrials {
		return launch, fmt.Errorf("optimization exceeds %d trials", MaxTrials)
	}
	launch.Expected = groups * req.Rounds * int(windows)
	launch.Args = tasks.OptimizeArgs(req.Rounds, req.Sampler, req.Concurrency, req.Picker, req.ReviewPeriod, req.RunPeriod)
	return launch, nil
}

// ReadResults reads the trials and windows of an optimization task from its directory. Drafts of
// the replay policy are omitted unless includeDrafts. While the task runs, its progress is the
// share of expected trials already written.
func ReadResults(dataDir string, task *ormu.Task, includeDrafts bool) (*Results, error) {
	rootDir, err := sched.OptimizeDir(dataDir, task)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	entries, err := fs.ReadDir(root.FS(), sched.ResultsDir)
	if err != nil {
		return nil, err
	}
	result := &Results{Task: TaskView(task), Trials: []opt.WorkbenchTrial{}, Windows: []opt.WorkbenchWindow{}}
	for _, entry := range entries {
		if entry.Type().IsRegular() && strings.HasSuffix(entry.Name(), opt.TrialFileSuffix) {
			if err := readRows(root, filepath.Join(sched.ResultsDir, entry.Name()), &result.Trials); err != nil {
				return nil, err
			}
		}
	}
	// The union evaluation (long+short together) has no parameters of its own;
	// it feeds collect-opt but is not a selectable trial.
	result.Trials = slices.DeleteFunc(result.Trials, func(t opt.WorkbenchTrial) bool { return t.Phase == "union" })
	if err := readRows(root, filepath.Join(sched.ResultsDir, opt.WindowFile), &result.Windows); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	if task.Status == ormu.BtStatusRunning {
		var launch sched.OptimizeLaunch
		if json.Unmarshal([]byte(task.Args), &launch) == nil && launch.Expected > 0 {
			result.Task.Progress = min(0.99, 0.01+0.98*float64(len(result.Trials))/float64(launch.Expected))
		}
	}
	if !includeDrafts {
		for i := range result.Trials {
			result.Trials[i].ReplayPolicy = ""
			result.Trials[i].ReplayPairs = nil
		}
	}
	return result, nil
}

func readRows[T any](root *os.Root, name string, rows *[]T) error {
	info, err := root.Lstat(name)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("invalid optimization result file: %s", name)
	}
	file, err := root.Open(name)
	if err != nil {
		return err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	scanner.Split(func(data []byte, _ bool) (int, []byte, error) {
		if end := bytes.IndexByte(data, '\n'); end >= 0 {
			return end + 1, data[:end], nil
		}
		return 0, nil, nil // Ignore an incomplete final record while the child writes.
	})
	for scanner.Scan() {
		var row T
		if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
			return fmt.Errorf("read %s: %w", name, err)
		}
		*rows = append(*rows, row)
	}
	return scanner.Err()
}

// ReadDetail returns the stored JSON detail of one trial. A bad trial ID is an ErrInvalid fault and a
// missing or non-regular detail file an ErrNotFound fault.
func ReadDetail(dataDir string, task *ormu.Task, trial string) (json.RawMessage, error) {
	if !ValidTrialID(trial) {
		return nil, &sched.Fault{Kind: sched.ErrInvalid, Msg: "invalid trial id"}
	}
	dir, err := sched.OptimizeDir(dataDir, task)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	path := filepath.Join(sched.ResultsDir, "detail", trial+".json")
	info, err := root.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) || (err == nil && !info.Mode().IsRegular()) {
		return nil, &sched.Fault{Kind: sched.ErrNotFound, Msg: "trial detail is unavailable"}
	}
	if err != nil {
		return nil, err
	}
	data, err := root.ReadFile(path)
	return json.RawMessage(data), err
}

// BuildJob validates req against the loaded spec and returns the job to enqueue: the run_policy
// entries of the requested strategy, their effective YAML and the launch plan. validate checks the
// time-series config the way a backtest submission does. Failures are ErrInvalid faults, or plain
// errors for an unusable effective configuration.
func BuildJob(spec *config.Spec, req Request, validate func(*config.Config) error) (sched.OptimizeJob, error) {
	bad := func(msg string) error { return &sched.Fault{Kind: sched.ErrInvalid, Msg: msg} }
	if len(req.IdempotencyKey) > 128 {
		return sched.OptimizeJob{}, bad("idempotency key exceeds 128 bytes")
	}
	taskPath := ""
	if req.IdempotencyKey != "" {
		taskPath = fmt.Sprintf("key-%x", sha256.Sum256([]byte(req.IdempotencyKey)))
	}
	u := spec.View()
	var indices []int
	for i, policy := range u.Policies {
		if req.Strategy == "" || policy.Name == req.Strategy {
			indices = append(indices, i)
		}
	}
	if len(indices) == 0 {
		return sched.OptimizeJob{}, bad("no configured run_policy entries for this strategy")
	}
	selected := make([]*config.RunPolicyConfig, 0, len(indices))
	for _, i := range indices {
		selected = append(selected, u.Policies[i])
	}
	cfg := u.Clone()
	cfg.Policies = selected
	if cfgErr := cfg.CheckTimeSeriesOnly(); cfgErr != nil {
		return sched.OptimizeJob{}, bad(cfgErr.Short())
	}
	if err := validate(cfg); err != nil {
		return sched.OptimizeJob{}, bad(err.Error())
	}
	if len(cfg.Pairs) == 0 {
		return sched.OptimizeJob{}, bad("optimization requires configured pairs")
	}
	launch, err := PrepareLaunch(req, cfg)
	if err != nil {
		return sched.OptimizeJob{}, bad(err.Error())
	}
	raw, err := spec.EffectiveYAML(false)
	if err != nil {
		return sched.OptimizeJob{}, err
	}
	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil {
		return sched.OptimizeJob{}, err
	}
	policies, ok := fields["run_policy"].([]any)
	if !ok || len(policies) <= indices[len(indices)-1] {
		return sched.OptimizeJob{}, fmt.Errorf("effective run_policy entries are missing")
	}
	filtered := make([]any, 0, len(indices))
	for _, i := range indices {
		filtered = append(filtered, policies[i])
	}
	fields["run_policy"] = filtered
	if raw, err = yaml.Marshal(fields); err != nil {
		return sched.OptimizeJob{}, err
	}
	return sched.OptimizeJob{Config: cfg, TaskPath: taskPath, Raw: raw, Launch: launch}, nil
}
