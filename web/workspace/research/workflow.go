package research

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/banbox/banbot/core"
	bresearch "github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/workspace/fail"
)

// RunArgs names the research run directory a tool works on.
type RunArgs struct {
	RunDir string `json:"run_dir" validate:"required" jsonschema:"Research run directory. Use an absolute path or a path relative to the server working directory."`
}

// InitArgs creates a run.
type InitArgs struct {
	RunArgs
	SourceName string              `json:"source_name" validate:"required" jsonschema:"Original strategy filename"`
	Source     string              `json:"source" validate:"required" jsonschema:"Original strategy source text to freeze"`
	Config     string              `json:"config" validate:"required" jsonschema:"Self-contained local research YAML"`
	Markets    map[string]any      `json:"markets" validate:"required" jsonschema:"Banbot market snapshot object"`
	Preset     string              `json:"preset,omitempty" jsonschema:"Protocol preset: default, smoke, or light"`
	Protocol   *bresearch.Protocol `json:"protocol,omitempty" jsonschema:"Optional complete custom protocol object"`
}

// StageArgs records a stage transition or narrative.
type StageArgs struct {
	RunArgs
	Stage   string  `json:"stage" validate:"required,oneof=conversion compile backtest optimize report" jsonschema:"conversion, compile, backtest, optimize, or report"`
	Action  string  `json:"action" validate:"required,oneof=start done failed blocked reopen save_text" jsonschema:"start, done, failed, blocked, reopen, or save_text"`
	Note    string  `json:"note,omitempty" jsonschema:"Reason for failed, blocked, or reopen. Blocked reasons start with B1 through B5."`
	Content *string `json:"content,omitempty" jsonschema:"Stage narrative for save_text"`
}

// Validate requires the narrative of save_text.
func (a *StageArgs) Validate() error {
	if a.Action == "save_text" && a.Content == nil {
		return fail.Invalid("content", "stage text is required")
	}
	return nil
}

// SetProtocolArgs replaces the protocol of a run.
type SetProtocolArgs struct {
	RunArgs
	Preset   string              `json:"preset,omitempty" jsonschema:"Name of a replacement preset"`
	Protocol *bresearch.Protocol `json:"protocol,omitempty" jsonschema:"Complete replacement protocol object"`
	Reason   string              `json:"reason" validate:"required" jsonschema:"Reason recorded in protocol history"`
}

// PlanArgs appends trial rows.
type PlanArgs struct {
	RunArgs
	Plan bresearch.MatrixPlan `json:"plan" jsonschema:"Experiment and matrix rows or a withdrawal of an unsubmitted row"`
}

// RevalidationArgs saves a frozen window plan or advances one trial of it.
type RevalidationArgs struct {
	RunArgs
	Plan *bresearch.RevalidationPlan `json:"plan,omitempty" jsonschema:"Save a plan. Omit to submit or poll one frozen revalidation trial."`
}

// AuditArgs selects the trial to audit.
type AuditArgs struct {
	RunArgs
	Primary  string `json:"primary_trial" validate:"required" jsonschema:"Completed primary holdout or, without holdout, main completed training trial"`
	Fidelity string `json:"fidelity" validate:"required,oneof=faithful adapted" jsonschema:"faithful or adapted"`
	Offline  bool   `json:"offline,omitempty" jsonschema:"Use saved evidence and skip independent K-line queries"`
}

// SummaryArgs selects the summary kind.
type SummaryArgs struct {
	RunArgs
	Registered bool `json:"registered,omitempty" jsonschema:"Return the run's registered metrics and rating instead of screening trials"`
}

// Workflow drives research runs: the runs the Space admits, the backtests they submit and the bars an
// online audit queries.
type Workflow struct {
	Space
	Backend bresearch.BacktestBackend
	Bars    bresearch.BarSource
}

// Init freezes the inputs of a new run.
func (w Workflow) Init(a InitArgs) (map[string]string, error) {
	protocol, err := SelectProtocol(a.Preset, a.Protocol)
	if err != nil {
		return nil, err
	}
	return w.InitRun(a.RunDir, a.SourceName, a.Source, a.Config, a.Markets, protocol)
}

// Stage records a transition or saves the narrative of a stage.
func (w Workflow) Stage(ctx context.Context, run *bresearch.Run, a StageArgs) (any, error) {
	if a.Action == "save_text" {
		return map[string]string{"stage": a.Stage}, run.SaveStageText(ctx, a.Stage, *a.Content)
	}
	return run.Stage(ctx, a.Stage, a.Action, a.Note)
}

// SetProtocol replaces the protocol of the run.
func (w Workflow) SetProtocol(ctx context.Context, run *bresearch.Run, a SetProtocolArgs) (bresearch.ProtocolState, error) {
	p, err := SelectProtocol(a.Preset, a.Protocol)
	if err != nil {
		return bresearch.ProtocolState{}, err
	}
	return run.SetProtocol(ctx, *p, a.Reason)
}

// Summary reads the screening or the registered metrics.
func (w Workflow) Summary(run *bresearch.Run, a SummaryArgs) (any, error) {
	if a.Registered {
		return run.RegisteredMetrics()
	}
	return run.ScreenSummary()
}

// Advance submits or polls one matrix trial of a run whose workspace this server serves.
func (w Workflow) Advance(ctx context.Context, run *bresearch.Run, dir string, frozen bool) (bresearch.Progress, error) {
	if err := w.CheckWorkspace(dir); err != nil {
		return bresearch.Progress{}, err
	}
	if err := run.WorkspaceBinaryMatches(); err != nil {
		return bresearch.Progress{}, fail.Failed("binary", "run_dir", fail.Bounded(err.Error()))
	}
	return run.Advance(ctx, w.Backend, frozen)
}

// Revalidate saves a frozen window plan, or advances one trial of the saved plan.
func (w Workflow) Revalidate(ctx context.Context, run *bresearch.Run, dir string, a RevalidationArgs) (any, error) {
	if a.Plan != nil {
		return a.Plan, run.SetRevalidation(ctx, *a.Plan)
	}
	return w.Advance(ctx, run, dir, true)
}

// Audit recomputes the audit evidence; an online audit queries K-lines of the served workspace.
func (w Workflow) Audit(ctx context.Context, run *bresearch.Run, dir string, a AuditArgs) (bresearch.CheckResult, error) {
	var source bresearch.BarSource
	if !a.Offline {
		if err := w.CheckWorkspace(dir); err != nil {
			return bresearch.CheckResult{}, err
		}
		source = w.Bars
	}
	result, err := run.AuditRun(ctx, a.Primary, a.Fidelity, source)
	if source != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
		return result, fmt.Errorf("online audit interrupted: %w. Audits with many fills may take longer. Repeat the same call to recompute", err)
	}
	return result, err
}

// Backtests adapts the server's backtest tasks to the backend a research run submits to.
type Backtests struct {
	PreflightFn func(ctx context.Context, input bresearch.BacktestInput) (checked bool, warnings int, report any, err error)
	SubmitFn    func(ctx context.Context, input bresearch.BacktestInput, key string) (int64, error)
	TaskFn      func(ctx context.Context, id int64) (any, error)
	SummaryFn   func(ctx context.Context, id int64) (detail any, source string, err error)
}

// Preflight checks the inputs; a frozen revalidation also requires checked coverage without warnings.
func (b Backtests) Preflight(ctx context.Context, input bresearch.BacktestInput, frozen bool) (json.RawMessage, error) {
	checked, warnings, report, err := b.PreflightFn(ctx, input)
	if err != nil {
		return nil, err
	}
	if frozen && (!checked || warnings > 0) {
		return nil, fmt.Errorf("frozen revalidation requires checked coverage without warnings")
	}
	return json.Marshal(map[string]any{"data": report})
}

// Submit queues a backtest for the idempotency key.
func (b Backtests) Submit(ctx context.Context, input bresearch.BacktestInput, key string) (int64, error) {
	return b.SubmitFn(ctx, input, key)
}

// Task reads the state of a submitted backtest.
func (b Backtests) Task(ctx context.Context, id int64) (bresearch.BacktestTask, error) {
	view, err := b.TaskFn(ctx, id)
	var task bresearch.BacktestTask
	if err != nil {
		return task, err
	}
	raw, err := json.Marshal(view)
	if err != nil {
		return task, err
	}
	err = json.Unmarshal(raw, &task)
	return task, err
}

// Summary reads the time-series detail of a finished backtest.
func (b Backtests) Summary(ctx context.Context, id int64) (json.RawMessage, error) {
	detail, source, err := b.SummaryFn(ctx, id)
	if err != nil {
		return nil, err
	}
	if source != "detail.json" || detail == nil {
		return nil, fmt.Errorf("research evidence requires time-series detail.json")
	}
	return json.Marshal(map[string]any{
		"data":   map[string]any{"detail": detail},
		"source": map[string]any{"task_id": id, "version": core.Version},
	})
}
