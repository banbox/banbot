package deploy

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/banbox/banbot/web/workspace/research"
	"github.com/gofiber/fiber/v2"
)

// PreviewIn describes the paper deployment to build and check.
type PreviewIn struct {
	Source   string            `json:"source" validate:"required,oneof=strategy backtest trial" jsonschema:"strategy, backtest or trial"`
	Strategy string            `json:"strategy,omitempty" validate:"max=128" jsonschema:"For strategy: registered strategy name"`
	Revision string            `json:"revision,omitempty" validate:"max=128" jsonschema:"For strategy: revision from get_deploy_options"`
	TaskID   int64             `json:"task_id,omitempty" validate:"gte=0" jsonschema:"For backtest or trial: research task ID"`
	Trial    string            `json:"trial,omitempty" jsonschema:"For trial: trial ID of the optimization task"`
	Account  string            `json:"account" validate:"required" jsonschema:"A paper account from get_deploy_options"`
	Accounts map[string]string `json:"accounts,omitempty" jsonschema:"Optional paper account per market label for a multi-market deployment (markets of one venue share one account); markets not named use account"`
	Port     int               `json:"port" validate:"gte=1024,lte=65535" jsonschema:"Local port, 1024 to 65535"`
}

func (in *PreviewIn) Validate() error {
	switch {
	case !AccountName.MatchString(in.Account):
		return op.Invalid("account", "expected a paper account name")
	case slices.ContainsFunc(slices.Collect(maps.Keys(in.Accounts)), func(label string) bool { return label == "" }) ||
		slices.ContainsFunc(slices.Collect(maps.Values(in.Accounts)), func(name string) bool { return !AccountName.MatchString(name) }):
		return op.Invalid("accounts", "expected a paper account name per market label")
	case in.Source != "strategy" && in.TaskID <= 0:
		return op.Invalid("task_id", "provide the strategy, or a task_id (and trial for source=trial)")
	}
	return nil
}

// IDIn names a preview (start) or a run (stop, get).
type IDIn struct {
	ID string `json:"id" query:"id" validate:"required" jsonschema:"Preview ID for start, run ID for stop and get"`
}

// RunsOut lists managed runs.
type RunsOut struct {
	Items []Run `json:"items"`
}

// LiveReviewIn asks for the diff that moves a previewed paper deployment to a live account.
type LiveReviewIn struct {
	ID       string            `json:"id" validate:"required" jsonschema:"Paper preview ID"`
	Account  string            `json:"account" validate:"required" jsonschema:"Live account of every market not named in accounts"`
	Accounts map[string]string `json:"accounts,omitempty" jsonschema:"Optional live account per market label"`
	Env      string            `json:"env" validate:"required,oneof=prod test"`
}

func (in *LiveReviewIn) Validate() error {
	if !AccountName.MatchString(in.Account) {
		return op.Invalid("account", "expected a live account name")
	}
	for label, name := range in.Accounts {
		if label == "" || !AccountName.MatchString(name) {
			return op.Invalid("accounts", "expected a live account name per market label")
		}
	}
	return nil
}

// ControlIn is the agent form of starting or stopping a managed run: confirm gate and idempotency key.
type ControlIn struct {
	ID        string `json:"id" validate:"required,min=8,max=64,lowercase,alphanum" jsonschema:"Preview ID for start_deploy, run ID for stop_deploy"`
	Confirm   bool   `json:"confirm,omitempty" jsonschema:"Rejected from MCP clients; only the built-in assistant sets it after the user agreed"`
	ConfirmID string `json:"confirm_id,omitempty" validate:"max=64" jsonschema:"ID of the confirmation the user approved in the Web UI"`
	Key       string `json:"idempotency_key" validate:"required,max=128"`
}

// RunIn names one run of the MCP read tools.
type RunIn struct {
	ID string `json:"id" validate:"required,max=64"`
}

// Require fails unless local paper deployment is enabled (the dev server was started with a password).
func (d *Paper) Require() error {
	if !d.Ready() {
		return &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Reason: "paper deployment needs the local Web server started with a password"}
	}
	return nil
}

// NotFound is the error of an unknown deployment.
func NotFound() error {
	return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "id", Reason: "deployment was not found"}
}

// Run reads one run, or answers NotFound.
func (d *Paper) Run(id string) (Run, error) {
	run, err := d.Runs.Get(id)
	if err != nil {
		return Run{}, NotFound()
	}
	return run, nil
}

// ConfirmStart describes the start of id for the user to approve; nil for a run that already started. An unknown
// or expired id is a conflict.
func (d *Paper) ConfirmStart(id string) (map[string]any, error) {
	if preview, pending := d.Pending(id); pending {
		return map[string]any{"action": "start_deploy", "preview": preview}, nil
	}
	if _, err := d.Runs.Get(id); err != nil {
		return nil, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "conflict", Field: "id", Reason: "preview expired or unknown; run preview_deploy again"}
	}
	return nil, nil
}

// ConfirmStop describes the stop of run id for the user to approve.
func (d *Paper) ConfirmStop(id string) (map[string]any, error) {
	run, err := d.Run(id)
	return map[string]any{"action": "stop_deploy", "run": run.Summary()}, err
}

// Guard is the route middleware of the deployment routes: loopback only, same origin, small JSON bodies.
func (d *Paper) Guard(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	if !d.Ready() {
		return fiber.NewError(fiber.StatusForbidden, "deploy_local_auth_required")
	}
	switch (LocalRequest{Host: string(c.Context().Host()), RemoteLocal: c.Context().RemoteIP().IsLoopback(),
		Origin: c.Get(fiber.HeaderOrigin), Scheme: c.Protocol(), Post: c.Method() == fiber.MethodPost,
		ContentType: c.Get(fiber.HeaderContentType), BodyLen: len(c.Body())}).Allow() {
	case fiber.StatusForbidden:
		return fiber.ErrForbidden
	case fiber.StatusBadRequest:
		return fiber.ErrBadRequest
	}
	return c.Next()
}

// Wire connects the service to the server's data and strategy directories, the paper check of the binary
// that embeds the server and the research sources of the workspace.
func (d *Paper) Wire(base *config.Spec, inspect func(context.Context, *config.Spec, []string) []Check, dataDir, strategyDir func() string,
	research func(context.Context, Request) (*config.Config, error)) {
	d.Base, d.Inspect, d.DataDir, d.StrategyDir, d.Research = base, inspect, dataDir, strategyDir, research
}

// Enable turns the managed deployment on and loads the run history of the data directory; warn reports a
// failed step.
func (d *Paper) Enable(warn func(msg string)) {
	d.Enabled = true
	revision, err := BinaryRevision()
	if err != nil {
		warn("managed deployment binary revision is unavailable")
	}
	d.Runs.Revision = revision
	if err := d.Runs.Load(d.DataDir()); err != nil {
		warn("managed deployment history is unavailable")
	}
}

// SnapshotConfig loads the configuration of a stored research snapshot.
func SnapshotConfig(raw, dataDir string) (*config.Config, error) {
	if len(raw) == 0 || len(raw) > report.SnapshotLimit {
		return nil, fmt.Errorf("invalid source snapshot size")
	}
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, ConfigData: raw, DataDir: dataDir}, false)
	if err != nil {
		return nil, err
	}
	return spec.View(), nil
}

// TrialSnapshot is the research configuration of the successful trial id of an optimization whose stored input
// is input.
func TrialSnapshot(input []byte, trials []opt.WorkbenchTrial, id string) (string, error) {
	index := slices.IndexFunc(trials, func(trial opt.WorkbenchTrial) bool { return trial.ID == id })
	if index < 0 || trials[index].Status != "ok" {
		return "", fmt.Errorf("successful trial is unavailable")
	}
	draft, err := research.TrialDraft(input, trials[index])
	return string(draft), err
}
