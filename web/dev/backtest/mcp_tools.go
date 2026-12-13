package backtest

import (
	"context"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/artifact"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/report"
)

func (s *Handlers) RegisterMCPBacktest(r *mcp.Registry) { op.MCP(r, s.backtestToolOps()...) }

// backtestToolOps are the MCP tools that validate, queue and read backtests.
func (s *Handlers) backtestToolOps() []op.Op {
	return []op.Op{
		common.Bind(s, common.McpMeta("backtest_preflight", "Validate editor YAML and inspect local K-line coverage", op.Read),
			func(ctx context.Context, in mcpPreflightIn) (*common.BacktestInspection, error) {
				report, err := s.BacktestPreflightInspection(ctx, &in.PreflightArgs)
				if err != nil {
					if param, ok := config.AsBadParamError(err); ok {
						return nil, common.McpError("preflight", "run_policy.params", param.Error())
					}
					return nil, common.McpError("preflight", "configs", fail.Bounded(err.Error()))
				}
				report.EffectiveConfig = ""
				return report, nil
			}),
		common.Bind(s, common.McpMeta("submit_backtest", "Queue a backtest from inline YAML and return its persistent task ID", op.Run),
			func(ctx context.Context, in mcpBacktestSubmitIn) (map[string]any, error) {
				if len(in.Paths) == 0 {
					in.Paths = artifact.DefaultPaths(in.Configs)
				}
				payload := &RunBacktestArgs{Configs: in.Configs, Paths: in.Paths, Separate: in.Separate}
				submission, err := common.NewMCPSubmission("backtest", in.Key, payload)
				if err != nil {
					return nil, err
				}
				task, err := s.SubmitBacktest(ctx, payload, submission)
				if err != nil {
					return nil, common.McpResearchTaskError(err, "submission", "configs")
				}
				common.SetMCPTaskSource(op.SourceFrom(ctx), task)
				return s.taskViewOut(ctx, task)
			}),
		common.Bind(s, common.McpMeta("get_task", "Read a persistent task status, optionally waiting for progress notifications", op.Read),
			func(ctx context.Context, in McpTaskStatusArgs) (map[string]any, error) {
				view, err := s.McpGetTask(ctx, in, op.SourceFrom(ctx))
				if err != nil {
					return nil, err
				}
				out, _ := view.(map[string]any)
				return out, nil
			}),
		common.Bind(s, WithPaging(common.McpMeta("list_backtests", "List backtest tasks newest first", op.Read), 100, 20),
			func(ctx context.Context, in mcpBacktestListIn) (op.Page[btTaskRow], error) {
				page, err := s.listBtTasks(ctx, report.ListArgs{Mode: "backtest", Strat: in.Strategy, Period: in.Period}, in.PageIn)
				for _, task := range page.Items {
					common.OmitMCPTaskInternals(task)
				}
				return page, err
			}),
		common.Bind(s, common.McpMeta("get_backtest_summary", "Read the report summary and metrics for a backtest task", op.Read),
			func(ctx context.Context, in common.McpTaskArgs) (map[string]any, error) {
				task, err := s.McpTask(ctx, in.TaskID, op.SourceFrom(ctx), true)
				if err == nil {
					err = ArtifactErr(artifact.SummaryReady(task))
				}
				if err != nil {
					return nil, err
				}
				report, err := s.BacktestSummary(ctx, &BacktestTaskArgs{TaskID: in.TaskID})
				if err != nil {
					return nil, err
				}
				report["task"] = common.McpTaskView(task)
				delete(report, "path")
				return report, nil
			}),
		common.Bind(s, WithPaging(common.McpMeta("search_backtest_logs", "Search a bounded page of backtest log lines with a literal substring; limit is the byte window scanned per page", op.Read), 32768, 8192),
			func(ctx context.Context, in mcpLogIn) (op.Page[string], error) {
				task, err := s.McpTask(ctx, in.TaskID, op.SourceFrom(ctx), true)
				if err != nil {
					return op.Page[string]{}, err
				}
				before, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return op.Page[string]{}, err
				}
				lines, next, err := s.Reports().SearchLog(task, in.Query, before, int64(in.Limit))
				page := op.Page[string]{Items: lines}
				if next > 0 {
					page.NextCursor = op.IntCursor(next)
				}
				return page, err
			}),
	}
}

type mcpPreflightIn struct{ PreflightArgs }

func (in *mcpPreflightIn) Validate() error {
	return ArtifactErr(artifact.ValidateConfigs(in.Configs, in.Paths))
}

type mcpBacktestSubmitIn struct {
	PreflightArgs
	Separate bool   `json:"separate,omitempty"`
	Key      string `json:"idempotency_key" validate:"required,max=128" jsonschema:"Caller-chosen key; replaying it with the same arguments returns the first task"`
}

func (in *mcpBacktestSubmitIn) Validate() error {
	return ArtifactErr(artifact.ValidateConfigs(in.Configs, in.Paths))
}

type mcpBacktestListIn struct {
	Strategy string `json:"strategy,omitempty" validate:"max=200"`
	Period   string `json:"period,omitempty" validate:"max=100"`
	op.PageIn
}

type mcpLogIn struct {
	common.McpTaskArgs
	Query string `json:"query,omitempty" validate:"max=500" jsonschema:"Literal substring a line must contain"`
	op.PageIn
}
