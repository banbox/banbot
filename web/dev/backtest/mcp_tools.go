package backtest

import (
	"context"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/artifact"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/report"
)

func (s *Handlers) registerMCPBacktest(r *mcp.Registry) { op.MCP(r, s.backtestToolOps()...) }

// backtestToolOps are the MCP tools that validate, queue and read backtests.
func (s *Handlers) backtestToolOps() []op.Op {
	return []op.Op{
		common.Bind(s, common.McpMeta("backtest_preflight", "Validate editor YAML and inspect local K-line coverage", op.Read),
			func(ctx context.Context, in mcpPreflightIn) (*common.BacktestInspection, error) {
				report, err := s.backtestPreflightInspection(ctx, &in.preflightArgs)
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
				payload := &runBacktestArgs{Configs: in.Configs, Paths: in.Paths, Separate: in.Separate}
				submission, err := common.NewMCPSubmission("backtest", in.Key, payload)
				if err != nil {
					return nil, err
				}
				task, err := s.submitBacktest(ctx, payload, submission)
				if err != nil {
					return nil, common.McpResearchTaskError(err, "submission", "configs")
				}
				common.SetMCPTaskSource(op.SourceFrom(ctx), task)
				return s.taskViewOut(ctx, task)
			}),
		common.Bind(s, common.McpMeta("get_task", "Read a persistent task status, optionally waiting for progress notifications", op.Read),
			func(ctx context.Context, in mcpGetTaskIn) (map[string]any, error) {
				view, err := s.mcpGetTask(ctx, mcpTaskStatusArgs{TaskID: in.TaskID, WaitMS: in.WaitMS}, op.SourceFrom(ctx))
				if err != nil {
					return nil, err
				}
				out, _ := view.(map[string]any)
				return out, nil
			}),
		common.Bind(s, withPaging(common.McpMeta("list_backtests", "List backtest tasks newest first", op.Read), 100, 20),
			func(ctx context.Context, in mcpBacktestListIn) (op.Page[btTaskRow], error) {
				maxID, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return op.Page[btTaskRow]{}, err
				}
				tasks, err := s.listBacktests(ctx, &backtestListArgs{Mode: "backtest", Strat: in.Strategy, Period: in.Period, MaxID: maxID, Limit: int64(in.Limit) + 1})
				if err != nil {
					return op.Page[btTaskRow]{}, err
				}
				page := op.NewPage(tasks, in.Limit, func(last btTaskRow) string {
					id, _ := last["id"].(int64)
					return op.IntCursor(id)
				})
				for _, task := range page.Items {
					common.OmitMCPTaskInternals(task)
				}
				return page, nil
			}),
		common.Bind(s, common.McpMeta("get_backtest_summary", "Read the report summary and metrics for a backtest task", op.Read),
			func(ctx context.Context, in common.McpTaskArgs) (map[string]any, error) {
				task, err := s.McpTask(ctx, in.TaskID, op.SourceFrom(ctx), true)
				if err != nil {
					return nil, err
				}
				if task.Status != ormu.BtStatusDone {
					stage, terminal := mcpTaskLifecycle(task.Status)
					if !terminal && stage != "unknown" {
						return nil, &mcp.ToolError{Code: mcp.CodeInProgress, Stage: "report", Field: "task_id", Reason: "the backtest is still in progress", Retryable: true, RetryAfterMS: 1000}
					}
					return nil, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "report", Field: "task_id", Reason: "the backtest has no completed report"}
				}
				report, err := s.backtestSummary(ctx, &backtestTaskArgs{TaskID: in.TaskID})
				if err != nil {
					return nil, err
				}
				report["task"] = common.McpTaskView(task)
				delete(report, "path")
				return report, nil
			}),
		common.Bind(s, withPaging(common.McpMeta("search_backtest_logs", "Search a bounded page of backtest log lines with a literal substring; limit is the byte window scanned per page", op.Read), 32768, 8192),
			func(ctx context.Context, in mcpLogIn) (op.Page[string], error) {
				task, err := s.McpTask(ctx, in.TaskID, op.SourceFrom(ctx), true)
				if err != nil {
					return op.Page[string]{}, err
				}
				before, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return op.Page[string]{}, err
				}
				lines, next, err := s.searchBacktestLogs(task, in.Query, before, int64(in.Limit))
				page := op.Page[string]{Items: lines}
				if next > 0 {
					page.NextCursor = op.IntCursor(next)
				}
				return page, err
			}),
	}
}

func (s *Handlers) searchBacktestLogs(task *ormu.Task, query string, before, limit int64) ([]string, int64, error) {
	file, err := s.Reports().Layout().OpenLog(task, true, common.BacktestFailureLog)
	if err != nil {
		return nil, 0, err
	}
	if file == nil {
		return []string{}, 0, nil
	}
	defer file.Close()
	return report.SearchLog(file, query, before, limit)
}
