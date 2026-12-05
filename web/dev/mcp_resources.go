package dev

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/kb"
	"github.com/banbox/banbot/web/mcp"
)

const (
	mcpBacktestResourceBase = "banbot://reports/v1/backtests/"
	mcpOptimizeResourceBase = "banbot://reports/v1/optimizations/"
)

func (s *DevServer) registerMCPResources(r *mcp.Registry) {
	for _, lang := range []string{kb.LangEN, kb.LangCN} {
		for _, topic := range kb.Names() {
			mcp.RegisterResource(r, "banbot://knowledge/v1/"+lang+"/"+topic, topic+" ("+lang+")", "text/markdown", mcp.Read,
				func(_ context.Context, _ string) (string, error) { return kb.GetKB(lang, topic) })
		}
	}
	mcp.RegisterResource(r, "banbot://config/v1/schema", "Backtest YAML schema", "application/schema+json", mcp.Read,
		func(_ context.Context, _ string) (string, error) {
			data, err := json.Marshal(mcpConfigSchema())
			return string(data), err
		})
	for suffix, read := range map[string]func(context.Context, int64, *mcp.Source) (any, error){
		"/summary": func(ctx context.Context, id int64, source *mcp.Source) (any, error) {
			return s.mcpBacktestReportSnapshot(ctx, id, 0, source)
		},
		"/config": s.mcpBacktestConfigSnapshot,
	} {
		mcp.RegisterResourceTemplate(r, mcpBacktestResourceBase+"{task_id}"+suffix, "Backtest"+suffix, "application/json", mcp.Read,
			func(ctx context.Context, uri string) (string, error) {
				id, err := mcpReportResourceID(uri, mcpBacktestResourceBase, suffix)
				if err != nil {
					return "", err
				}
				source := mcp.Source{Version: core.Version, TaskID: &id}
				data, err := read(ctx, id, &source)
				if err != nil {
					return "", err
				}
				raw, err := json.Marshal(data)
				return string(raw), err
			})
	}
	mcp.RegisterResourceTemplate(r, mcpOptimizeResourceBase+"{task_id}/trials", "Optimization trials", "application/json", mcp.Read,
		func(ctx context.Context, uri string) (string, error) {
			id, err := mcpReportResourceID(uri, mcpOptimizeResourceBase, "/trials")
			if err != nil {
				return "", err
			}
			source := mcp.Source{Version: core.Version}
			data, err := s.mcpGetOptimizeTrials(ctx, mcpOptimizeTrialsArgs{mcpTaskArgs: mcpTaskArgs{TaskID: id}}, &source)
			if err != nil {
				return "", err
			}
			raw, err := json.Marshal(map[string]any{"data": data, "next_cursor": source.NextCursor})
			return string(raw), err
		})
	mcp.RegisterPrompt(r, "backtest_review", "Review a completed backtest and its evidence",
		"Use get_task, get_backtest_summary, and the report and configuration snapshots for the given task ID. Report the sample period, strategy revision and configuration evidence available, costs, drawdown and benchmark context. Use paginated orders, signals or order events to investigate anomalies. Distinguish missing artifacts from zero observations. Report findings with task IDs and resource URIs.", mcp.Read)
	mcp.RegisterPrompt(r, "optimization_review", "Review optimization trials and validation coverage",
		"Use get_task and paginated get_optimize_trials for the given task ID. Compare the baseline and selected trials, check training and validation windows, costs, failed trials and sample coverage. Explain missing evidence and report the task ID and candidate parameters. Ask before starting another run.", mcp.Read)
}

func mcpReportResourceID(uri, base, suffix string) (int64, error) {
	path, hasPrefix := strings.CutPrefix(uri, base)
	rawID, hasSuffix := strings.CutSuffix(path, suffix)
	id, err := strconv.ParseInt(rawID, 10, 64)
	if !hasPrefix || !hasSuffix || err != nil || id <= 0 || rawID != strconv.FormatInt(id, 10) {
		return 0, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "uri", Reason: "report resource was not found"}
	}
	return id, nil
}
