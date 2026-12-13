package dev

import (
	"context"
	"embed"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/kb"
	"github.com/banbox/banbot/web/mcp"
)

// promptFiles holds the MCP prompt texts (prompts/<name>.md).
//
//go:embed prompts/*.md
var promptFiles embed.FS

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
			data, err := s.mcpOptimizeTrialsResource(ctx, id, &source)
			if err != nil {
				return "", err
			}
			raw, err := json.Marshal(map[string]any{"data": data, "next_cursor": source.NextCursor})
			return string(raw), err
		})
	mcp.RegisterPromptFile(r, promptFiles, "backtest_review", "Review a completed backtest and its evidence", mcp.Read)
	mcp.RegisterPromptFile(r, promptFiles, "optimization_review", "Review optimization trials and validation coverage", mcp.Read)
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
