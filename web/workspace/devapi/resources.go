package devapi

import (
	"cmp"
	"context"
	"embed"
	"encoding/json"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/kb"
	"github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/fail"
)

// promptFiles holds the MCP prompt texts (prompts/<name>.md).
//
//go:embed prompts/*.md
var promptFiles embed.FS

type kbIn struct {
	Lang  string   `json:"lang,omitempty" validate:"omitempty,oneof=en cn" jsonschema:"Language: en (default) or cn"`
	Names []string `json:"names,omitempty" validate:"max=20,dive,required" jsonschema:"Knowledge names; omit to list the available names"`
}

type skillIn struct {
	Name string `json:"name" validate:"required" jsonschema:"Skill name from list_skills"`
	Lang string `json:"lang,omitempty" validate:"omitempty,oneof=en cn" jsonschema:"Language: en (default) or cn"`
}

// KnowledgeOps are the read-only tools over the embedded knowledge: strategy knowledge, built-in workflows and the
// backtest configuration schema. They have no REST route.
func KnowledgeOps() []op.Op {
	meta := func(name, summary string) op.Meta {
		return op.Meta{Name: name, Summary: summary, Level: op.Read, Idempotent: true}
	}
	return []op.Op{
		Pure(meta("get_kb", "Read embedded strategy knowledge for ts, factor, statarb, or script"),
			func(_ context.Context, in kbIn) (any, error) {
				if len(in.Names) == 0 {
					return kb.Names(), nil
				}
				text, err := kb.GetKB(cmp.Or(in.Lang, "en"), in.Names...)
				if err != nil {
					return nil, McpError("lookup", "names", fail.Bounded(err.Error()))
				}
				return text, nil
			}),
		Pure(meta("get_config_schema", "Describe inline backtest YAML fields using the current configuration types"),
			func(context.Context, struct{}) (any, error) { return config.JSONSchema(), nil }),
		Pure(meta("list_skills", "List built-in Banbot workflows"),
			func(context.Context, struct{}) (any, error) { return kb.ListSkills(), nil }),
		Pure(meta("get_skill", "Read a built-in Banbot workflow"),
			func(_ context.Context, in skillIn) (string, error) {
				content, err := kb.GetSkillIn(in.Lang, in.Name)
				if err != nil {
					return "", McpError("lookup", "name", err.Error())
				}
				return content, nil
			}),
	}
}

type strategyResearchGuideArgs struct {
	Reference string `json:"reference,omitempty" jsonschema:"Reference filename: conversion.md, banbot-api.md, replay.md, lookahead.md, audit.md, or report-template.md; omit for SKILL.md"`
	Lang      string `json:"lang,omitempty" validate:"omitempty,oneof=en cn" jsonschema:"Language: en (default) or cn"`
}

type strategyResearchGuide struct {
	Skill      string   `json:"skill"`
	Content    string   `json:"content"`
	References []string `json:"references"`
}

// StrategyResearchGuideOp reads the strategy research guide or one of its references.
func StrategyResearchGuideOp() op.Op {
	return Pure(op.Meta{Name: "get_strategy_research_guide", Level: op.Read, Idempotent: true, MaxBytes: McpToolMaxBytes,
		Summary: "Read the Banbot schema 3 strategy research guide or one reference"},
		func(_ context.Context, args strategyResearchGuideArgs) (strategyResearchGuide, error) {
			references := research.References()
			content, err := research.GuideIn(args.Lang, args.Reference)
			if err != nil {
				return strategyResearchGuide{}, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "reference",
					Reason: "unknown strategy research reference; available: " + strings.Join(references, ", ")}
			}
			return strategyResearchGuide{Skill: research.Skill, Content: content, References: references}, nil
		})
}

// ReportReaders are the backtest and optimization snapshots served as MCP resources.
type ReportReaders struct {
	BacktestSummary func(ctx context.Context, id int64, source *mcp.Source) (any, error)
	BacktestConfig  func(ctx context.Context, id int64, source *mcp.Source) (any, error)
	OptimizeTrials  func(ctx context.Context, id int64, source *mcp.Source) (any, error)
}

// RegisterResources registers the knowledge, schema and report resources and the review prompts.
func RegisterResources(r *mcp.Registry, readers ReportReaders) {
	for _, lang := range []string{kb.LangEN, kb.LangCN} {
		for _, topic := range kb.Names() {
			mcp.RegisterResource(r, "banbot://knowledge/v1/"+lang+"/"+topic, topic+" ("+lang+")", "text/markdown", mcp.Read,
				func(_ context.Context, _ string) (string, error) { return kb.GetKB(lang, topic) })
		}
	}
	mcp.RegisterResource(r, "banbot://config/v1/schema", "Backtest YAML schema", "application/schema+json", mcp.Read,
		func(_ context.Context, _ string) (string, error) {
			data, err := json.Marshal(config.JSONSchema())
			return string(data), err
		})
	template := func(base, suffix, title string, read func(context.Context, int64, *mcp.Source) (any, error), wrap func(any, *mcp.Source) any) {
		mcp.RegisterResourceTemplate(r, base+"{task_id}"+suffix, title, "application/json", mcp.Read,
			func(ctx context.Context, uri string) (string, error) {
				id, err := McpReportResourceID(uri, base, suffix)
				if err != nil {
					return "", err
				}
				source := mcp.Source{Version: core.Version, TaskID: &id}
				data, err := read(ctx, id, &source)
				if err != nil {
					return "", err
				}
				raw, err := json.Marshal(wrap(data, &source))
				return string(raw), err
			})
	}
	plain := func(data any, _ *mcp.Source) any { return data }
	template(McpBacktestResourceBase, "/summary", "Backtest/summary", readers.BacktestSummary, plain)
	template(McpBacktestResourceBase, "/config", "Backtest/config", readers.BacktestConfig, plain)
	template(McpOptimizeResourceBase, "/trials", "Optimization trials", readers.OptimizeTrials,
		func(data any, source *mcp.Source) any {
			return map[string]any{"data": data, "next_cursor": source.NextCursor}
		})
	mcp.RegisterPromptFile(r, promptFiles, "backtest_review", "Review a completed backtest and its evidence", mcp.Read)
	mcp.RegisterPromptFile(r, promptFiles, "optimization_review", "Review optimization trials and validation coverage", mcp.Read)
}
