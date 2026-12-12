package dev

import (
	"context"
	"strings"

	"github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

type strategyResearchGuideArgs struct {
	Reference string `json:"reference,omitempty" jsonschema:"Reference filename: conversion.md, banbot-api.md, replay.md, lookahead.md, audit.md, or report-template.md; omit for SKILL.md"`
}

type strategyResearchGuide struct {
	Skill      string   `json:"skill"`
	Content    string   `json:"content"`
	References []string `json:"references"`
}

func strategyResearchGuideOp() op.Op {
	return op.Operation[struct{}, strategyResearchGuideArgs, strategyResearchGuide]{
		Meta: op.Meta{Name: "get_strategy_research_guide", Level: op.Read, Idempotent: true, MaxBytes: 8 << 20,
			Summary: "Read the Banbot schema 3 strategy research guide or one reference"},
		Handle: func(_ context.Context, _ struct{}, args strategyResearchGuideArgs) (strategyResearchGuide, error) {
			references := research.References()
			content, err := research.Guide(args.Reference)
			if err != nil {
				return strategyResearchGuide{}, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "reference",
					Reason: "unknown strategy research reference; available: " + strings.Join(references, ", ")}
			}
			return strategyResearchGuide{Skill: research.Skill, Content: content, References: references}, nil
		},
	}.Bind(struct{}{})
}

func registerMCPStrategyResearch(r *mcp.Registry) { op.MCP(r, strategyResearchGuideOp()) }
