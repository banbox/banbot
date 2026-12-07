package dev

import (
	"context"
	"strings"

	"github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/mcp"
)

type strategyResearchGuideArgs struct {
	Reference string `json:"reference,omitempty" jsonschema:"Reference filename: conversion.md, banbot-api.md, replay.md, lookahead.md, audit.md, or report-template.md; omit for SKILL.md"`
}

func registerMCPStrategyResearch(r *mcp.Registry) {
	mcp.Register(r, "get_strategy_research_guide", "Read the Banbot schema 3 strategy research guide or one reference", mcp.Read,
		func(_ context.Context, args strategyResearchGuideArgs, _ *mcp.Source) (any, error) {
			references := research.References()
			content, err := research.Guide(args.Reference)
			if err != nil {
				return nil, mcpError("lookup", "reference", "unknown strategy research reference; available: "+strings.Join(references, ", "))
			}
			return map[string]any{"skill": research.Skill, "content": content, "references": references}, nil
		})
}
