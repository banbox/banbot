package dev

import (
	"context"
	"encoding/json"
	"regexp"

	"github.com/banbox/banbot/web/mcp"
)

const (
	mcpFactorTextLimit = 128 << 10
	factorKindPattern  = "summary, evaluation, portfolio or panel"
)

var mcpFactorJobID = regexp.MustCompile(`^[A-Za-z0-9]{8,64}$`)

type mcpFactorValidateArgs struct {
	Spec string `json:"spec" jsonschema:"Factor expression spec YAML"`
}

type mcpFactorDraftArgs struct {
	Config  string             `json:"config" jsonschema:"Factor research configuration YAML"`
	Index   *int               `json:"index,omitempty" jsonschema:"Policy index to edit"`
	Changes map[string]*string `json:"changes,omitempty" jsonschema:"Field to new text; null clears the field"`
}

type mcpFactorParamsArgs struct {
	preflightArgs
	Definition string                     `json:"definition,omitempty"`
	Index      *int                       `json:"index,omitempty"`
	Changes    map[string]json.RawMessage `json:"changes,omitempty"`
}

type mcpFactorSubmitArgs struct {
	Config string `json:"config" jsonschema:"Research YAML with 1 to 8 factor policies and archive data"`
	Key    string `json:"idempotency_key"`
}

type mcpFactorJobArgs struct {
	ID string `json:"id" jsonschema:"Research job ID returned by factor_research_submit"`
}

type mcpFactorArtifactArgs struct {
	mcpFactorJobArgs
	Kind   string `json:"kind" jsonschema:"summary, evaluation, portfolio or panel"`
	Offset int    `json:"offset,omitempty" jsonschema:"Continue from next_cursor"`
}

func (s *DevServer) registerMCPFactor(r *mcp.Registry) {
	mcp.Register(r, "factor_validate", "Compile a factor expression spec and report its inputs, outputs, warmup and hash without running it. Use it to check an expression before research", mcp.Read,
		func(ctx context.Context, args mcpFactorValidateArgs, _ *mcp.Source) (any, error) {
			if len(args.Spec) == 0 || len(args.Spec) > mcpFactorTextLimit {
				return nil, mcpError("validation", "spec", "provide a spec of at most 128 KiB")
			}
			out, err := validateWorkbenchExpressionCore(workbenchValidateIn{Spec: args.Spec})
			if err != nil {
				return nil, workbenchToolError(err)
			}
			return out, nil
		})
	mcp.Register(r, "factor_draft", "Edit fields of one policy in a factor research YAML and return the updated YAML and field values. It only returns text and never saves", mcp.Read,
		func(ctx context.Context, args mcpFactorDraftArgs, _ *mcp.Source) (any, error) {
			if len(args.Config) == 0 || len(args.Config) > mcpFactorTextLimit || len(args.Changes) > 16 {
				return nil, mcpError("validation", "config", "provide a config of at most 128 KiB and at most 16 changes")
			}
			out, err := handleWorkbenchDraftCore(workbenchDraftRequest{Config: args.Config, Index: args.Index, Changes: args.Changes})
			if err != nil {
				return nil, workbenchToolError(err)
			}
			return out, nil
		})
	mcp.Register(r, "factor_params_draft", "Change parameters of a factor strategy in the inline backtest YAML and return the updated YAML. It only returns text and never saves", mcp.Read,
		func(ctx context.Context, args mcpFactorParamsArgs, _ *mcp.Source) (any, error) {
			if err := validateMCPConfigs(args.preflightArgs); err != nil {
				return nil, err
			}
			if len(args.Changes) > 32 {
				return nil, mcpError("validation", "changes", "provide at most 32 changes")
			}
			out, err := handleFactorParamsDraftCore(&factorDraftArgs{preflightArgs: args.preflightArgs,
				Definition: args.Definition, Index: args.Index, Changes: args.Changes})
			if err != nil {
				return nil, workbenchToolError(err)
			}
			return out, nil
		})
	mcp.Register(r, "factor_research_submit", "Start a factor research job on archived data. Requires the research switch (--factor-research) on the Web server; one job runs at a time. Poll factor_research_status, then read results with factor_research_artifact", mcp.Run,
		func(ctx context.Context, args mcpFactorSubmitArgs, _ *mcp.Source) (any, error) {
			if !s.factorResearch.enabled {
				return nil, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Field: "factor_research", Reason: "factor research is disabled; start the Web server with the research switch"}
			}
			if len(args.Config) == 0 || len(args.Config) > mcpFactorTextLimit {
				return nil, mcpError("validation", "config", "provide a config of at most 128 KiB")
			}
			keyed := mcpFactorSubmitArgs{Config: args.Config}
			return s.mcpWrites.do("factor_research_submit", args.Key, keyed, func() (any, error) {
				status, err := s.submitFactorResearchCore(factorResearchSubmitIn{Config: args.Config})
				if err != nil {
					return nil, workbenchToolError(err)
				}
				return map[string]any{"data": status}, nil
			})
		})
	mcp.Register(r, "factor_research_status", "Read the state of a factor research job: running, done or failed. Use it to wait for factor_research_submit", mcp.Read,
		func(ctx context.Context, args mcpFactorJobArgs, _ *mcp.Source) (any, error) {
			if !mcpFactorJobID.MatchString(args.ID) {
				return nil, mcpError("validation", "id", "expected a research job ID")
			}
			out, err := s.getFactorResearchCore(args.ID)
			if err != nil {
				return nil, workbenchToolError(err)
			}
			return out, nil
		})
	mcp.Register(r, "factor_research_artifact", "Read one page of a finished factor research result (summary, evaluation, portfolio or panel). Continue with the returned next offset", mcp.Read,
		func(ctx context.Context, args mcpFactorArtifactArgs, _ *mcp.Source) (any, error) {
			if !mcpFactorJobID.MatchString(args.ID) {
				return nil, mcpError("validation", "id", "expected a research job ID")
			}
			switch args.Kind {
			case "summary", "evaluation", "portfolio", "panel":
			default:
				return nil, mcpError("validation", "kind", "expected "+factorKindPattern)
			}
			if args.Offset < 0 {
				return nil, mcpError("validation", "offset", "expected a nonnegative offset")
			}
			out, err := s.getFactorArtifactCore(args.ID, args.Kind, args.Offset)
			if err != nil {
				return nil, workbenchToolError(err)
			}
			return out, nil
		})
}
