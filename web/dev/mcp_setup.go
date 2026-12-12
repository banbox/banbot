package dev

import (
	"context"
	"strconv"
	"strings"

	"github.com/banbox/banbot/web/mcp"
)

const mcpDiffLines = 300

type mcpSetupYAMLArgs struct {
	File string `json:"file" jsonschema:"base (config.yml) or local (config.local.yml)"`
}

type mcpSetupEditArgs struct {
	mcpSetupYAMLArgs
	Content string `json:"content" jsonschema:"Complete replacement YAML as returned by get_setup_yaml, with masked secrets left masked"`
	Digest  string `json:"digest" jsonschema:"Digest from get_setup_yaml; a stale digest is rejected"`
}

type mcpSetupApplyArgs struct {
	mcpSetupEditArgs
	Confirm bool   `json:"confirm,omitempty" jsonschema:"Must be true. Set it only after the user reviewed preview_setup_config"`
	Key     string `json:"idempotency_key"`
}

type mcpSetupTestArgs struct {
	Target string `json:"target" jsonschema:"database or market"`
	Market string `json:"market,omitempty" jsonschema:"market target only: label under markets; omit to check the first configured market"`
}

func validSetupFile(file string) error {
	if file != "base" && file != "local" {
		return mcpError("validation", "file", "expected base or local")
	}
	return nil
}

func (s *DevServer) registerMCPSetup(r *mcp.Registry) {
	mcp.Register(r, "get_onboarding_status", "Read first-run readiness: data directory, database, market data, strategy and first backtest. Use it first in a new workspace to decide the next setup step", mcp.Read,
		func(ctx context.Context, _ struct{}, _ *mcp.Source) (any, error) {
			return s.inspectOnboarding(ctx), nil
		})
	mcp.Register(r, "get_setup_config", "Read the structured workspace settings (database, markets, account, backtest defaults) with secrets masked and where each value comes from. Use it before proposing configuration changes", mcp.Read,
		func(ctx context.Context, _ struct{}, _ *mcp.Source) (any, error) {
			out, err := s.getSetupConfigCore("", "")
			if err != nil {
				return nil, setupToolFail(err)
			}
			return out, nil
		})
	mcp.Register(r, "get_setup_yaml", "Read one workspace YAML file (base or local) with secrets masked, plus the digest required to edit it", mcp.Read,
		func(ctx context.Context, args mcpSetupYAMLArgs, _ *mcp.Source) (any, error) {
			if err := validSetupFile(args.File); err != nil {
				return nil, err
			}
			out, err := s.getSetupYAMLCore(args.File)
			if err != nil {
				return nil, setupToolFail(err)
			}
			return out, nil
		})
	mcp.Register(r, "preview_setup_config", "Validate an edited workspace YAML and show the line diff against the stored file without saving. Always run it and show the diff to the user before apply_setup_config", mcp.Read,
		func(ctx context.Context, args mcpSetupEditArgs, _ *mcp.Source) (any, error) {
			if err := validSetupFile(args.File); err != nil {
				return nil, err
			}
			current, err := s.getSetupYAMLCore(args.File)
			if err != nil {
				return nil, setupToolFail(err)
			}
			stored := current.Data
			if _, status, msg := s.prepareSetupYAML(args.File, args.Content, args.Digest); status != 0 {
				return nil, setupToolError(status, msg)
			}
			diff, changed := lineDiff(stored, args.Content, mcpDiffLines)
			return map[string]any{"valid": true, "changed": changed, "diff": diff, "digest": args.Digest,
				"note": "most settings take effect after restart; secrets stay masked"}, nil
		})
	mcp.Register(r, "apply_setup_config", "Save an edited workspace YAML file. Use only after preview_setup_config and explicit user approval (confirm=true); the saved file takes effect on the next restart", mcp.Edit,
		func(ctx context.Context, args mcpSetupApplyArgs, _ *mcp.Source) (any, error) {
			if err := validSetupFile(args.File); err != nil {
				return nil, err
			}
			if !args.Confirm {
				return nil, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "confirmation", Field: "confirm",
					Reason: "run preview_setup_config, show the diff to the user, then set confirm=true after approval"}
			}
			keyed := args
			keyed.Confirm = false
			return s.mcpWrites.do("apply_setup_config", args.Key, keyed, func() (any, error) {
				out, err := s.postSetupYAMLCore(setupYAMLSaveIn{File: args.File, Content: args.Content, Digest: args.Digest})
				if err != nil {
					return nil, setupToolFail(err)
				}
				return out, nil
			})
		})
	mcp.Register(r, "test_setup", "Check connectivity of the configured database or of the data venue of one configured market (a public market-data request). Use it after changing settings to confirm they work", mcp.Run,
		func(ctx context.Context, args mcpSetupTestArgs, _ *mcp.Source) (any, error) {
			if args.Target != "database" && args.Target != "market" {
				return nil, mcpError("validation", "target", "expected database or market")
			}
			changes := map[string]any{}
			if args.Target == "market" && args.Market != "" {
				changes["market.label"] = args.Market
			}
			draft, err := s.loadSetupDraft()
			if err != nil {
				return nil, mcpError("lookup", "config", boundedDiagnostic(err.Error()))
			}
			err = s.postSetupTestCore(ctx, setupChangeRequest{Digest: draft.digest, Changes: changes, Target: args.Target})
			if err != nil {
				return nil, setupToolFail(err)
			}
			return map[string]any{"ok": true}, nil
		})
}

func setupToolError(status int, msg string) *mcp.ToolError {
	code, stage := mcp.CodeInvalidArgument, "validation"
	if status == 409 {
		code, stage = mcp.CodeConflict, "conflict"
	}
	return &mcp.ToolError{Code: code, Stage: stage, Field: "content", Reason: boundedDiagnostic(msg)}
}

// lineDiff returns a compact line diff (- removed, + added) and whether the
// texts differ. Output beyond limit lines is summarized.
func lineDiff(a, b string, limit int) (string, bool) {
	if a == b {
		return "", false
	}
	x, y := strings.Split(a, "\n"), strings.Split(b, "\n")
	// Trim the common prefix and suffix so the table stays small.
	start := 0
	for start < len(x) && start < len(y) && x[start] == y[start] {
		start++
	}
	endX, endY := len(x), len(y)
	for endX > start && endY > start && x[endX-1] == y[endY-1] {
		endX, endY = endX-1, endY-1
	}
	x, y = x[start:endX], y[start:endY]
	if len(x)*len(y) > 4_000_000 {
		return "changes are too large to diff line by line", true
	}
	table := make([][]int, len(x)+1)
	for i := range table {
		table[i] = make([]int, len(y)+1)
	}
	for i := len(x) - 1; i >= 0; i-- {
		for j := len(y) - 1; j >= 0; j-- {
			if x[i] == y[j] {
				table[i][j] = table[i+1][j+1] + 1
			} else {
				table[i][j] = max(table[i+1][j], table[i][j+1])
			}
		}
	}
	var out []string
	i, j := 0, 0
	for i < len(x) || j < len(y) {
		switch {
		case i < len(x) && j < len(y) && x[i] == y[j]:
			i, j = i+1, j+1
		case j < len(y) && (i == len(x) || table[i][j+1] >= table[i+1][j]):
			out = append(out, "+ "+y[j])
			j++
		default:
			out = append(out, "- "+x[i])
			i++
		}
	}
	if len(out) > limit {
		omitted := len(out) - limit
		out = append(out[:limit], "... "+strconv.Itoa(omitted)+" more changed lines")
	}
	return strings.Join(out, "\n"), true
}
