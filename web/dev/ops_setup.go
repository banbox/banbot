package dev

import (
	"context"
	"errors"
	"github.com/banbox/banbot/web/base"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/setup"
	"github.com/gofiber/fiber/v2"
)

const mcpDiffLines = 300

// setupService is the workspace configuration service over this server's data directory and runtime.
func (s *DevServer) setupService() *setup.Service {
	deps := setup.Deps{
		DataDir: s.DataDir, ConfigPaths: s.configPaths, Args: s.setupArgs, SetupOnly: s.setupOnly,
		PubDBPath: s.PubDBPath,
		SQLite:    s.sqliteRegistry,
		Running: func() *config.Config {
			if s.Data == nil || s.Data.Config == nil {
				return nil
			}
			return s.Data.Config.View()
		},
	}
	if s.Data != nil {
		deps.Storage = s.Data.Storage
	}
	return setup.New(deps)
}

// workspaceError maps the error of a workspace package to the shared API error. An explicit status is kept
// for REST and the failing form fields travel as details; otherwise the failure Kind picks the code.
func workspaceError(err error) error {
	var f *fail.Error
	if !errors.As(err, &f) {
		return err
	}
	if f.Status != 0 {
		te := statusToolError(f.Status, f.Reason)
		te.Status, te.Field = f.Status, f.Field
		if len(f.Fields) > 0 {
			te.Details = f.Fields
		}
		return te
	}
	out := &mcp.ToolError{Stage: f.Stage, Field: f.Field, Reason: f.Reason}
	switch f.Kind {
	case fail.KindInvalid:
		out.Code, out.Stage = mcp.CodeInvalidArgument, "validation"
	case fail.KindNotFound:
		out.Code, out.Stage = mcp.CodeNotFound, "lookup"
	case fail.KindUnavailable:
		out.Code, out.Stage = mcp.CodeUnavailable, "execution"
	case fail.KindConflict:
		out.Code, out.Stage = mcp.CodeConflict, "conflict"
	case fail.KindForbidden:
		out.Code, out.Stage = mcp.CodeForbidden, "authorization"
	case fail.KindBusy:
		out.Code, out.Stage, out.Retryable, out.RetryAfterMS = mcp.CodeInProgress, "submission", true, 1000
	}
	return out
}

type setupModeOut struct {
	SetupOnly bool `json:"setup_only"`
}

type setupConfigIn struct {
	Account string `json:"account,omitempty" query:"account" jsonschema:"Account to show; default: the first configured account"`
	Market  string `json:"market,omitempty" query:"market" jsonschema:"Market label to show; default: the first configured market"`
}

type setupYAMLIn struct {
	File string `json:"file" query:"file" validate:"required,oneof=base local" jsonschema:"base (config.yml) or local (config.local.yml)"`
}

type setupYAMLSaveIn struct {
	File    string `json:"file" validate:"required,oneof=base local" jsonschema:"base (config.yml) or local (config.local.yml)"`
	Content string `json:"content" validate:"max=1048576" jsonschema:"Complete replacement YAML as returned by get_setup_yaml, with masked secrets left masked"`
	Digest  string `json:"digest" validate:"required,max=128" jsonschema:"Digest from get_setup_yaml; a stale digest is rejected"`
}

type setupApplyIn struct {
	setupYAMLSaveIn
	Confirm bool   `json:"confirm,omitempty" jsonschema:"Must be true. Set it only after the user reviewed preview_setup_config"`
	Key     string `json:"idempotency_key" validate:"max=128"`
}

type setupTestIn struct {
	Target string `json:"target" validate:"required,oneof=database market" jsonschema:"database or market"`
	Market string `json:"market,omitempty" validate:"max=64" jsonschema:"market target only: label under markets; omit to check the first configured market"`
}

// wsBind defines an operation on s whose handler returns workspace errors; they are mapped to API errors.
func wsBind[S, In, Out any](s S, meta op.Meta, handle func(context.Context, S, In) (Out, error)) op.Op {
	return op.Operation[S, In, Out]{Meta: meta, Handle: func(ctx context.Context, s S, in In) (Out, error) {
		out, err := handle(ctx, s, in)
		return out, workspaceError(err)
	}}.Bind(s)
}

// setupOps are the first-run setup operations under /api/dev/setup and /api/dev/onboarding. They stay
// reachable on a setup-only server and sit behind the same-origin guard (RegAPI mounts them with base.SameOriginGuard).
// The reads are shared with the MCP tools; the writes have a UI form (save_setup_config, save_setup_yaml,
// check_setup_connection, REST only) and an agent form with preview and confirm gates (MCP only).
func (s *DevServer) setupOps() []op.Op {
	svc := s.setupService()
	// meta describes a route; ui marks the ones without an MCP tool, writes are POSTs.
	meta := func(name, path, summary string, level op.Level, ui ...bool) op.Meta {
		m := op.Meta{Name: name, Path: path, Summary: summary, Level: level, NoStore: true, Idempotent: level == op.Read, NoMCP: len(ui) > 0}
		if level != op.Read {
			m.Method = "POST"
		}
		return m
	}
	return []op.Op{
		wsBind(svc, meta("get_onboarding_status", "/onboarding/status", "Read first-run readiness: data directory, database, market data, strategy and first backtest. Use it first in a new workspace to decide the next setup step", op.Read),
			func(ctx context.Context, svc *setup.Service, _ struct{}) (setup.OnboardingStatus, error) {
				return svc.Onboarding(ctx), nil
			}),
		wsBind(svc, meta("get_setup_mode", "/setup/mode", "Report whether the server runs in setup-only mode", op.Read, true),
			func(_ context.Context, svc *setup.Service, _ struct{}) (setupModeOut, error) {
				return setupModeOut{SetupOnly: svc.Mode()}, nil
			}),
		wsBind(svc, meta("get_setup_config", "/setup/config", "Read the structured workspace settings (database, markets, account, backtest defaults) with secrets masked and where each value comes from. Use it before proposing configuration changes", op.Read),
			func(_ context.Context, svc *setup.Service, in setupConfigIn) (*setup.ConfigOut, error) {
				return svc.Config(in.Account, in.Market)
			}),
		wsBind(svc, meta("save_setup_config", "/setup/config", "Save the structured form changes to config.local.yml and return the refreshed form", op.Edit, true),
			func(_ context.Context, svc *setup.Service, in setup.ChangeRequest) (*setup.ConfigOut, error) {
				return svc.SaveConfig(in)
			}),
		wsBind(svc, meta("check_setup_connection", "/setup/test", "Check the database or a market connection of the candidate form without saving it", op.Run, true),
			func(ctx context.Context, svc *setup.Service, in setup.ChangeRequest) (okOut, error) {
				return okOut{OK: true}, svc.Test(ctx, in)
			}),
		wsBind(svc, meta("get_setup_yaml", "/setup/yaml", "Read one workspace YAML file (base or local) with secrets masked, plus the digest required to edit it", op.Read),
			func(_ context.Context, svc *setup.Service, in setupYAMLIn) (setup.YAMLOut, error) {
				return svc.YAML(in.File)
			}),
		wsBind(svc, meta("save_setup_yaml", "/setup/yaml", "Save an edited workspace YAML file (masked secrets stay at their original positions)", op.Edit, true),
			func(_ context.Context, svc *setup.Service, in setupYAMLSaveIn) (setup.SaveYAMLOut, error) {
				return svc.SaveYAML(setup.SaveYAMLIn(in))
			}),
		wsBind(svc, op.Meta{Name: "preview_setup_config", Level: op.Read,
			Summary: "Validate an edited workspace YAML and show the line diff against the stored file without saving. Always run it and show the diff to the user before apply_setup_config"},
			func(_ context.Context, svc *setup.Service, in setupYAMLSaveIn) (setup.PreviewOut, error) {
				return svc.PreviewYAML(in.File, in.Content, in.Digest, mcpDiffLines)
			}),
		wsBind(s, op.Meta{Name: "apply_setup_config", Level: op.Edit,
			Summary: "Save an edited workspace YAML file. Use only after preview_setup_config and explicit user approval (confirm=true); the saved file takes effect on the next restart"},
			func(_ context.Context, s *DevServer, in setupApplyIn) (any, error) {
				if !in.Confirm {
					return nil, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "confirmation", Field: "confirm",
						Reason: "run preview_setup_config, show the diff to the user, then set confirm=true after approval"}
				}
				keyed := in
				keyed.Confirm = false
				return s.mcpWrites.do("apply_setup_config", in.Key, keyed, func() (any, error) {
					return s.setupService().SaveYAML(setup.SaveYAMLIn(in.setupYAMLSaveIn))
				})
			}),
		wsBind(s, op.Meta{Name: "test_setup", Level: op.Run,
			Summary: "Check connectivity of the configured database or of the data venue of one configured market (a public market-data request). Use it after changing settings to confirm they work"},
			func(ctx context.Context, s *DevServer, in setupTestIn) (okOut, error) {
				svc := s.setupService()
				changes := map[string]any{}
				if in.Target == "market" && in.Market != "" {
					changes["market.label"] = in.Market
				}
				draft, err := svc.LoadDraft()
				if err != nil {
					return okOut{}, mcpError("lookup", "config", fail.Bounded(err.Error()))
				}
				return okOut{OK: true}, svc.Test(ctx, setup.ChangeRequest{Digest: draft.Digest(), Changes: changes, Target: in.Target})
			}),
	}
}

// regSetupAPI mounts the setup operations behind the same-origin guard.
func (s *DevServer) regSetupAPI(api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Before: []fiber.Handler{base.SameOriginGuard}}, s.setupOps()...)
}

// registerMCPSetup exposes the setup operations that have an MCP form.
func (s *DevServer) registerMCPSetup(r *mcp.Registry) {
	op.MCP(r, s.setupOps()...)
}
