package deploy

import (
	"context"
	"github.com/banbox/banbot/web/workspace/devapi"

	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/connect"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/access"
	"github.com/banbox/banbot/web/workspace/confirm"
	"github.com/banbox/banbot/web/workspace/setup"
	"github.com/gofiber/fiber/v2"
)

const mcpDiffLines = 300

// SetupService is the workspace configuration service over this server's data directory and runtime.
func (s *Handlers) SetupService() *setup.Service {
	deps := setup.Deps{DataDir: s.DataDir, ConfigPaths: s.ConfigPaths, Args: s.SetupArgs, SetupOnly: s.SetupOnly, SetupReason: s.SetupReason,
		PubDBPath: s.PubDBPath, SQLite: s.SqliteRegistry}
	deps.UseRuntime(s.Data)
	return setup.New(deps)
}

// SetupOps are the first-run setup operations under /api/dev/setup and /api/dev/onboarding. They stay
// reachable on a setup-only server and sit behind the same-origin guard (RegAPI mounts them with base.SameOriginGuard).
// The reads are shared with the MCP tools; the writes have a UI form (save_setup_config, save_setup_yaml,
// check_setup_connection, REST only) and an agent form with preview and confirm gates (MCP only).
func (s *Handlers) SetupOps() []op.Op {
	svc := s.SetupService()
	return []op.Op{
		devapi.WsBind(svc, routeMeta("get_onboarding_status", "/onboarding/status", "Read first-run readiness: data directory, database, market data, strategy and first backtest. Use it first in a new workspace to decide the next setup step", op.Read, false),
			func(ctx context.Context, svc *setup.Service, _ struct{}) (setup.OnboardingStatus, error) {
				return svc.Onboarding(ctx), nil
			}),
		devapi.WsBind(svc, routeMeta("get_setup_mode", "/setup/mode", "Report whether the server runs in setup-only mode", op.Read, true),
			func(_ context.Context, svc *setup.Service, _ struct{}) (setup.ModeOut, error) {
				return setup.ModeOut{SetupOnly: svc.Mode(), SetupReason: svc.SetupReason}, nil
			}),
		devapi.WsBind(svc, routeMeta("get_setup_config", "/setup/config", "Read the structured workspace settings (database, markets, account, backtest defaults) with secrets masked and where each value comes from. Use it before proposing configuration changes", op.Read, false),
			func(_ context.Context, svc *setup.Service, in setup.ConfigIn) (*setup.ConfigOut, error) {
				return svc.Config(in.Account, in.Market)
			}),
		devapi.WsBind(svc, routeMeta("save_setup_config", "/setup/config", "Save the structured form changes to config.local.yml and return the refreshed form", op.Edit, true),
			func(_ context.Context, svc *setup.Service, in setup.ChangeRequest) (*setup.ConfigOut, error) {
				return svc.SaveConfig(in)
			}),
		devapi.WsBind(svc, routeMeta("check_setup_connection", "/setup/test", "Check the database or a market connection of the candidate form without saving it", op.Run, true),
			func(ctx context.Context, svc *setup.Service, in setup.ChangeRequest) (setup.OKOut, error) {
				return setup.OKOut{OK: true}, svc.Test(ctx, in)
			}),
		devapi.WsBind(svc, routeMeta("get_setup_yaml", "/setup/yaml", "Read one workspace YAML file (base or local) with secrets masked, plus the digest required to edit it. Backtest configs lie over the workspace, so there is no need to copy this file into them; other masked values (••••••••) are accepted only by preview_setup_config and apply_setup_config", op.Read, false),
			func(_ context.Context, svc *setup.Service, in setup.YAMLIn) (setup.YAMLOut, error) {
				return svc.YAML(in.File)
			}),
		devapi.WsBind(svc, routeMeta("save_setup_yaml", "/setup/yaml", "Save an edited workspace YAML file (masked secrets stay at their original positions)", op.Edit, true),
			func(_ context.Context, svc *setup.Service, in setup.SaveYAMLIn) (setup.SaveYAMLOut, error) {
				return svc.SaveYAML(in)
			}),
		devapi.WsBind(svc, op.Meta{Name: "preview_setup_config", Level: op.Read,
			Summary: "Validate an edited workspace YAML and show the line diff against the stored file without saving. Always run it and show the diff to the user before apply_setup_config"},
			func(_ context.Context, svc *setup.Service, in setup.SaveYAMLIn) (setup.PreviewOut, error) {
				return svc.PreviewYAML(in.File, in.Content, in.Digest, mcpDiffLines)
			}),
		devapi.WsBind(s, op.Meta{Name: "apply_setup_config", Level: op.Edit,
			Summary: "Save an edited workspace YAML file. Run preview_setup_config first; the first call returns a confirmation the user approves in the Web UI (confirm_url), then repeat the identical call with confirm_id. The saved file takes effect on the next restart"},
			func(ctx context.Context, s *Handlers, in setup.ApplyIn) (any, error) {
				return s.applySetupConfig(ctx, in)
			}),
		devapi.WsBind(svc, op.Meta{Name: "test_setup", Level: op.Run,
			Summary: "Check connectivity of the configured database or of the data venue of one configured market (a public market-data request). Use it after changing settings to confirm they work"},
			func(ctx context.Context, svc *setup.Service, in setup.TestIn) (setup.OKOut, error) {
				return setup.OKOut{OK: true}, svc.TestStored(ctx, in)
			}),
	}
}

// applySetupConfig is the agent form of a YAML save. The built-in assistant confirms in its conversation;
// an MCP client needs a person's approval of the changes in the Web UI.
func (s *Handlers) applySetupConfig(ctx context.Context, in setup.ApplyIn) (any, error) {
	if confirm.IsInUI(ctx) && !in.Confirm {
		return nil, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "confirmation", Field: "confirm",
			Reason: "run preview_setup_config, show the diff to the user, then set confirm=true after approval"}
	}
	keyed := in
	keyed.Confirm, keyed.ConfirmID = false, ""
	call := confirm.Call{Tool: "apply_setup_config", Args: keyed, Confirm: in.Confirm, ID: in.ConfirmID,
		Describe: func() (map[string]any, any, error) {
			review, err := s.SetupService().ReviewYAML(in.File, in.Content, in.Digest)
			if err != nil {
				return nil, nil, devapi.WorkspaceError(err)
			}
			preview := map[string]any{"file": review.File, "changes": review.Changes}
			return preview, []any{preview, review.State}, nil
		}}
	prompt, err := s.McpWrites.Confirms.Ask(ctx, call)
	if err != nil {
		return nil, err
	}
	if prompt != nil {
		return prompt.Fields(map[string]any{"action": "apply_setup_config"}), nil
	}
	return s.McpWrites.Do("apply_setup_config", in.Key, keyed, func() (any, error) {
		if err := s.McpWrites.Confirms.Run(ctx, call); err != nil {
			return nil, err
		}
		out, err := s.SetupService().SaveYAML(in.SaveYAMLIn)
		return out, devapi.WorkspaceError(err)
	})
}

// RegSetupAPI mounts the setup operations behind the same-origin guard.
func (s *Handlers) RegSetupAPI(api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal, Before: []fiber.Handler{base.SameOriginGuard}}, s.SetupOps()...)
}

// RegisterMCPSetup exposes the setup operations that have an MCP form.
func (s *Handlers) RegisterMCPSetup(r *mcp.Registry) {
	op.MCP(r, s.SetupOps()...)
}

// ConnectService opens (once) the token service of this data directory.
func (s *Handlers) ConnectService() *connect.Service {
	s.lazy.mu.Lock()
	defer s.lazy.mu.Unlock()
	if s.lazy.connect == nil {
		s.lazy.connect = connect.New(s.DataDir)
	}
	return s.lazy.connect
}

func (s *Handlers) RegConnectAPI(api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal, Before: []fiber.Handler{devapi.AgentLocalGuard(s.WebBasic)}}, s.ConnectOps()...)
}

// ConnectOps are the Web UI routes of the research API keys. Only a person using the Web UI reaches
// them: they sit behind the Web login (or the loopback same-origin check) and no MCP tool maps to them.
func (s *Handlers) ConnectOps() []op.Op {
	// Read at call time: the routes are registered before the MCP listener sets McpURL.
	keys := func() access.Keys { return access.Keys{Service: s.ConnectService, MCPURL: s.McpURL} }
	return []op.Op{
		devapi.Bind(s, op.Meta{Name: "create_connect_code", Summary: "Create a single-use pairing code for an MCP client", Method: "POST",
			Path: "/connect/code", Level: op.Read, NoStore: true},
			func(_ context.Context, req pairing.CodeRequest) (pairing.CodeResponse, error) {
				return keys().Code(req)
			}),
		devapi.Bind(s, op.Meta{Name: "list_connect_tokens", Summary: "List the research API keys", Path: "/connect/tokens", Level: op.Read, NoStore: true, Idempotent: true},
			func(context.Context, struct{}) (access.TokensOut, error) { return keys().Tokens() }),
		devapi.Bind(s, op.Meta{Name: "revoke_connect_token", Summary: "Revoke a research API key", Method: "POST", Path: "/connect/revoke", Level: op.Read},
			func(_ context.Context, in access.RevokeIn) (setup.OKOut, error) { return keys().Revoke(in) }),
	}
}
