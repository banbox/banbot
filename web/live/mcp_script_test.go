package live

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/gofiber/fiber/v2"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	liveAlertSrc = `const meta = {name: 'alert', slot: 'signal', capabilities: ['notify']};
function onBar(ctx) {}`
	liveStratSrc = `const meta = {name: 'strat', slot: 'strategy', capabilities: ['trade'], timeframes: ['1h']};
function onBar(ctx) {}`
)

// liveScriptEnv is the script wiring template of a test; app builds a dashboard whose runtime it is bound to.
type liveScriptEnv struct {
	env    *scriptmcp.Env
	events *[]scriptmcp.AuditEvent
}

func installLiveScriptEnv(t *testing.T) *liveScriptEnv {
	t.Helper()
	backend := scriptmcp.NewBackend(script.NewFileStore(t.TempDir()), nil)
	var events []scriptmcp.AuditEvent
	env := &scriptmcp.Env{Kind: "live", Store: backend, Registry: backend,
		Audit: func(_ context.Context, ev scriptmcp.AuditEvent) { events = append(events, ev) }}
	return &liveScriptEnv{env: env, events: &events}
}

func (e *liveScriptEnv) app(t *testing.T, cfg config.LiveMCPConfig) (*fiber.App, *apiHandlers) {
	t.Helper()
	return liveMCPTestAppWith(t, cfg, t.TempDir(), func(deps *biz.RuntimeDeps) { scriptmcp.BindLiveEnv(deps.Trading, e.env) })
}

func liveToolNames(t *testing.T, ctx context.Context, session *protocol.ClientSession) []string {
	t.Helper()
	list, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tool := range list.Tools {
		names = append(names, tool.Name)
	}
	return names
}

func TestLiveMCPScriptToolsFollowLevel(t *testing.T) {
	scripts := installLiveScriptEnv(t)
	for _, tc := range []struct {
		user string
		want []string
	}{
		{"reader", scriptmcp.ReadTools()},
		{"operator", append(slices.Clone(scriptmcp.ReadTools()), "script_run")},
		{"trader", scriptmcp.ToolNames()},
	} {
		t.Run(tc.user, func(t *testing.T) {
			app, _ := scripts.app(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
			session, ctx := liveMCPSession(t, app, tc.user, "acc")
			var got []string
			for _, name := range liveToolNames(t, ctx, session) {
				if scriptmcp.IsTool(name) {
					got = append(got, name)
				}
			}
			slices.Sort(got)
			if want := slices.Sorted(slices.Values(tc.want)); !slices.Equal(got, want) {
				t.Fatalf("script tools = %v, want %v", got, want)
			}
			if tc.user != "trader" {
				_, failed, raw := callLiveMCP(t, ctx, session, "put_script", map[string]any{"name": "x", "source": liveAlertSrc, "idempotency_key": "k"})
				if !failed || !strings.Contains(raw, "forbidden") {
					t.Fatalf("hidden write tool callable: %s", raw)
				}
			}
		})
	}
}

func TestLiveMCPScriptsAbsentWithoutEnvironment(t *testing.T) {
	app, _ := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	for _, name := range liveToolNames(t, ctx, session) {
		if scriptmcp.IsTool(name) {
			t.Fatalf("%s advertised without a script environment", name)
		}
	}
}

func TestLiveMCPScriptLifecycleAndApprovalGap(t *testing.T) {
	scripts := installLiveScriptEnv(t)
	app, h := scripts.app(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	control.BindScriptController(h.Deps.Trading, &fakeRunner{})
	events := scripts.events
	session, ctx := liveMCPSession(t, app, "trader", "acc")

	_, failed, raw := callLiveMCP(t, ctx, session, "put_script", map[string]any{"name": "alert", "source": liveAlertSrc, "idempotency_key": "p1"})
	if failed || !strings.Contains(raw, `"version":1`) {
		t.Fatalf("put_script: %s", raw)
	}
	// Notify-only activates directly in a dry-run environment and is audited with the caller.
	_, failed, raw = callLiveMCP(t, ctx, session, "activate_script", map[string]any{"name": "alert", "symbols": []string{"BTC/USDT"}, "timeframes": []string{"1h"}, "idempotency_key": "a1"})
	if failed || !strings.Contains(raw, `"status":"activated"`) {
		t.Fatalf("activate_script: %s", raw)
	}
	var audited bool
	for _, ev := range *events {
		audited = audited || ev.Tool == "activate_script" && ev.Outcome == "ok" && strings.HasSuffix(ev.Principal, "/trader")
	}
	if !audited {
		t.Errorf("activation was not audited with the caller: %+v", *events)
	}
	// A trade script needs operator approval: it becomes a pending approval a human must decide.
	_, _, raw = callLiveMCP(t, ctx, session, "put_script", map[string]any{"name": "strat", "source": liveStratSrc, "idempotency_key": "p2"})
	_, failed, raw = callLiveMCP(t, ctx, session, "activate_script", map[string]any{"name": "strat", "idempotency_key": "a2"})
	if failed || !strings.Contains(raw, "confirmation_required") || !strings.Contains(raw, "sap_") || strings.Contains(raw, `"status":"activated"`) {
		t.Fatalf("trade activation must wait for the operator: %s", raw)
	}
	_, failed, raw = callLiveMCP(t, ctx, session, "script_run", map[string]any{"source": liveAlertSrc})
	if failed || !strings.Contains(raw, `"dry_run":true`) {
		t.Fatalf("script_run: %s", raw)
	}
}

func TestGatewayReadNeverExposesScriptTools(t *testing.T) {
	contract := gateway.NewContract()
	for _, name := range scriptmcp.ToolNames() {
		if contract.IsAccountRead(name) {
			t.Errorf("%s must not be reachable through the read-only gateway", name)
		}
	}
}
