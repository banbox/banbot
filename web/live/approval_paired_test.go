package live

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/gofiber/fiber/v2"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

// pairedApprovalConfig allows every paired key, and no login, to ask for any action.
func pairedApprovalConfig() config.LiveMCPConfig {
	cfg := liveApprovalTestConfig()
	cfg.Approvals.Rules[0].Principal = config.PairedKeysPrincipal
	return cfg
}

type pairedKey struct {
	token, id string
}

func (k pairedKey) principal() string { return config.PairedPrincipal(k.id) }

// pairKey mints a key the way the Connect AI page does: an administrator's code, exchanged by the client.
func pairKey(t *testing.T, app *fiber.App, level string) pairedKey {
	t.Helper()
	status, body := connectCall(t, app, http.MethodPost, "/api/bot/connect/code", "trading-admin", "acc",
		map[string]any{"password": "mock-admin-password", "level": level, "label": "Desk assistant " + level}, nil)
	var code pairing.CodeResponse
	if status != 200 || json.Unmarshal(body, &code) != nil {
		t.Fatalf("code %d %s", status, body)
	}
	status, body = connectCall(t, app, http.MethodPost, "/api/connect/exchange", "", "", pairing.ExchangeRequest{Code: code.Code}, nil)
	var out pairing.ExchangeResponse
	if status != 200 || json.Unmarshal(body, &out) != nil {
		t.Fatalf("exchange %d %s", status, body)
	}
	status, body = connectCall(t, app, http.MethodGet, "/api/bot/connect/tokens", "trading-admin", "acc", nil, nil)
	var list struct{ Tokens []pairing.View }
	if status != 200 || json.Unmarshal(body, &list) != nil || len(list.Tokens) == 0 {
		t.Fatalf("tokens %d %s", status, body)
	}
	return pairedKey{token: out.Auth.Token, id: list.Tokens[0].ID}
}

func keySession(t *testing.T, app *fiber.App, key pairedKey) (*protocol.ClientSession, context.Context) {
	t.Helper()
	client := protocol.NewClient(&protocol.Implementation{Name: "paired-client"}, nil)
	session, err := client.Connect(t.Context(), &protocol.StreamableClientTransport{Endpoint: "http://localhost" + mcp.HTTPPath,
		MaxRetries: -1, HTTPClient: &http.Client{Transport: apiKeyTransport{app: app, token: key.token, account: "acc"}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session, t.Context()
}

// keyClose asks for a close with the key; id is "" when refused.
func keyClose(t *testing.T, app *fiber.App, key pairedKey, idem string, orderID int) (string, string) {
	t.Helper()
	session, ctx := keySession(t, app, key)
	_, failed, raw := callLiveMCP(t, ctx, session, "close_order", map[string]any{"order_id": orderID, "idempotency_key": idem})
	if failed {
		return "", raw
	}
	id, _ := liveApprovalCreation(t, raw)
	return id, raw
}

func pairedApp(t *testing.T, cfg config.LiveMCPConfig) (*fiber.App, *apiHandlers, *liveMCPOrderManager) {
	t.Helper()
	app, h := liveMCPTestApp(t, cfg)
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1, 2, 3)
	return app, h, manager
}

func TestPairedKeyRequestIsApprovedOnlyByAPersonWithPassword(t *testing.T) {
	app, h, manager := pairedApp(t, pairedApprovalConfig())
	key := pairKey(t, app, "operate")
	id, raw := keyClose(t, app, key, "close-1", 1)
	if id == "" {
		t.Fatalf("a paired client's request must be filed: %s", raw)
	}
	record := getLiveApproval(t, app, id)
	info, _ := record["key"].(map[string]any)
	if record["status"] != "pending" || record["applicant"] != key.principal() || info["id"] != key.id ||
		info["owner"] != "trading-admin" || info["label"] != "Desk assistant operate" {
		t.Fatalf("record must name the key and its creator: %+v", record)
	}

	// The key, and anything carrying it, is no login: it cannot reach a decision route, password or not.
	for _, verb := range []string{"approve", "reject", "verify"} {
		for _, headers := range []map[string]string{
			{"Authorization": "Bearer " + key.token},
			{"X-Authorization": "Bearer " + key.token},
		} {
			status, body := connectCall(t, app, http.MethodPost, "/api/bot/approval/"+verb, "", "acc",
				map[string]string{"id": id, "password": "mock-admin-password"}, headers)
			if status != http.StatusUnauthorized {
				t.Fatalf("%s with the key returned %d %s", verb, status, body)
			}
		}
	}
	// A login without the password, or with a wrong one, approves nothing.
	for _, password := range []string{"", "wrong-password"} {
		if got := approveAs(t, app, id, "trading-admin", password); got != http.StatusUnauthorized && got != http.StatusBadRequest {
			t.Fatalf("approval with password %q returned %d", password, got)
		}
	}
	// The requesting key never becomes a decider through the MCP tools either.
	if len(manager.exitIDs()) != 0 || getLiveApproval(t, app, id)["status"] != "pending" {
		t.Fatalf("request left pending state: %v", manager.exitIDs())
	}

	// The person who created the key approves it with their password: executed once.
	if got := approveAs(t, app, id, "trading-admin", "mock-admin-password"); got != http.StatusOK && got != http.StatusAccepted {
		t.Fatalf("creator approval returned %d", got)
	}
	record = waitLiveApproval(t, app, id)
	if record["status"] != "succeeded" || record["approver"] != "trading-admin" || record["applicant"] != key.principal() {
		t.Fatalf("unexpected completed record: %+v", record)
	}
	if got := approveAs(t, app, id, "trading-admin", "mock-admin-password"); got != http.StatusConflict {
		t.Fatalf("replay returned %d", got)
	}
	if exits := manager.exitIDs(); len(exits) != 1 || exits[0] != 1 {
		t.Fatalf("executed exits = %v", exits)
	}
	rows, err := h.Remote.RemoteAudit(control.RemoteAuditFilter{Account: "acc", Source: control.RemoteSourceMCP, Limit: 10})
	if err != nil || len(rows) != 1 || !strings.HasPrefix(rows[0].Actor, key.principal()+"/") {
		t.Fatalf("audit must name the key principal: %+v (%v)", rows, err)
	}
	// The key reads its own request back.
	session, ctx := keySession(t, app, key)
	_, failed, raw := callLiveMCP(t, ctx, session, "get_operation", map[string]any{"id": id})
	if failed || !strings.Contains(raw, `"status":"succeeded"`) {
		t.Fatalf("own operation: %s", raw)
	}
}

func TestPairedKeyRequestExpiresAndDiesWithTheKey(t *testing.T) {
	app, h, manager := pairedApp(t, pairedApprovalConfig())
	key := pairKey(t, app, "operate")
	expired, raw := keyClose(t, app, key, "expired", 1)
	revoked, raw2 := keyClose(t, app, key, "revoked", 2)
	if expired == "" || revoked == "" {
		t.Fatal(raw, raw2)
	}
	record, err := h.Approvals.Store.Get("test-node", "acc", expired)
	if err != nil || record.ExpiresAtMS-record.CreatedAtMS > approval.TTL.Milliseconds() {
		t.Fatalf("request lifetime: %+v (%v)", record, err)
	}
	record.ExpiresAtMS = time.Now().Add(-time.Second).UnixMilli()
	if err := updateApprovalFixture(h.Approvals.Store, record); err != nil {
		t.Fatal(err)
	}
	if got := approveAs(t, app, expired, "approver", liveApprovalPassword); got != http.StatusConflict {
		t.Fatalf("expired approval returned %d", got)
	}
	if status, body := connectCall(t, app, http.MethodPost, "/api/bot/connect/revoke", "trading-admin", "acc",
		map[string]string{"id": key.id}, nil); status != 200 {
		t.Fatalf("revoke %d %s", status, body)
	}
	if got := approveAs(t, app, revoked, "approver", liveApprovalPassword); got != http.StatusForbidden {
		t.Fatalf("approval of a revoked key's request returned %d", got)
	}
	if len(manager.exitIDs()) != 0 {
		t.Fatalf("dispatched %v", manager.exitIDs())
	}
}

func TestPairedKeyNeedsAnAllowlist(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*config.LiveMCPApprovalRule)
	}{
		{"login rule only", func(r *config.LiveMCPApprovalRule) { r.Principal = "trader" }},
		{"creator named", func(r *config.LiveMCPApprovalRule) { r.Principal = "trading-admin" }},
		{"other key", func(r *config.LiveMCPApprovalRule) { r.Principal = config.PairedPrincipal("tk_00000000") }},
		{"action missing", func(r *config.LiveMCPApprovalRule) { r.Actions = []string{"pause_entries"} }},
		{"other account", func(r *config.LiveMCPApprovalRule) { r.Account = "no-manager" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := pairedApprovalConfig()
			tc.edit(&cfg.Approvals.Rules[0])
			app, _, _ := pairedApp(t, cfg)
			id, raw := keyClose(t, app, pairKey(t, app, "operate"), "no-rule", 1)
			if id != "" || !strings.Contains(raw, "not allowlisted") {
				t.Fatalf("unlisted request: %s", raw)
			}
		})
	}
}

func TestPairedKeyRulesAndQuotas(t *testing.T) {
	cfg := pairedApprovalConfig()
	cfg.Approvals.Rules[0].MaxCalls = 1
	app, _, manager := pairedApp(t, cfg)
	first, second := pairKey(t, app, "operate"), pairKey(t, app, "operate")
	if first.id == second.id {
		t.Fatal("expected two keys")
	}
	if id, raw := keyClose(t, app, first, "one", 1); id == "" {
		t.Fatal(raw)
	}
	// The quota of agent:* is one quota: pairing another key does not multiply it.
	if other, raw := keyClose(t, app, second, "two", 2); other != "" || !strings.Contains(raw, "limit") {
		t.Fatalf("second key escaped the shared quota: %s", raw)
	}
	if len(manager.exitIDs()) != 0 {
		t.Fatalf("dispatched %v", manager.exitIDs())
	}
}

func TestPairedKeyOwnRuleWinsAndCreatorMustStayAdmin(t *testing.T) {
	cfg := pairedApprovalConfig()
	app, h, _ := pairedApp(t, cfg)
	key := pairKey(t, app, "operate")
	narrow := cfg.Approvals.Rules[0]
	narrow.Principal, narrow.Actions = key.principal(), []string{"pause_entries"}
	h.Approvals.Policy.Rules = append(h.Approvals.Policy.Rules, narrow)
	if id, raw := keyClose(t, app, key, "narrowed", 1); id != "" || !strings.Contains(raw, "not allowlisted") {
		t.Fatalf("the key's own rule must win: %s", raw)
	}
	h.Approvals.Policy.Rules = h.Approvals.Policy.Rules[:1]
	for _, u := range h.ApiUsers() {
		if u.Username == "trading-admin" {
			u.AccRoles = map[string]string{"acc": "guest"}
		}
	}
	if id, raw := keyClose(t, app, key, "demoted", 1); id != "" {
		t.Fatalf("a demoted creator's key still files requests: %s", raw)
	}
}

// On a real account an unresolved outcome of one key pauses them all, so pairing again does not lift the pause.
func TestPairedKeyUnresolvedOutcomePausesEveryKey(t *testing.T) {
	cfg := realApprovalConfig()
	cfg.Approvals.Rules[0].Principal = config.PairedKeysPrincipal
	app, h, _ := realApprovalApp(t, cfg, realOpts{})
	seedLiveApprovalOrders(h, &liveMCPOrderManager{}, 1, 2)
	first, second := pairKey(t, app, "operate"), pairKey(t, app, "operate")
	id, raw := keyClose(t, app, first, "one", 1)
	if id == "" {
		t.Fatal(raw)
	}
	record, err := h.Approvals.Store.Get("test-node", "acc", id)
	if err != nil {
		t.Fatal(err)
	}
	record.Status = "unknown"
	if err := updateApprovalFixture(h.Approvals.Store, record); err != nil {
		t.Fatal(err)
	}
	if other, raw := keyClose(t, app, second, "two", 2); other != "" || !strings.Contains(raw, "paused") {
		t.Fatalf("a new key lifted the pause: %s", raw)
	}
}

// A person never files under a key's principal, and an administrator still cannot use their own login to ask.
func TestPairedPrincipalIsReservedAndAdminsStillCannotRequest(t *testing.T) {
	app, h, _ := pairedApp(t, pairedApprovalConfig())
	key := pairKey(t, app, "operate")
	cmd := control.RemoteCommand{Action: control.RemoteActionCloseOrder, OrderID: 1}
	for _, who := range []approval.Identity{
		{User: key.principal(), Actor: "x", Account: "acc"},
		{User: "trading-admin", Actor: "x", Account: "acc", KeyID: key.id},
		{User: config.PairedPrincipal("tk_00000000"), Actor: "x", Account: "acc", KeyID: "tk_00000000"},
	} {
		if _, err := h.Approvals.Request(who, "k", cmd); err == nil {
			t.Fatalf("identity %+v filed a request", who)
		}
	}
	session, ctx := liveMCPSession(t, app, "trading-admin", "acc")
	_, failed, raw := callLiveMCP(t, ctx, session, "close_order", map[string]any{"order_id": 1, "idempotency_key": "own"})
	if !failed || !strings.Contains(raw, "not allowlisted") {
		t.Fatalf("an admin login filed a request: %s", raw)
	}
}

// Nothing a key can call changes rules, keys, logins or decisions.
func TestPairedKeyCannotEscalate(t *testing.T) {
	app, _ := installLiveScriptEnv(t).app(t, pairedApprovalConfig())
	key := pairKey(t, app, "trade")
	session, ctx := keySession(t, app, key)
	forbidden := regexp.MustCompile(`approve|reject|verify|password|connect|token|pairing|reset|set_config|apply_config|user|create_script_preauth|resume_script`)
	writes := map[string]bool{}
	for tool, err := range session.Tools(ctx, nil) {
		if err != nil {
			t.Fatal(err)
		}
		if tool.Annotations != nil && !tool.Annotations.ReadOnlyHint {
			writes[tool.Name] = true
			if forbidden.MatchString(tool.Name) {
				t.Fatalf("a key sees the tool %s", tool.Name)
			}
		}
	}
	allowed := map[string]bool{"set_trading_switch": true, "close_order": true, "close_all_orders": true, "force_enter": true,
		"set_job_params": true, "set_job_enabled": true, "trip_kill_switch": true,
		// direct maintenance, operate level and a budget per key: neither places orders nor changes settings
		"refresh_wallet": true, "start_trade_download": true,
		// scripts: storing and dry runs trade nothing; a change needing confirmation and every pre-authorization
		// wait for a person and an approval rule; revoking a rule only lowers privileges
		"put_script": true, "script_run": true, "activate_script": true, "rollback_script": true, "disable_script": true,
		"propose_script_preauth": true, "revoke_script_preauth": true}
	for name := range writes {
		if !allowed[name] {
			t.Fatalf("unreviewed write tool for a key: %s", name)
		}
	}
	if !writes["force_enter"] || !writes["put_script"] {
		t.Fatalf("trade key should see the request tools: %v", writes)
	}
	for _, path := range []string{"/api/bot/connect/code", "/api/bot/connect/revoke", "/api/bot/config_edit_preview",
		"/api/bot/config_edit_apply", "/api/bot/approval/approve", "/api/bot/kill_switch"} {
		status, body := connectCall(t, app, http.MethodPost, path, "", "acc", map[string]any{"password": "mock-admin-password"},
			map[string]string{"Authorization": "Bearer " + key.token})
		if status != http.StatusUnauthorized {
			t.Fatalf("%s with a key returned %d %s", path, status, body)
		}
	}
}

// Writes that need no approval follow the creator too: a key whose creator lost the account or the level only reads.
func TestDemotedCreatorsKeyOnlyReads(t *testing.T) {
	for name, demote := range map[string]func(*config.UserConfig){
		"guest": func(u *config.UserConfig) { u.AccRoles = map[string]string{"acc": "guest"} },
		"level": func(u *config.UserConfig) { u.MCPLevel = "read" },
	} {
		t.Run(name, func(t *testing.T) {
			scripts := installLiveScriptEnv(t)
			app, h := scripts.app(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
			key := pairKey(t, app, "trade")
			for _, u := range h.ApiUsers() {
				if u.Username == "trading-admin" {
					demote(u)
				}
			}
			session, ctx := keySession(t, app, key)
			for tool, err := range session.Tools(ctx, nil) {
				if err != nil {
					t.Fatal(err)
				}
				if tool.Annotations == nil || !tool.Annotations.ReadOnlyHint {
					t.Errorf("write tool %s offered", tool.Name)
				}
			}
			for tool, args := range map[string]map[string]any{
				"put_script":       {"name": "al", "source": liveAlertSrc, "idempotency_key": "1"},
				"disable_script":   {"name": "al", "idempotency_key": "2"},
				"trip_kill_switch": {"reason": "no"},
				"refresh_wallet":   {},
			} {
				if _, failed, raw := callLiveMCP(t, ctx, session, tool, args); !failed {
					t.Errorf("%s ran: %s", tool, raw)
				}
			}
			if h.Deps.Kill.Tripped() {
				t.Fatal("the kill switch was tripped")
			}
		})
	}
}

func TestPairedKeyRevokedAfterApproval(t *testing.T) {
	for _, when := range []string{"before the decision", "during dispatch"} {
		t.Run(when, func(t *testing.T) {
			app, h := liveMCPTestApp(t, pairedApprovalConfig())
			var key pairedKey
			revoke := func() {
				st, err := h.ConnectService().Store()
				if err == nil {
					err = st.Revoke(pairing.Creator{Name: "trading-admin", Human: true}, key.id)
				}
				if err != nil {
					t.Error(err)
				}
			}
			manager := &liveMCPOrderManager{}
			if when == "during dispatch" {
				manager.onExit = func(order *ormo.InOutOrder, _ *strat.ExitReq) {
					if order.ID == 1 {
						revoke()
					}
				}
			}
			seedLiveApprovalOrders(h, manager, 1, 2)
			key = pairKey(t, app, "trade")
			session, ctx := keySession(t, app, key)
			_, failed, raw := callLiveMCP(t, ctx, session, "close_all_orders", map[string]any{"idempotency_key": "all"})
			if failed {
				t.Fatal(raw)
			}
			id, _ := liveApprovalCreation(t, raw)
			if when != "during dispatch" {
				revoke()
				if got := approveAs(t, app, id, "approver", liveApprovalPassword); got == http.StatusOK || got == http.StatusAccepted {
					t.Fatalf("approved a revoked key's request: %d", got)
				}
				if exits := manager.exitIDs(); len(exits) != 0 {
					t.Fatalf("executed %v", exits)
				}
				return
			}
			if got := approveAs(t, app, id, "approver", liveApprovalPassword); got != http.StatusOK && got != http.StatusAccepted {
				t.Fatalf("approve returned %d", got)
			}
			record := waitLiveApproval(t, app, id)
			if exits := manager.exitIDs(); !slices.Equal(exits, []int64{1}) || record["status"] != "partial" || record["reason"] != "authorization_changed" {
				t.Fatalf("receipt %+v exits %v", record, exits)
			}
		})
	}
}

// Under one rule for all keys, one key cannot use up the slots and calls the others share.
func TestPairedKeyShareOfTheSharedRule(t *testing.T) {
	app, _, _ := pairedApp(t, pairedApprovalConfig())
	first, second := pairKey(t, app, "operate"), pairKey(t, app, "operate")
	for i := range 4 {
		if id, raw := keyClose(t, app, first, fmt.Sprint("f", i), 1); id == "" {
			t.Fatal(raw)
		}
	}
	if id, raw := keyClose(t, app, first, "f4", 1); id != "" {
		t.Fatalf("a fifth pending request was filed: %s", raw)
	}
	id, raw := keyClose(t, app, second, "s0", 2)
	if id == "" {
		t.Fatalf("another key is blocked: %s", raw)
	}
}
