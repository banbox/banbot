package live

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/banbox/banbot/biz"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

type approvalNoteLog struct {
	mu     sync.Mutex
	events []string
	all    []map[string]any
}

func (n *approvalNoteLog) add(msg map[string]any) {
	n.mu.Lock()
	defer n.mu.Unlock()
	event, _ := msg["event"].(string)
	n.events = append(n.events, event)
	n.all = append(n.all, msg)
	for _, secret := range []string{liveApprovalPassword, "requester-password", "mock-admin-password", liveMCPSecret} {
		if raw, _ := json.Marshal(msg); strings.Contains(string(raw), secret) {
			panic("notification leaked a credential")
		}
	}
}

// Notify implements notify.Notifier for the runtime under test.
func (n *approvalNoteLog) Notify(_ context.Context, m notify.Message) error {
	n.add(m.Values())
	return nil
}

func (n *approvalNoteLog) has(event string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, e := range n.events {
		if e == event {
			return true
		}
	}
	return false
}

func (n *approvalNoteLog) waitFor(t *testing.T, event string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if n.has(event) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	t.Fatalf("notification %q missing, got %v", event, n.events)
}

type realOpts struct {
	dir             string
	extraTradable   bool
	paperRuntime    bool
	skipApprovalsOn bool
	bind            func(*biz.RuntimeDeps)
}

func realApprovalConfig() config.LiveMCPConfig {
	cfg := liveApprovalTestConfig()
	cfg.AllowRealAccount = true
	rule := &cfg.Approvals.Rules[0]
	rule.Actions = []string{"close_order", "close_all_orders", "pause_entries", "resume_entries", "force_enter", "set_job_params", "enable_job", "disable_job"}
	rule.MaxOrder = map[string]float64{"USDT": 1000, "legal": 1000}
	rule.MaxCumulative = map[string]float64{"USDT": 5000, "legal": 5000}
	rule.DailyMaxCalls = 50
	rule.DailyMaxNotional = map[string]float64{"USDT": 10000, "legal": 10000}
	rule.ValidUntil = time.Now().Add(7 * 24 * time.Hour).Format(time.RFC3339)
	return cfg
}

// realApprovalApp builds the dashboard on a runtime labelled as a real account.
func realApprovalApp(t *testing.T, cfg config.LiveMCPConfig, opts realOpts) (*fiber.App, *apiHandlers, *approvalNoteLog) {
	t.Helper()
	if opts.dir == "" {
		opts.dir = t.TempDir()
	}
	deps := testHandlerDeps(t)
	if opts.bind != nil {
		opts.bind(deps)
	}
	deps.Core.SetMode(core.ModeLive)
	if opts.paperRuntime {
		deps.Core.SetEnv(core.EnvDryRun)
	} else {
		deps.Core.SetEnv(core.EnvProd)
	}
	deps.Market = marketstate.NewMarketState()
	deps.Accounts.Map()["blocked"] = &config.AccountConfig{NoTrade: true}
	if opts.extraTradable {
		deps.Accounts.Map()["second"] = &config.AccountConfig{}
	}
	roles := map[string]string{"acc": "guest", "blocked": "guest"}
	deps.Config = config.NewSpecWithDirs(&config.Config{
		Name: "mcp-real-test", Accounts: deps.AccountConfigs(),
		APIServer: &config.APIServerConfig{
			JWTSecretKey: liveMCPSecret, MCP: cfg,
			Users: []*config.UserConfig{
				{Username: "reader", Password: "private-password", AccRoles: roles},
				{Username: "operator", MCPLevel: "operate", AccRoles: roles},
				{Username: "trader", Password: "requester-password", MCPLevel: "trade", AccRoles: roles},
				{Username: "trading-admin", Password: "mock-admin-password", MCPLevel: "trade", AccRoles: map[string]string{"acc": "admin"}},
				{Username: "approver", Password: liveApprovalPassword, AccRoles: map[string]string{"acc": "admin"}},
				{Username: "second-admin", Password: "second-admin-password", AccRoles: map[string]string{"acc": "admin"}},
				{Username: "desk", Password: "desk-password", AccRoles: map[string]string{"acc": "operate"}},
			},
		},
	}, opts.dir, "")
	notes := &approvalNoteLog{}
	deps.Notifications = notes
	h := newAPIHandlers(deps)
	h.InitApprovals(cfg)
	t.Cleanup(h.StopKillSwitchPersistence)
	if h.Approvals != nil && h.Approvals.Store != nil {
		t.Cleanup(h.Approvals.Close)
	}
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	auth := h.AuthMiddleware(liveMCPSecret)
	h.RegApiBiz(app.Group("/api/bot", auth))
	h.regMCP(app, auth, cfg, nil)
	h.regMCPShared(app, cfg)
	return app, h, notes
}

func jsonRequest(t *testing.T, app *fiber.App, method, path, user string, body map[string]any) (int, map[string]any, string) {
	t.Helper()
	var reader *strings.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		reader = strings.NewReader(string(raw))
	} else {
		reader = strings.NewReader("")
	}
	req := httptest.NewRequest(method, path, reader)
	if user != "" {
		req.Header.Set("X-Authorization", "Bearer "+liveMCPToken(t, user))
	}
	req.Header.Set("X-Account", "acc")
	req.Header.Set("Content-Type", "application/json")
	resp, err := app.Test(req, 120000)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var raw strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(buf)
		raw.Write(buf[:n])
		if err != nil {
			break
		}
	}
	var parsed map[string]any
	_ = json.Unmarshal([]byte(raw.String()), &parsed)
	return resp.StatusCode, parsed, raw.String()
}

func approveAs(t *testing.T, app *fiber.App, id, user, password string) int {
	t.Helper()
	status, _ := liveApprovalRequest(t, app, http.MethodPost, "/"+id+"/approve", user, "acc", password)
	return status
}

// requestClose asks for a close through MCP and returns the approval id ("" when refused).
func requestClose(t *testing.T, app *fiber.App, key string, orderID int) (string, string) {
	t.Helper()
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	args := map[string]any{"idempotency_key": key}
	tool := "close_all_orders"
	if orderID > 0 {
		tool, args["order_id"] = "close_order", orderID
	}
	_, failed, raw := callLiveMCP(t, ctx, session, tool, args)
	if failed {
		return "", raw
	}
	id, _ := liveApprovalCreation(t, raw)
	return id, raw
}

func TestRealApprovalsDefaultOff(t *testing.T) {
	cfg := realApprovalConfig()
	cfg.AllowRealAccount = false
	app, h, _ := realApprovalApp(t, cfg, realOpts{})
	if h.Approvals != nil || h.ApprovalEnvOK() {
		t.Fatal("approvals must stay off on a real account unless allow_real_account is set")
	}
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1)
	id, raw := requestClose(t, app, "k1", 1)
	if id != "" || len(manager.exitIDs()) != 0 {
		t.Fatalf("a real account accepted an approval request while closed: %s", raw)
	}
	status, _ := liveApprovalRequest(t, app, http.MethodGet, "", "approver", "acc", "")
	if status != http.StatusOK {
		t.Fatalf("list status %d", status)
	}
	if h.Remote.CanOperate("acc") && h.ApprovalEnvOK() {
		t.Fatal("gate opened")
	}
	// Paper runtimes are untouched by the new switch.
	_, paper, _ := realApprovalApp(t, cfg, realOpts{paperRuntime: true})
	if paper.Approvals == nil || paper.Approvals.Real {
		t.Fatal("dry_run approvals must still work without allow_real_account")
	}
}

func TestRealApprovalsPrerequisites(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg  func(*config.LiveMCPConfig)
		opts realOpts
	}{
		"second tradable account": {func(*config.LiveMCPConfig) {}, realOpts{extraTradable: true}},
		"approvals disabled":      {func(c *config.LiveMCPConfig) { c.Approvals.Enable = false }, realOpts{}},
		"mcp disabled":            {func(c *config.LiveMCPConfig) { c.Enable = false }, realOpts{}},
		"bad node":                {func(c *config.LiveMCPConfig) { c.Approvals.Node = "bad node!" }, realOpts{}},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := realApprovalConfig()
			tc.cfg(&cfg)
			_, h, _ := realApprovalApp(t, cfg, tc.opts)
			if h.Approvals != nil || h.ApprovalEnvOK() {
				t.Fatal("real account approvals opened with an unmet prerequisite")
			}
		})
	}
}

func TestRealApprovalRulesAreRejectedWithoutHardLimits(t *testing.T) {
	now := time.Now()
	for name, mutate := range map[string]func(*config.LiveMCPApprovalRule){
		"no max_order":       func(r *config.LiveMCPApprovalRule) { r.MaxOrder = nil },
		"no daily notional":  func(r *config.LiveMCPApprovalRule) { r.DailyMaxNotional = nil },
		"no daily calls":     func(r *config.LiveMCPApprovalRule) { r.DailyMaxCalls = 0 },
		"no valid_until":     func(r *config.LiveMCPApprovalRule) { r.ValidUntil = "" },
		"valid_until past":   func(r *config.LiveMCPApprovalRule) { r.ValidUntil = now.Add(-time.Hour).Format(time.RFC3339) },
		"valid_until 31d":    func(r *config.LiveMCPApprovalRule) { r.ValidUntil = now.Add(31 * 24 * time.Hour).Format(time.RFC3339) },
		"foreign account":    func(r *config.LiveMCPApprovalRule) { r.Account = "other" },
		"reduce_only + open": func(r *config.LiveMCPApprovalRule) { r.ReduceOnly = true },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := realApprovalConfig()
			mutate(&cfg.Approvals.Rules[0])
			_, h, _ := realApprovalApp(t, cfg, realOpts{})
			if h.Approvals != nil {
				t.Fatalf("an incomplete rule was loaded on a real account: %+v", h.Approvals.Policy.Rules)
			}
		})
	}
	// One good rule survives next to a rejected one.
	cfg := realApprovalConfig()
	bad := cfg.Approvals.Rules[0]
	bad.Principal, bad.DailyMaxCalls = "other-agent", 0
	cfg.Approvals.Rules = append(cfg.Approvals.Rules, bad)
	_, h, _ := realApprovalApp(t, cfg, realOpts{})
	if h.Approvals == nil || len(h.Approvals.Policy.Rules) != 1 || h.Approvals.Policy.Rules[0].Principal != "trader" {
		t.Fatal("expected only the complete rule to load")
	}
}

func TestRealApprovalLifecycleNotificationsAndSlippage(t *testing.T) {
	app, h, notes := realApprovalApp(t, realApprovalConfig(), realOpts{})
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1)
	id, raw := requestClose(t, app, "life", 1)
	if id == "" {
		t.Fatal(raw)
	}
	preview := getLiveApproval(t, app, id)["preview"].(map[string]any)
	notional := preview["notional"].(map[string]any)["USDT"].(float64)
	if notional < 100.49 || notional > 100.51 {
		t.Fatalf("preview notional %v must include the default 0.5%% slippage buffer on top of 100", notional)
	}
	notes.waitFor(t, "requested")
	if got := approveAs(t, app, id, "approver", "wrong-password"); got != http.StatusUnauthorized || len(manager.exitIDs()) != 0 {
		t.Fatalf("wrong password returned %d", got)
	}
	if got := approveAs(t, app, id, "trader", "requester-password"); got != http.StatusForbidden {
		t.Fatalf("a non admin approved: %d", got)
	}
	if got := approveAs(t, app, id, "approver", liveApprovalPassword); got != http.StatusOK && got != http.StatusAccepted {
		t.Fatalf("approve returned %d", got)
	}
	record := waitLiveApproval(t, app, id)
	if record["status"] != "succeeded" || len(manager.exitIDs()) != 1 {
		t.Fatalf("record %+v exits %v", record, manager.exitIDs())
	}
	if got := approveAs(t, app, id, "approver", liveApprovalPassword); got != http.StatusConflict {
		t.Fatalf("double approval returned %d", got)
	}
	notes.waitFor(t, "approved")
	notes.waitFor(t, "dispatch_succeeded")
	if len(manager.exitIDs()) != 1 {
		t.Fatal("double approval dispatched twice")
	}
	status, body := liveApprovalRequest(t, app, http.MethodGet, "", "approver", "acc", "")
	list := liveApprovalJSON(t, body)
	if status != http.StatusOK || list["real_account"] != true || list["enabled"] != true {
		t.Fatalf("list flags: %s", body)
	}
}

func TestRealApprovalSelfApprovalAndExpiry(t *testing.T) {
	app, h, _ := realApprovalApp(t, realApprovalConfig(), realOpts{})
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1, 2)
	id, raw := requestClose(t, app, "self", 1)
	if id == "" {
		t.Fatal(raw)
	}
	// The applicant cannot approve their own request even if they also hold an admin login.
	record, err := h.Approvals.Store.Get("test-node", "acc", id)
	if err != nil {
		t.Fatal(err)
	}
	record.Applicant = "approver"
	if err := updateApprovalFixture(h.Approvals.Store, record); err != nil {
		t.Fatal(err)
	}
	if got := approveAs(t, app, id, "approver", liveApprovalPassword); got != http.StatusForbidden {
		t.Fatalf("self approval returned %d", got)
	}
	id2, raw := requestClose(t, app, "expire", 2)
	if id2 == "" {
		t.Fatal(raw)
	}
	record, _ = h.Approvals.Store.Get("test-node", "acc", id2)
	record.ExpiresAtMS = time.Now().Add(-time.Second).UnixMilli()
	if err := updateApprovalFixture(h.Approvals.Store, record); err != nil {
		t.Fatal(err)
	}
	if got := approveAs(t, app, id2, "approver", liveApprovalPassword); got != http.StatusConflict || len(manager.exitIDs()) != 0 {
		t.Fatalf("expired approval returned %d, exits %v", got, manager.exitIDs())
	}
}

func TestRealApprovalRuleLimits(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate func(*config.LiveMCPApprovalRule)
		want   string
	}{
		"per order limit counts slippage": {func(r *config.LiveMCPApprovalRule) { r.MaxOrder["USDT"] = 100.2 }, "order_limit"},
		"cumulative":                      {func(r *config.LiveMCPApprovalRule) { r.MaxCumulative["USDT"] = 100.2 }, "cumulative_limit"},
		"daily notional single request":   {func(r *config.LiveMCPApprovalRule) { r.DailyMaxNotional["USDT"] = 100.2 }, "daily_limit"},
		"pair outside whitelist":          {func(r *config.LiveMCPApprovalRule) { r.Pairs = []string{"BTC/USDT"} }, "pair_not_allowed"},
		"symbol outside allow_symbols":    {func(r *config.LiveMCPApprovalRule) { r.AllowSymbols = []string{"BTC/USDT"} }, "symbol_not_allowed"},
		"strategy outside whitelist":      {func(r *config.LiveMCPApprovalRule) { r.Strategies = []string{"other"} }, "strategy_not_allowed"},
		"before valid_from":               {func(r *config.LiveMCPApprovalRule) { r.ValidFrom = time.Now().Add(time.Hour).Format(time.RFC3339) }, "rule_not_active"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := realApprovalConfig()
			tc.mutate(&cfg.Approvals.Rules[0])
			app, h, notes := realApprovalApp(t, cfg, realOpts{})
			manager := &liveMCPOrderManager{}
			seedLiveApprovalOrders(h, manager, 1)
			id, raw := requestClose(t, app, "limit", 1)
			if id != "" || !strings.Contains(raw, tc.want) || len(manager.exitIDs()) != 0 {
				t.Fatalf("expected %s refusal, got %q %s", tc.want, id, raw)
			}
			notes.waitFor(t, "rule_limit")
		})
	}
}

func TestRealApprovalDailyQuotas(t *testing.T) {
	t.Run("daily calls", func(t *testing.T) {
		cfg := realApprovalConfig()
		cfg.Approvals.Rules[0].DailyMaxCalls = 1
		app, h, notes := realApprovalApp(t, cfg, realOpts{})
		manager := &liveMCPOrderManager{}
		seedLiveApprovalOrders(h, manager, 1, 2)
		first, _ := requestClose(t, app, "d1", 1)
		second, _ := requestClose(t, app, "d2", 2)
		if got := approveAs(t, app, first, "approver", liveApprovalPassword); got != http.StatusOK {
			t.Fatalf("first approve %d", got)
		}
		waitLiveApproval(t, app, first)
		if got := approveAs(t, app, second, "approver", liveApprovalPassword); got != http.StatusTooManyRequests {
			t.Fatalf("second approve after the daily call limit returned %d", got)
		}
		notes.waitFor(t, "rule_limit")
		if len(manager.exitIDs()) != 1 {
			t.Fatalf("exits %v", manager.exitIDs())
		}
	})
	t.Run("daily notional", func(t *testing.T) {
		cfg := realApprovalConfig()
		cfg.Approvals.Rules[0].DailyMaxNotional["USDT"] = 150
		app, h, _ := realApprovalApp(t, cfg, realOpts{})
		manager := &liveMCPOrderManager{}
		seedLiveApprovalOrders(h, manager, 1, 2)
		first, _ := requestClose(t, app, "n1", 1)
		second, _ := requestClose(t, app, "n2", 2)
		if got := approveAs(t, app, first, "approver", liveApprovalPassword); got != http.StatusOK {
			t.Fatalf("first approve %d", got)
		}
		waitLiveApproval(t, app, first)
		if got := approveAs(t, app, second, "approver", liveApprovalPassword); got != http.StatusTooManyRequests {
			t.Fatalf("second approve above the daily notional returned %d", got)
		}
	})
	t.Run("concurrent claims cannot overshoot", func(t *testing.T) {
		// Every claim runs in the same IMMEDIATE transaction that counts the day, so racing claims cannot pass together.
		store := openTestApprovalJournal(t, t.TempDir())
		limits := approval.DispatchLimits{DailyCalls: 2, DailyNotional: map[string]float64{"USDT": 1000}}
		var records []approval.Record
		for i := 0; i < 8; i++ {
			record := journalApprovalFixture("e000000000000000000000000000000" + string(rune('0'+i)))
			record.Node, record.Account = "n", "acc"
			records = append(records, createJournalFixture(t, store, record))
		}
		var wg sync.WaitGroup
		errs := make([]error, len(records))
		for i, record := range records {
			wg.Add(1)
			go func() {
				defer wg.Done()
				record.Status = "dispatching"
				errs[i] = store.Transition(record, "pending", &limits)
			}()
		}
		wg.Wait()
		granted := 0
		for _, err := range errs {
			if err == nil {
				granted++
			} else if !errors.Is(err, approval.ErrDaily) {
				t.Fatalf("unexpected error %v", err)
			}
		}
		if granted != 2 {
			t.Fatalf("daily_max_calls=2 granted %d claims", granted)
		}
	})
	t.Run("same approval approved concurrently dispatches once", func(t *testing.T) {
		app, h, _ := realApprovalApp(t, realApprovalConfig(), realOpts{})
		manager := &liveMCPOrderManager{}
		seedLiveApprovalOrders(h, manager, 1)
		id, _ := requestClose(t, app, "same", 1)
		var wg sync.WaitGroup
		codes := make([]int, 6)
		for i := range codes {
			wg.Add(1)
			go func() {
				defer wg.Done()
				codes[i] = approveAs(t, app, id, "approver", liveApprovalPassword)
			}()
		}
		wg.Wait()
		waitLiveApproval(t, app, id)
		if len(manager.exitIDs()) != 1 {
			t.Fatalf("one approval dispatched %d times (codes %v)", len(manager.exitIDs()), codes)
		}
	})
}

func TestRealApprovalDailyQuotaReleasesNonExecuted(t *testing.T) {
	store := openTestApprovalJournal(t, t.TempDir())
	now := time.Now()
	limits := approval.DispatchLimits{DailyCalls: 1, DailyNotional: map[string]float64{"USDT": 10}}
	claim := func(id, status string, notional float64) error {
		record := journalApprovalFixture(id)
		record.Node, record.Account = "n", "acc"
		record.Preview.Notional = map[string]float64{"USDT": notional}
		record = createJournalFixture(t, store, record)
		record.Status = "dispatching"
		err := store.Transition(record, "pending", &limits)
		if err == nil && status != "dispatching" {
			record.Status = status
			err = store.Transition(record, "dispatching", nil)
		}
		return err
	}
	if err := claim("a0000000000000000000000000000001", "failed", 8); err != nil {
		t.Fatal(err)
	}
	// The failed (not executed) dispatch releases its call and notional.
	if err := claim("a0000000000000000000000000000002", "dispatching", 8); err != nil {
		t.Fatalf("a failed dispatch kept its daily quota: %v", err)
	}
	// An unresolved dispatching claim keeps the quota charged.
	if err := claim("a0000000000000000000000000000003", "dispatching", 1); err == nil || !strings.Contains(err.Error(), "daily") {
		t.Fatalf("unresolved dispatch released its quota: %v", err)
	}
	_ = now
}

func TestApprovalViolationRules(t *testing.T) {
	rule := &config.LiveMCPApprovalRule{
		Pairs: []string{"ETH/USDT"}, Strategies: []string{"s"},
		MaxOrder: map[string]float64{"USDT": 100}, MaxCumulative: map[string]float64{"USDT": 500},
		AllowParams: map[string]config.ParamRange{"size": {Min: 1, Max: 3}},
	}
	target := func(n float64) approval.Preview {
		return approval.Preview{Targets: []approval.Target{{Pair: "ETH/USDT", Strategy: "s", Currency: "USDT", Notional: n}},
			Notional: map[string]float64{"USDT": n}}
	}
	now := time.Now()
	if v := approval.Violation(rule, "close_order", target(50), now); v != "" {
		t.Fatalf("clean preview refused: %s", v)
	}
	rule.ReduceOnly = true
	if v := approval.Violation(rule, "force_enter", target(50), now); v != "reduce_only" {
		t.Fatalf("reduce_only must refuse entries, got %q", v)
	}
	if v := approval.Violation(rule, "close_order", target(50), now); v != "" {
		t.Fatalf("reduce_only must allow closes, got %q", v)
	}
	rule.ReduceOnly = false
	p := target(10)
	p.Parameters.Params = map[string]float64{"size": 2}
	if v := approval.Violation(rule, "set_job_params", p, now); v != "" {
		t.Fatalf("in-range param refused: %s", v)
	}
	p.Parameters.Params = map[string]float64{"size": 9}
	if v := approval.Violation(rule, "set_job_params", p, now); v != "param_range" {
		t.Fatalf("out of range param: %q", v)
	}
	p.Parameters.Params = map[string]float64{"leverage": 2}
	if v := approval.Violation(rule, "set_job_params", p, now); v != "param_not_allowed" {
		t.Fatalf("unlisted param: %q", v)
	}
	if v := approval.Violation(nil, "close_order", p, now); v != "no_rule" {
		t.Fatalf("nil rule: %q", v)
	}
}

func TestRealApprovalRechecksLatestPriceBeforeDispatch(t *testing.T) {
	app, h, _ := realApprovalApp(t, realApprovalConfig(), realOpts{})
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1)
	id, raw := requestClose(t, app, "price", 1)
	if id == "" {
		t.Fatal(raw)
	}
	// The market moves 4% before the admin approves: the notional now exceeds what was approved.
	h.Deps.Market.Prices.SetPriceAt(h.NowMS(), h.Deps.Symbols.BySID(7), 26, 26)
	if got := approveAs(t, app, id, "approver", liveApprovalPassword); got != http.StatusConflict || len(manager.exitIDs()) != 0 {
		t.Fatalf("price move returned %d, exits %v", got, manager.exitIDs())
	}
	if record := getLiveApproval(t, app, id); record["status"] != "stale" {
		t.Fatalf("record %+v", record)
	}
}

func TestRealKillSwitchLifecycle(t *testing.T) {
	dir := t.TempDir()
	app, h, notes := realApprovalApp(t, realApprovalConfig(), realOpts{dir: dir})
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1, 2, 3)
	pending, raw := requestClose(t, app, "pre-trip", 1)
	if pending == "" {
		t.Fatal(raw)
	}
	const path = "/api/bot/kill_switch"
	if status, _, _ := jsonRequest(t, app, http.MethodGet, path, "trader", nil); status != http.StatusUnauthorized && status != http.StatusOK {
		t.Fatalf("GET status %d", status)
	}
	status, view, body := jsonRequest(t, app, http.MethodGet, path, "approver", nil)
	if status != http.StatusOK || view["on"] != false || view["can_reset"] != true || view["real_account"] != true {
		t.Fatalf("GET %d %s", status, body)
	}
	// A reader (no write role) may not trip; an operator role may.
	if status, _, _ := jsonRequest(t, app, http.MethodPost, path, "reader", map[string]any{"action": "trip"}); status != http.StatusForbidden {
		t.Fatalf("reader trip returned %d", status)
	}
	if status, _, body := jsonRequest(t, app, http.MethodPost, path, "desk", map[string]any{"action": "trip", "reason": "price looks wrong"}); status != http.StatusOK {
		t.Fatalf("operator trip returned %d %s", status, body)
	}
	if !h.Deps.Kill.Tripped() || h.Deps.Kill.State().Reason != "price looks wrong" || h.Deps.Kill.State().By != "desk" {
		t.Fatalf("state %+v", h.Deps.Kill.State())
	}
	notes.waitFor(t, "kill_switch_tripped")
	assertKillAudit(t, h, control.RemoteSourceWeb, "desk", "tripped")
	if _, err := os.Stat(filepath.Join(dir, control.KillSwitchFile)); err != nil {
		t.Fatalf("trip was not persisted: %v", err)
	}
	// Agent writes are refused, pending approvals cannot be approved, the list reports it.
	if id, raw := requestClose(t, app, "post-trip", 2); id != "" || !strings.Contains(raw, "kill") {
		t.Fatalf("a write was accepted while tripped: %s", raw)
	}
	if got := approveAs(t, app, pending, "approver", liveApprovalPassword); got != http.StatusLocked || len(manager.exitIDs()) != 0 {
		t.Fatalf("approving while tripped returned %d", got)
	}
	// A human still reduces risk through the dashboard.
	status, _, body = jsonRequest(t, app, http.MethodPost, "/api/bot/exit_order", "trading-admin", map[string]any{"order_id": "3"})
	if status != http.StatusOK || !strings.Contains(body, `"closeNum":1`) || len(manager.exitIDs()) != 1 {
		t.Fatalf("manual close blocked by the kill switch: %d %s exits=%v", status, body, manager.exitIDs())
	}
	// Reset: admin only, with the password.
	if status, _, _ := jsonRequest(t, app, http.MethodPost, path, "desk", map[string]any{"action": "reset", "password": "desk-password"}); status != http.StatusForbidden {
		t.Fatalf("non admin reset returned %d", status)
	}
	if status, _, _ := jsonRequest(t, app, http.MethodPost, path, "approver", map[string]any{"action": "reset", "password": "wrong"}); status != http.StatusUnauthorized {
		t.Fatalf("wrong password reset returned %d", status)
	}
	if status, _, _ := jsonRequest(t, app, http.MethodPost, path, "approver", map[string]any{"action": "reset"}); status != http.StatusBadRequest {
		t.Fatalf("reset without password returned %d", status)
	}
	if !h.Deps.Kill.Tripped() {
		t.Fatal("a failed reset cleared the switch")
	}
	if status, _, body := jsonRequest(t, app, http.MethodPost, path, "approver", map[string]any{"action": "reset", "password": liveApprovalPassword}); status != http.StatusOK {
		t.Fatalf("reset returned %d %s", status, body)
	}
	notes.waitFor(t, "kill_switch_reset")
	assertKillAudit(t, h, control.RemoteSourceWeb, "approver", "reset")
	if h.Deps.Kill.Tripped() {
		t.Fatal("reset did not clear the switch")
	}
	if status, _, _ := jsonRequest(t, app, http.MethodPost, path, "approver", map[string]any{"action": "explode"}); status != http.StatusBadRequest {
		t.Fatalf("unknown action returned %d", status)
	}
}

func TestRealKillSwitchSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	_, first, _ := realApprovalApp(t, realApprovalConfig(), realOpts{dir: dir})
	first.Deps.Kill.Trip("overnight loss", "agent")
	first.StopKillSwitchPersistence()
	// A second boot on the same data directory is a fresh process: its own, untripped kill switch.
	deps := testHandlerDeps(t)
	h := newAPIHandlers(deps)
	deps.Config = config.NewSpecWithDirs(&config.Config{Accounts: deps.AccountConfigs(), APIServer: &config.APIServerConfig{}}, dir, "")
	if deps.Kill.Tripped() {
		t.Fatal("setup: a fresh process starts untripped")
	}
	h.InitKillSwitch()
	t.Cleanup(h.StopKillSwitchPersistence)
	if !deps.Kill.Tripped() || deps.Kill.State().Reason != "overnight loss" {
		t.Fatalf("the restarted process forgot the kill switch: %+v", deps.Kill.State())
	}
}

func TestRealKillSwitchBlockedConfigAndMarker(t *testing.T) {
	cfg := realApprovalConfig()
	cfg.Approvals.Blocked = true
	app, h, _ := realApprovalApp(t, cfg, realOpts{})
	if !h.Deps.Kill.Tripped() || h.Deps.Kill.State().Reason != "approvals_blocked" {
		t.Fatalf("blocked config must trip the switch on a real account: %+v", h.Deps.Kill.State())
	}
	// Reset is refused while the block config remains.
	if status, _, _ := jsonRequest(t, app, http.MethodPost, "/api/bot/kill_switch", "approver", map[string]any{"action": "reset", "password": liveApprovalPassword}); status != http.StatusConflict {
		t.Fatalf("reset with blocked config returned %d", status)
	}

	app, h, _ = realApprovalApp(t, realApprovalConfig(), realOpts{})
	if h.Deps.Kill.Tripped() {
		t.Fatal("setup")
	}
	if err := os.WriteFile(h.Approvals.BlockFile(), nil, 0600); err != nil {
		t.Fatal(err)
	}
	h.SyncBlockMarker()
	if !h.Deps.Kill.Tripped() {
		t.Fatal("marker file did not trip the kill switch")
	}
	if status, _, _ := jsonRequest(t, app, http.MethodPost, "/api/bot/kill_switch", "approver", map[string]any{"action": "reset", "password": liveApprovalPassword}); status != http.StatusConflict {
		t.Fatalf("reset with marker returned %d", status)
	}
	if err := os.Remove(h.Approvals.BlockFile()); err != nil {
		t.Fatal(err)
	}
	if status, _, body := jsonRequest(t, app, http.MethodPost, "/api/bot/kill_switch", "approver", map[string]any{"action": "reset", "password": liveApprovalPassword}); status != http.StatusOK {
		t.Fatalf("reset after removing the marker returned %d %s", status, body)
	}
}

func TestRealKillSwitchTrippedMidDispatch(t *testing.T) {
	app, h, _ := realApprovalApp(t, realApprovalConfig(), realOpts{})
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1, 2, 3)
	manager.onExit = func(*ormo.InOutOrder, *strat.ExitReq) { h.Deps.Kill.Trip("trip during close_all", "agent") }
	id, raw := requestClose(t, app, "mid", 0)
	if id == "" {
		t.Fatal(raw)
	}
	if got := approveAs(t, app, id, "approver", liveApprovalPassword); got != http.StatusOK {
		t.Fatalf("approve %d", got)
	}
	record := waitLiveApproval(t, app, id)
	if len(manager.exitIDs()) != 1 || record["status"] == "succeeded" {
		t.Fatalf("remaining closes ran after the kill switch tripped: exits %v record %+v", manager.exitIDs(), record)
	}
}

func TestMCPKillSwitchTools(t *testing.T) {
	app, h, notes := realApprovalApp(t, realApprovalConfig(), realOpts{})
	operator, ctx := liveMCPSession(t, app, "operator", "acc")
	list, err := operator.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, tool := range list.Tools {
		names[tool.Name] = true
	}
	if !names["get_kill_switch"] || !names["trip_kill_switch"] || names["reset_kill_switch"] {
		t.Fatalf("tools %v: Agents may read and trip but never reset", names)
	}
	_, failed, raw := callLiveMCP(t, ctx, operator, "get_kill_switch", nil)
	if failed || !strings.Contains(raw, `"on":false`) {
		t.Fatal(raw)
	}
	_, failed, raw = callLiveMCP(t, ctx, operator, "trip_kill_switch", map[string]any{"reason": ""})
	if !failed || h.Deps.Kill.Tripped() {
		t.Fatalf("empty reason accepted: %s", raw)
	}
	_, failed, raw = callLiveMCP(t, ctx, operator, "trip_kill_switch", map[string]any{"reason": "unexpected fills"})
	if failed || !h.Deps.Kill.Tripped() || h.Deps.Kill.State().By != "operator/test-client" || !strings.Contains(raw, "human admin") {
		t.Fatalf("trip failed: %s %+v", raw, h.Deps.Kill.State())
	}
	notes.waitFor(t, "kill_switch_tripped")
	assertKillAudit(t, h, control.RemoteSourceMCP, "operator/test-client", "tripped")
	reader, readerCtx := liveMCPSession(t, app, "reader", "acc")
	rl, _ := reader.ListTools(readerCtx, nil)
	for _, tool := range rl.Tools {
		if tool.Name == "trip_kill_switch" {
			t.Fatal("a read-only principal can trip the switch")
		}
	}
}

func TestRealUnknownDispatchPausesPrincipal(t *testing.T) {
	app, h, notes := realApprovalApp(t, realApprovalConfig(), realOpts{})
	manager := &liveMCPOrderManager{fail: true}
	seedLiveApprovalOrders(h, manager, 1, 2)
	first, raw := requestClose(t, app, "u1", 1)
	if first == "" {
		t.Fatal(raw)
	}
	waitingAfter, _ := requestClose(t, app, "u2", 2)
	if got := approveAs(t, app, first, "approver", liveApprovalPassword); got != http.StatusOK {
		t.Fatalf("approve %d", got)
	}
	record := waitLiveApproval(t, app, first)
	if record["status"] != "unknown" {
		t.Fatalf("expected an unknown outcome, got %+v", record)
	}
	notes.waitFor(t, "unknown")
	// The principal is paused: no new request, no approval of the one already waiting.
	if id, raw := requestClose(t, app, "u3", 1); id != "" || !strings.Contains(raw, "paused") {
		t.Fatalf("a paused principal created a request: %s", raw)
	}
	if got := approveAs(t, app, waitingAfter, "approver", liveApprovalPassword); got != http.StatusLocked {
		t.Fatalf("approving for a paused principal returned %d", got)
	}
	// Reconciliation finds no order evidence and keeps the outcome unknown (needs review).
	h.Approvals.ReconcileAll(time.Now(), 0)
	stored, err := h.Approvals.Store.Get("test-node", "acc", first)
	if err != nil || stored.Status != "unknown" || stored.Reconciliation == nil || stored.Reconciliation.Conclusion != "needs_review" {
		t.Fatalf("reconciliation without evidence: %+v %v", stored, err)
	}
	// An admin who is not the applicant verifies the outcome, which lifts the pause.
	if status, _ := liveApprovalRequest(t, app, http.MethodPost, "/"+first+"/verify", "approver", "acc", liveApprovalPassword); status != http.StatusOK {
		t.Fatalf("verify returned %d", status)
	}
	manager.mu.Lock()
	manager.fail = false
	manager.mu.Unlock()
	if got := approveAs(t, app, waitingAfter, "approver", liveApprovalPassword); got != http.StatusOK {
		t.Fatalf("approval after verification returned %d", got)
	}
}

func TestRealInterruptedDispatchIsReconciledAndPauses(t *testing.T) {
	if time.Now().UTC().Sub(time.Now().UTC().Truncate(24*time.Hour)) < 5*time.Minute {
		t.Skip("the aged fixture would fall into the previous UTC day")
	}
	_, h, notes := realApprovalApp(t, realApprovalConfig(), realOpts{})
	record := claimApprovalFixture(t, h, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "close_order")
	record.DispatchedAtMS = time.Now().Add(-approval.DispatchTimeout - time.Second).UnixMilli()
	if err := updateApprovalFixture(h.Approvals.Store, record); err != nil {
		t.Fatal(err)
	}
	if id, err := h.Approvals.Store.PausedApproval("test-node", "acc", "trader", "", time.Now(), approval.DispatchTimeout); err != nil || id != record.ID {
		t.Fatalf("a timed out dispatching record must pause its principal: %q %v", id, err)
	}
	h.Approvals.ReconcileAll(time.Now(), 0)
	stored, _ := h.Approvals.Store.Get("test-node", "acc", record.ID)
	if stored.Status != "unknown" || stored.Reconciliation == nil || stored.Reconciliation.Source != "insufficient_evidence" {
		t.Fatalf("no evidence must keep the approval unknown: %+v", stored)
	}
	notes.waitFor(t, "unknown")
	// It stays charged against the daily quota until someone resolves it.
	limits := approval.DispatchLimits{DailyCalls: 1}
	other := journalApprovalFixture("cccccccccccccccccccccccccccccccc")
	other.Node, other.Account, other.Applicant = "test-node", "acc", "trader"
	other = createJournalFixture(t, h.Approvals.Store, other)
	other.Status = "dispatching"
	if err := h.Approvals.Store.Transition(other, "pending", &limits); err == nil {
		t.Fatal("an unknown dispatch released its daily quota")
	}
}

func TestRealConsecutiveFailuresTripKillSwitch(t *testing.T) {
	cfg := realApprovalConfig()
	_, h, notes := realApprovalApp(t, cfg, realOpts{})
	record := journalApprovalFixture("dddddddddddddddddddddddddddddddd")
	record.Node, record.Account, record.Status = "test-node", "acc", "unknown"
	if h.Approvals.Policy.FailureTripLimit(true) != 3 {
		t.Fatal("default must be 3")
	}
	h.Approvals.AfterDispatch(record)
	h.Approvals.AfterDispatch(record)
	if h.Deps.Kill.Tripped() {
		t.Fatal("tripped too early")
	}
	record.Status = "succeeded"
	h.Approvals.AfterDispatch(record) // a success resets the streak
	record.Status = "unknown"
	h.Approvals.AfterDispatch(record)
	h.Approvals.AfterDispatch(record)
	if h.Deps.Kill.Tripped() {
		t.Fatal("the streak was not reset by a success")
	}
	h.Approvals.AfterDispatch(record)
	if !h.Deps.Kill.Tripped() || !strings.Contains(h.Deps.Kill.State().Reason, "3 consecutive") || h.Deps.Kill.State().By != "system" {
		t.Fatalf("3 consecutive failures must trip: %+v", h.Deps.Kill.State())
	}
	notes.waitFor(t, "kill_switch_tripped")
	// Configurable limit.
	cfg = realApprovalConfig()
	cfg.Approvals.MaxConsecutiveFailures = 1
	_, h2, _ := realApprovalApp(t, cfg, realOpts{})
	h2.Approvals.AfterDispatch(record)
	if !h.Deps.Kill.Tripped() {
		t.Fatal("max_consecutive_failures=1 did not trip")
	}
}

// first is the first notification of event.
func (n *approvalNoteLog) first(t *testing.T, event string) map[string]any {
	t.Helper()
	n.waitFor(t, event)
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.all[slices.Index(n.events, event)]
}

func TestDryRunApprovalsNotifyWithTheDashboardLink(t *testing.T) {
	cfg := liveApprovalTestConfig()
	cfg.GatewayLink = &config.GatewayLinkConfig{DashboardURL: "https://bot.example.net/"}
	app, h, notes := realApprovalApp(t, cfg, realOpts{paperRuntime: true})
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1)
	id, raw := requestClose(t, app, "paper", 1)
	if id == "" {
		t.Fatal(raw)
	}
	if got := approveAs(t, app, id, "approver", liveApprovalPassword); got != http.StatusOK {
		t.Fatalf("approve %d", got)
	}
	waitLiveApproval(t, app, id)
	requested := notes.first(t, "requested")
	link := "https://bot.example.net/dash/approvals?id=" + id
	if requested["approval_url"] != link || requested["dry_run"] != true ||
		!strings.Contains(requested["text"].(string), "[dry run]") || !strings.Contains(requested["text"].(string), link) {
		t.Fatalf("requested = %v", requested)
	}
	notes.waitFor(t, "dispatch_succeeded")
	preview := getLiveApproval(t, app, id)["preview"].(map[string]any)["notional"].(map[string]any)["USDT"].(float64)
	if preview != 100 {
		t.Fatalf("paper notional gained a slippage buffer: %v", preview)
	}
}

// The audit filter of the page selects by source, so a kill switch event must carry where it was asked for.
func assertKillAudit(t *testing.T, h *apiHandlers, source, actor, status string) {
	t.Helper()
	rows, err := h.Remote.RemoteAudit(control.RemoteAuditFilter{Account: "acc", Source: source, Action: "kill_switch", Limit: 10})
	if err != nil || len(rows) == 0 || rows[0].Actor != actor || rows[0].Status != status {
		t.Fatalf("kill switch audit of source %q: %+v (%v)", source, rows, err)
	}
}

// Locked password re-checks never hold back tripping the kill switch.
func TestKillSwitchTripIsNotLocked(t *testing.T) {
	app, h, _ := realApprovalApp(t, realApprovalConfig(), realOpts{})
	const path = "/api/bot/kill_switch"
	reset := func() int {
		status, _, _ := jsonRequest(t, app, http.MethodPost, path, "approver", map[string]any{"action": "reset", "password": "wrong"})
		return status
	}
	for range 5 {
		reset()
	}
	if status := reset(); status != http.StatusTooManyRequests {
		t.Fatalf("reset after 5 wrong passwords returned %d", status)
	}
	if status, _, body := jsonRequest(t, app, http.MethodPost, path, "approver", map[string]any{"action": "trip"}); status != http.StatusOK || !h.Deps.Kill.Tripped() {
		t.Fatalf("trip while locked returned %d %s", status, body)
	}
}
