package live

import (
	"context"
	"encoding/json"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/script/signal"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

type fakeRules struct {
	synced []signal.DesiredSet
	after  int64
	killed string
}

func (f *fakeRules) Account() string { return "acc" }
func (f *fakeRules) State() signal.RulesState {
	return signal.RulesState{Rules: []signal.RuleStatus{}, Killed: f.killed != ""}
}
func (f *fakeRules) Sync(set signal.DesiredSet) (signal.RulesState, error) {
	f.synced = append(f.synced, set)
	return f.State(), nil
}
func (f *fakeRules) Events(after int64, _ int) (signal.EventsPage, error) {
	f.after = after
	return signal.EventsPage{Events: []signal.Event{{Seq: after + 1, OrderID: 9}}, Next: after + 1, Latest: after + 1}, nil
}
func (f *fakeRules) Replay(context.Context, signal.ReplayRequest) (*signal.ReplayResult, error) {
	return &signal.ReplayResult{Evaluations: 2, Events: []signal.Event{}}, nil
}
func (f *fakeRules) Kill(by string) (signal.RulesState, error) {
	f.killed = by
	return f.State(), nil
}

func TestBotRuleRoutes(t *testing.T) {
	deps := testHandlerDeps(t)
	cfg := &config.APIServerConfig{JWTSecretKey: wp12Secret,
		Users: []*config.UserConfig{{Username: "admin", Password: "p", AccRoles: map[string]string{"acc": "trade"}, MCPLevel: "trade"}}}
	deps.Config = config.NewSpec(&config.Config{APIServer: cfg, Accounts: map[string]*config.AccountConfig{"acc": {}}})
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	h := newAPIHandlers(deps)
	h.mountShared(app, cfg)
	h.mountAccount(app, cfg, deps)

	call := func(method, path, body string) (int, string) {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Account", "acc")
		req.Header.Set("X-Authorization", "Bearer "+wp12Token(t, "admin", time.Now().Add(time.Hour)))
		rsp, err := app.Test(req, 120000)
		if err != nil {
			t.Fatal(err)
		}
		defer rsp.Body.Close()
		raw, _ := io.ReadAll(rsp.Body)
		return rsp.StatusCode, string(raw)
	}
	if code, body := call("GET", "/api/bot/rules", ""); code != 409 {
		t.Fatal("a robot without a rule host must say so", code, body)
	}
	rules := &fakeRules{}
	defer control.BindRuleController(deps.Trading, rules)()

	set := signal.DesiredSet{Resume: true, Rules: []signal.RuleSpec{{ID: "r", Version: 1, Hash: "h", Source: "s",
		Activation: signal.Activation{Pairs: []string{"BTC/USDT"}, TickMS: 1000, Limits: signal.Limits{CooldownSec: 5}}}}}
	raw, _ := json.Marshal(set)
	if code, body := call("PUT", "/api/bot/rules", string(raw)); code != 200 || !strings.Contains(body, `"rules":[]`) {
		t.Fatal(code, body)
	}
	if len(rules.synced) != 1 || !rules.synced[0].Resume || rules.synced[0].Rules[0].Activation.Limits.CooldownSec != 5 {
		t.Fatalf("%+v", rules.synced)
	}
	if code, body := call("PUT", "/api/bot/rules", `{"rules":[{"id":"r","nope":1}]}`); code < 400 || len(rules.synced) != 1 {
		t.Fatal("unknown fields must be refused", code, body)
	}
	if code, body := call("GET", "/api/bot/rules/events?after=41&limit=5", ""); code != 200 || rules.after != 41 ||
		!strings.Contains(body, `"order_id":"9"`) {
		t.Fatal(code, body)
	}
	if code, body := call("POST", "/api/bot/rules/replay", `{"rule":{"id":"r"},"from_ms":1,"to_ms":2}`); code != 200 || !strings.Contains(body, `"evaluations":2`) {
		t.Fatal(code, body)
	}
	if code, body := call("POST", "/api/bot/rules/kill", ""); code != 200 || rules.killed != "admin" || !strings.Contains(body, `"killed":true`) {
		t.Fatal(code, body)
	}
}
