package live

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

func TestBotOpenAPI(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.Config = config.NewSnapshot(&config.Config{APIServer: &config.APIServerConfig{Users: []*config.UserConfig{
		{Username: "reader", AccRoles: map[string]string{"acc": "viewer", "other-robot": "viewer"}},
		{Username: "no-accounts"},
		{Username: "blocked-ip", AllowIPs: []string{"192.0.2.1"}},
	}}})
	h := newAPIHandlers(deps)
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	h.RegAuthenticatedBotAPI(app, h.AuthMiddleware(wp12Secret))
	now := time.Now()
	valid := wp12Token(t, "reader", now.Add(time.Hour))
	request := func(path, token, account string, status int) *http.Response {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if token != "" {
			req.Header.Set("X-Authorization", "Bearer "+token)
		}
		if account != "" {
			req.Header.Set("X-Account", account)
		}
		resp := wp12Request(t, app, req)
		if resp.StatusCode != status {
			t.Fatalf("%s, account %q returned %d, want %d", path, account, resp.StatusCode, status)
		}
		return resp
	}
	const discovery = "/api/bot/openapi.json"
	const summary = "/api/bot/risk_summary"
	const version = "/api/bot/version"
	for _, path := range []string{discovery, summary, version} {
		for _, token := range []string{"", "invalid", wp12Token(t, "reader", now.Add(-time.Hour)),
			wp12Token(t, "blocked-ip", now.Add(time.Hour)), wp12Token(t, "unknown", now.Add(time.Hour))} {
			request(path, token, "acc", http.StatusUnauthorized)
		}
	}
	for _, path := range []string{discovery, summary} {
		request(path, valid, "", http.StatusBadRequest)
		request(path, valid, "unauthorized", http.StatusForbidden)
		request(path, valid, "other-robot", http.StatusForbidden)
		request(path, wp12Token(t, "no-accounts", now.Add(time.Hour)), "acc", http.StatusForbidden)
	}

	resp := request(discovery, valid, "acc", http.StatusOK)
	var doc struct {
		OpenAPI string
		Paths   map[string]map[string]struct {
			OperationID string
			Parameters  []struct {
				In, Name string
				Required bool
				Schema   map[string]any
			}
			Responses map[string]json.RawMessage
		}
		Components struct{ SecuritySchemes map[string]map[string]string }
		Security   []map[string][]string
	}
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		t.Fatal(err)
	}
	if resp.Header.Get("Content-Type") != fiber.MIMEApplicationJSON || doc.OpenAPI != "3.1.0" {
		t.Fatal("unexpected live discovery format or version")
	}
	scheme := doc.Components.SecuritySchemes["botJWT"]
	if !reflect.DeepEqual(doc.Security, []map[string][]string{{"botJWT": {}}}) ||
		scheme["type"] != "apiKey" || scheme["in"] != "header" || scheme["name"] != "X-Authorization" {
		t.Fatal("live document must use the custom JWT header")
	}
	// Every operation route of the robot is documented under its mounted path.
	for _, mount := range h.ApiMounts(config.LiveMCPConfig{}) {
		for _, o := range mount.Ops {
			meta := o.Meta()
			if meta.Path == "" {
				continue // MCP tools have no route
			}
			entry, ok := doc.Paths[mount.Prefix+meta.Path][strings.ToLower(meta.Method)]
			if !ok || entry.OperationID != meta.Name {
				t.Errorf("%s %s%s is not documented", meta.Method, mount.Prefix, meta.Path)
			}
		}
	}
	for _, path := range []string{summary, version, "/api/bot/palette", "/api/bot/kline/series", "/api/kline/hist", "/api/connect/exchange"} {
		if _, ok := doc.Paths[path]; !ok {
			t.Errorf("%s missing from the live document", path)
		}
	}
	for _, path := range []string{summary, version} {
		entry := doc.Paths[path]["get"]
		var wantHeader []string
		if path == summary {
			wantHeader = []string{"X-Account"}
		}
		var gotHeader []string
		for _, param := range entry.Parameters {
			if param.In == "header" && param.Required {
				gotHeader = append(gotHeader, param.Name)
			}
		}
		if !slices.Equal(gotHeader, wantHeader) {
			t.Fatalf("%s required headers %v, want %v", path, gotHeader, wantHeader)
		}
		for _, status := range []string{"200", "400", "401", "403"} {
			if _, ok := entry.Responses[status]; !ok {
				t.Errorf("%s does not document status %s", path, status)
			}
		}
	}
	// A real response obeys the generated output schema.
	for _, o := range h.BotInfoOps() {
		check(t, o, request(version, valid, "", http.StatusOK))
	}
	check(t, h.RiskSummaryOp(), request(summary, valid, "acc", http.StatusOK))
}

func check(t *testing.T, o op.Op, resp *http.Response) {
	t.Helper()
	var wire any
	if err := json.NewDecoder(resp.Body).Decode(&wire); err != nil {
		t.Fatal(err)
	}
	resolved, err := o.OutSchema().Resolve(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := resolved.Validate(wire); err != nil {
		t.Fatalf("%s response disagrees with its schema: %v", o.Meta().Name, err)
	}
	if o.Meta().Name == "get_bot_version" && wire.(map[string]any)["version"] != core.Version {
		t.Fatal("unexpected software version contract")
	}
}
