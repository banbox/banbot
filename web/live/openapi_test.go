package live

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/base"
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
	h.regAuthenticatedBotAPI(app, h.authMiddleware(wp12Secret))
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
		Info    struct{ Version string }
		Paths   map[string]map[string]struct {
			OperationID string
			Parameters  []struct {
				In, Name string
				Required bool
				Schema   map[string]any
			}
			Responses map[string]struct {
				Content map[string]struct {
					Schema struct {
						Type       string
						Required   []string
						Properties map[string]map[string]any
					}
				}
			}
		}
		Components struct{ SecuritySchemes map[string]map[string]string }
		Security   []map[string][]string
	}
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		t.Fatal(err)
	}
	if resp.Header.Get("Content-Type") != fiber.MIMEApplicationJSON || doc.OpenAPI != "3.0.3" || doc.Info.Version != "1.0.0" {
		t.Fatal("unexpected live discovery format or version")
	}
	scheme := doc.Components.SecuritySchemes["botJWT"]
	if !reflect.DeepEqual(doc.Security, []map[string][]string{{"botJWT": {}}}) ||
		scheme["type"] != "apiKey" || scheme["in"] != "header" || scheme["name"] != "X-Authorization" {
		t.Fatal("live document must use the custom JWT header")
	}
	if got := slices.Sorted(maps.Keys(doc.Paths)); !slices.Equal(got, []string{summary, version}) {
		t.Fatalf("unexpected live allowlist %v", got)
	}
	for _, path := range []string{summary, version} {
		methods := doc.Paths[path]
		op, found := methods["get"]
		if !found || len(methods) != 1 || op.OperationID == "" {
			t.Fatalf("%s must document one GET operation", path)
		}
		account := ""
		wantStatuses := []string{"200", "401"}
		if path == summary {
			account = "acc"
			wantStatuses = []string{"200", "400", "401", "403"}
			if len(op.Parameters) != 1 || op.Parameters[0].Name != "X-Account" ||
				op.Parameters[0].In != "header" || !op.Parameters[0].Required || op.Parameters[0].Schema["type"] != "string" {
				t.Fatalf("unexpected risk summary parameters %+v", op.Parameters)
			}
		} else if len(op.Parameters) != 0 {
			t.Fatal("version requires no account header")
		}
		if got := slices.Sorted(maps.Keys(op.Responses)); !slices.Equal(got, wantStatuses) {
			t.Fatalf("%s documents statuses %v, want %v", path, got, wantStatuses)
		}
		var wire map[string]any
		if err := json.NewDecoder(request(path, valid, account, http.StatusOK).Body).Decode(&wire); err != nil {
			t.Fatal(err)
		}
		schema := op.Responses["200"].Content["application/json"].Schema
		fields := slices.Sorted(maps.Keys(wire))
		slices.Sort(schema.Required)
		if schema.Type != "object" || !slices.Equal(schema.Required, fields) ||
			!slices.Equal(slices.Sorted(maps.Keys(schema.Properties)), fields) {
			t.Fatalf("%s schema disagrees with response fields %v", path, fields)
		}
		if path == version {
			if wire["version"] != core.Version || schema.Properties["version"]["type"] != "string" {
				t.Fatal("unexpected software version contract")
			}
			continue
		}
		for name, typ := range map[string]string{
			"gross_exposure": "string", "positions": "array", "margin_used": "number",
			"daily_drawdown": "number", "account_drawdown": "number", "entry_enabled": "boolean",
		} {
			if schema.Properties[name]["type"] != typ || schema.Properties[name]["nullable"] != true {
				t.Errorf("risk field %s must be nullable %s", name, typ)
			}
		}
		if _, ok := wire["entry_until_ms"].(float64); !ok || schema.Properties["entry_until_ms"]["type"] != "integer" {
			t.Fatal("risk entry deadline must be an integer")
		}
	}
}
