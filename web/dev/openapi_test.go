package dev

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"

	ddata "github.com/banbox/banbot/web/dev/data"

	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

func TestDevOpenAPI(t *testing.T) {
	for _, password := range []string{"", "secret"} {
		app := newDevHTTPApp(password)
		s := NewEmptyServer()
		t.Cleanup(func() { s.Stop() })
		s.WebBasic = password != ""
		s.RegAPI(app.Group("/api/dev"))
		request := func(path, user string, status int) *http.Response {
			t.Helper()
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Host = "localhost:8000"
			if user != "" {
				req.SetBasicAuth(user, password)
			}
			resp, err := app.Test(req, -1)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = resp.Body.Close() })
			if resp.StatusCode != status {
				t.Fatalf("%s for %q returned %d, want %d", path, user, resp.StatusCode, status)
			}
			return resp
		}
		const discovery = "/api/dev/openapi.json"
		user := ""
		if password != "" {
			user = "banbot"
			for _, path := range []string{discovery, "/api/dev/strategy_catalog", "/api/dev/series_ranges"} {
				resp := request(path, "", http.StatusUnauthorized)
				if got := resp.Header.Get("WWW-Authenticate"); got != `Basic realm="BanBot WebUI"` {
					t.Fatalf("%s Basic challenge = %q", path, got)
				}
				request(path, "other", http.StatusUnauthorized)
			}
		}
		resp := request(discovery, user, http.StatusOK)
		var doc struct {
			OpenAPI string
			Paths   map[string]map[string]struct {
				OperationID string
				Parameters  []struct{ In, Name string }
			}
			Components struct{ SecuritySchemes map[string]map[string]string }
			Security   []map[string][]string
		}
		if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
			t.Fatal(err)
		}
		if resp.Header.Get("Content-Type") != fiber.MIMEApplicationJSON || doc.OpenAPI != "3.1.0" {
			t.Fatalf("unexpected dev discovery format %q", doc.OpenAPI)
		}
		if password == "" {
			if len(doc.Security) != 0 || len(doc.Components.SecuritySchemes) != 0 {
				t.Fatal("passwordless dev document requires credentials")
			}
		} else if !reflect.DeepEqual(doc.Security, []map[string][]string{{"basicAuth": {}}}) ||
			!maps.Equal(doc.Components.SecuritySchemes["basicAuth"], map[string]string{"type": "http", "scheme": "basic"}) {
			t.Fatal("dev document must use Basic Auth")
		}

		// Every operation with a route is documented, and every documented route is mounted.
		documented := 0
		for _, mount := range s.apiMounts() {
			for _, o := range mount.Ops {
				meta := o.Meta()
				if meta.Path == "" {
					continue
				}
				documented++
				entry, ok := doc.Paths[mount.Prefix+meta.Path][strings.ToLower(meta.Method)]
				if !ok || entry.OperationID != meta.Name {
					t.Errorf("%s %s%s is not documented", meta.Method, mount.Prefix, meta.Path)
				}
			}
		}
		for _, path := range []string{"/api/dev/strategy_catalog", "/api/dev/series_ranges", "/api/dev/symbol_info", "/api/dev/palette", "/api/dev/connect/code"} {
			if _, ok := doc.Paths[path]; !ok {
				t.Errorf("%s missing from the dev document", path)
			}
		}
		for path, methods := range doc.Paths {
			if !strings.HasPrefix(path, "/api/dev/") {
				continue
			}
			for method := range methods {
				if !slices.ContainsFunc(app.GetRoutes(), func(route fiber.Route) bool {
					return route.Path == path && strings.EqualFold(route.Method, method)
				}) {
					t.Errorf("%s %s is documented but not mounted", method, path)
				}
			}
		}

		// The documented query names are the ones the handler reads.
		queries := map[string]bool{}
		for _, param := range doc.Paths["/api/dev/series_ranges"]["get"].Parameters {
			if param.In != "query" || queries[param.Name] {
				t.Fatalf("invalid series range parameter %+v", param)
			}
			queries[param.Name] = true
		}
		for _, name := range []string{"source", "table", "tf", "sid", "has_data", "cursor", "limit"} {
			if !queries[name] {
				t.Errorf("series range parameter %q missing", name)
			}
		}
		if len(queries) != 7 {
			t.Fatalf("documented query fields = %v", queries)
		}
		request("/api/dev/series_ranges?sid=invalid", user, http.StatusBadRequest)

		// Responses obey the generated output schema.
		catalog := request("/api/dev/strategy_catalog", user, http.StatusOK)
		var value any
		if err := json.NewDecoder(catalog.Body).Decode(&value); err != nil {
			t.Fatal(err)
		}
		for _, o := range s.readOps() {
			if o.Meta().Name == "get_strategy_catalog" {
				resolved, err := o.OutSchema().Resolve(nil)
				if err != nil {
					t.Fatal(err)
				}
				if err := resolved.Validate(value); err != nil {
					t.Fatalf("strategy catalog disagrees with its schema: %v", err)
				}
			}
			if o.Meta().Name == "get_data_coverage" {
				resolved, err := o.OutSchema().Resolve(nil)
				if err != nil {
					t.Fatal(err)
				}
				for _, rows := range [][]*ddata.SeriesRangeRow{nil, {{Symbol: &base.SymbolView{}}, {}}} {
					body, _ := json.Marshal(ddata.SeriesRangesOut{Page: op.Page[*ddata.SeriesRangeRow]{Items: rows}, Total: int64(len(rows))})
					var item any
					_ = json.Unmarshal(body, &item)
					if err := resolved.Validate(item); err != nil {
						t.Fatalf("series ranges disagree with their schema: %v", err)
					}
				}
			}
		}
	}
}
