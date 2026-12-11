package dev

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"

	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

func TestDevOpenAPI(t *testing.T) {
	for _, password := range []string{"", "secret"} {
		app := newDevHTTPApp(password)
		new(DevServer).RegAPI(app.Group("/api/dev"))
		request := func(path, user string, status int) *http.Response {
			t.Helper()
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Host = "localhost:8000"
			if user != "" {
				req.SetBasicAuth(user, password)
			}
			resp, err := app.Test(req)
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
			Info    struct{ Version string }
			Paths   map[string]map[string]struct {
				OperationID string
				Parameters  []struct{ In, Name string }
				Responses   map[string]struct {
					Content map[string]struct{ Schema map[string]any }
				}
			}
			Components struct{ SecuritySchemes map[string]map[string]string }
			Security   []map[string][]string
		}
		if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
			t.Fatal(err)
		}
		if resp.Header.Get("Content-Type") != fiber.MIMEApplicationJSON || doc.OpenAPI != "3.0.3" || doc.Info.Version != "1.0.0" {
			t.Fatalf("unexpected dev discovery format or version")
		}
		if password == "" {
			if len(doc.Security) != 0 || len(doc.Components.SecuritySchemes) != 0 {
				t.Fatal("passwordless dev document requires credentials")
			}
		} else if !reflect.DeepEqual(doc.Security, []map[string][]string{{"basicAuth": {}}}) ||
			!maps.Equal(doc.Components.SecuritySchemes["basicAuth"], map[string]string{"type": "http", "scheme": "basic"}) {
			t.Fatal("dev document must use Basic Auth")
		}

		if got := slices.Sorted(maps.Keys(doc.Paths)); !slices.Equal(got, []string{"/api/dev/series_ranges", "/api/dev/strategy_catalog"}) {
			t.Fatalf("unexpected dev allowlist %v", got)
		}
		for path, methods := range doc.Paths {
			op, found := methods["get"]
			if len(methods) != 1 || !found || op.OperationID == "" ||
				!slices.ContainsFunc(app.GetRoutes(), func(route fiber.Route) bool {
					return route.Path == path && route.Method == http.MethodGet
				}) {
				t.Fatalf("%s is not a documented mounted GET", path)
			}
			if _, has401 := op.Responses["401"]; has401 != (password != "") {
				t.Fatalf("401 documentation for %s disagrees with server auth", path)
			}
		}
		catalog := request("/api/dev/strategy_catalog", user, http.StatusOK)
		var value any
		if err := json.NewDecoder(catalog.Body).Decode(&value); err != nil {
			t.Fatal(err)
		}
		checkDevSchema(t, doc.Paths["/api/dev/strategy_catalog"]["get"].Responses["200"].Content["application/json"].Schema, value)

		ranges := doc.Paths["/api/dev/series_ranges"]["get"]
		actualQueries := make(map[string]bool)
		for _, param := range ranges.Parameters {
			if param.In != "query" || actualQueries[param.Name] {
				t.Fatalf("invalid series range parameter %+v", param)
			}
			actualQueries[param.Name] = true
		}
		queryType := reflect.TypeFor[dataCoverageArgs]()
		if len(actualQueries) != queryType.NumField() {
			t.Fatalf("documented query fields = %v", actualQueries)
		}
		for i := range queryType.NumField() {
			if name := queryType.Field(i).Tag.Get("query"); !actualQueries[name] {
				t.Errorf("series range parameter %q missing", name)
			}
		}
		request("/api/dev/series_ranges?sid=invalid", user, http.StatusBadRequest)
		rangeSchema := ranges.Responses["200"].Content["application/json"].Schema
		for _, rows := range [][]*seriesRangeRow{nil, {{Symbol: &base.SymbolView{}}, {}}} {
			body, err := json.Marshal(map[string]any{"data": rows, "total": int64(len(rows))})
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(body, &value); err != nil {
				t.Fatal(err)
			}
			checkDevSchema(t, rangeSchema, value)
		}
	}
}

// Checks the schema types used by the dev responses and catches undocumented fields.
func checkDevSchema(t *testing.T, schema map[string]any, value any) {
	t.Helper()
	if schema == nil {
		t.Fatal("missing response schema")
	}
	if value == nil && schema["nullable"] == true {
		return
	}
	var valid bool
	switch schema["type"] {
	case nil:
		// Strategy parameter defaults can be scalars of several types.
		valid = true
	case "object":
		var object map[string]any
		object, valid = value.(map[string]any)
		if valid {
			properties := schema["properties"].(map[string]any)
			for _, field := range schema["required"].([]any) {
				if _, exists := object[field.(string)]; !exists {
					t.Errorf("missing required response field %q", field)
				}
			}
			for name, field := range object {
				prop, ok := properties[name].(map[string]any)
				if !ok {
					t.Errorf("undocumented response field %q", name)
					continue
				}
				checkDevSchema(t, prop, field)
			}
		}
	case "array":
		var array []any
		array, valid = value.([]any)
		for _, item := range array {
			checkDevSchema(t, schema["items"].(map[string]any), item)
		}
	case "string":
		_, valid = value.(string)
	case "boolean":
		_, valid = value.(bool)
	case "integer":
		number, ok := value.(float64)
		valid = ok && number == float64(int64(number))
	case "number":
		_, valid = value.(float64)
	}
	if !valid {
		t.Errorf("response value %#v disagrees with schema %v", value, schema)
	}
}
