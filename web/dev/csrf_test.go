package dev

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v2"
)

func csrfApp(password string) *fiber.App {
	app := newDevHTTPApp(password)
	app.Post("/api/dev/write", func(c *fiber.Ctx) error { return c.SendStatus(http.StatusNoContent) })
	app.Get("/api/dev/read", func(c *fiber.Ctx) error { return c.SendStatus(http.StatusNoContent) })
	return app
}

func csrfDo(t *testing.T, app *fiber.App, method, host, origin, password string, hdr map[string]string) int {
	t.Helper()
	req := httptest.NewRequest(method, "/api/dev/"+map[bool]string{true: "read", false: "write"}[method == http.MethodGet], nil)
	req.Host = host
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	if password != "" {
		req.SetBasicAuth("banbot", password)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rsp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	rsp.Body.Close()
	return rsp.StatusCode
}

// A cross-origin write carrying valid Basic credentials must be rejected in both auth modes.
func TestDevHTTPRejectsCrossOriginWrites(t *testing.T) {
	for _, tc := range []struct{ name, password, host string }{
		{"password", "secret", "workspace.example"},
		{"passwordless", "", "localhost:8000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := csrfApp(tc.password)
			if got := csrfDo(t, app, http.MethodPost, tc.host, "https://evil.example", tc.password, nil); got != http.StatusForbidden {
				t.Fatalf("cross-origin POST = %d, want 403", got)
			}
			if got := csrfDo(t, app, http.MethodPost, tc.host, "", tc.password, map[string]string{"Sec-Fetch-Site": "cross-site"}); got != http.StatusForbidden {
				t.Fatalf("cross-site fetch-metadata POST = %d, want 403", got)
			}
			if got := csrfDo(t, app, http.MethodPost, tc.host, "http://"+tc.host, tc.password, nil); got != http.StatusNoContent {
				t.Fatalf("same-origin POST = %d, want 204", got)
			}
			if got := csrfDo(t, app, http.MethodPost, tc.host, "", tc.password, nil); got != http.StatusNoContent {
				t.Fatalf("originless POST (non-browser client) = %d, want 204", got)
			}
			if got := csrfDo(t, app, http.MethodGet, tc.host, "", tc.password, nil); got != http.StatusNoContent {
				t.Fatalf("GET = %d, want 204", got)
			}
		})
	}
}

func TestDevHTTPPasswordModeSendsNoWildcardCORS(t *testing.T) {
	app := csrfApp("secret")
	req := httptest.NewRequest(http.MethodGet, "/api/dev/read", nil)
	req.Host = "workspace.example"
	req.Header.Set("Origin", "https://evil.example")
	req.SetBasicAuth("banbot", "secret")
	rsp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	rsp.Body.Close()
	if v := rsp.Header.Get("Access-Control-Allow-Origin"); v != "" {
		t.Fatalf("Access-Control-Allow-Origin = %q, want none", v)
	}
}

func TestDevHTTPRejectsCredentialsItCannotVerify(t *testing.T) {
	open, secured := csrfApp(""), csrfApp("secret")
	for _, header := range []string{"Bearer nonsense", "Bearer ${BANBOT_MCP_TOKEN}", "Bearer bbk_unknown", "Basic YmFuYm90Og==", "Bearer "} {
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			for _, app := range []*fiber.App{open, secured} {
				if got := csrfDo(t, app, method, "localhost:8000", "", "", map[string]string{"Authorization": header}); got != http.StatusUnauthorized {
					t.Errorf("%s with %q = %d, want 401", method, header, got)
				}
			}
		}
	}
	if got := csrfDo(t, open, http.MethodPost, "localhost:8000", "", "", nil); got != http.StatusNoContent {
		t.Fatalf("anonymous loopback write = %d, want 204", got)
	}
}
