package data

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/banbox/banbot/web/base"

	"github.com/gofiber/fiber/v2"
)

func TestDevSameOrigin(t *testing.T) {
	app := fiber.New()
	ok := func(c *fiber.Ctx) error { return c.SendStatus(200) }
	app.Get("/setup", base.SameOriginGuard, ok)
	app.Get("/diagnostic", sameOriginDataDiagnostic(ok))
	for _, tc := range []struct {
		name, origin, referer, fetchSite string
		status                           int
	}{
		{name: "no browser metadata", status: 200},
		{name: "explicit default port", origin: "http://LOCALHOST:80", status: 200},
		{name: "referer on same origin", referer: "http://localhost/data?view=series", status: 200},
		{name: "different scheme", origin: "https://localhost", status: 403},
		{name: "different port", origin: "http://localhost:8000", status: 403},
		{name: "opaque origin", origin: "null", status: 403},
		{name: "origin with path", origin: "http://localhost/data", status: 403},
		{name: "origin with user info", origin: "http://user@localhost", status: 403},
		{name: "origin with query", origin: "http://localhost?", status: 403},
		{name: "origin with fragment", origin: "http://localhost#", status: 403},
		{name: "different referer", referer: "http://other.local/data", status: 403},
		{name: "same site metadata", fetchSite: "same-site", status: 403},
		{name: "cross site metadata", fetchSite: "cross-site", status: 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, path := range []string{"/setup", "/diagnostic"} {
				req := httptest.NewRequest(http.MethodGet, path, nil)
				req.Host = "localhost"
				for header, value := range map[string]string{
					"Origin": tc.origin, "Referer": tc.referer, "Sec-Fetch-Site": tc.fetchSite,
					"X-Forwarded-Proto": "https",
				} {
					if value != "" {
						req.Header.Set(header, value)
					}
				}
				resp, err := app.Test(req)
				if err != nil {
					t.Fatal(err)
				}
				resp.Body.Close()
				if resp.StatusCode != tc.status {
					t.Fatalf("%s status = %d, want %d", path, resp.StatusCode, tc.status)
				}
			}
		})
	}
}
