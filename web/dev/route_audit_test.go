package dev

import (
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
)

// devRoutes lists the method and path of every route RegAPI mounts. The developer API has one trust level, the
// owner of the machine: the guarded app authenticates every request (Basic auth, or a loopback authority when no
// password is set) and refuses a cross-origin write or WebSocket upgrade before any route runs, so a route
// cannot be exposed by forgetting a per-route check. This walk proves that for the routes that exist.
func devRoutes(t *testing.T, password string) ([][2]string, func(method, path string, hdr map[string]string, basicUser string) int) {
	t.Helper()
	app := newDevHTTPApp(password)
	s := NewEmptyServer()
	t.Cleanup(s.Stop)
	s.WebBasic = password != ""
	s.RegAPI(app.Group("/api/dev"))
	seen := map[string]bool{}
	var routes [][2]string
	for _, r := range app.GetRoutes(true) {
		key := r.Method + " " + r.Path
		if r.Method == http.MethodHead || seen[key] || !strings.HasPrefix(r.Path, "/api/dev/") {
			continue
		}
		seen[key] = true
		routes = append(routes, [2]string{r.Method, r.Path})
	}
	sort.Slice(routes, func(i, j int) bool { return routes[i][1]+routes[i][0] < routes[j][1]+routes[j][0] })
	if len(routes) < 50 {
		t.Fatalf("only %d dev routes registered", len(routes))
	}
	do := func(method, path string, hdr map[string]string, basicUser string) int {
		target := strings.NewReplacer(":id", "1", ":name", "x").Replace(path)
		req := httptest.NewRequest(method, target, strings.NewReader("{}"))
		req.Host = "localhost:8000"
		req.Header.Set("Content-Type", "application/json")
		if basicUser != "" {
			req.SetBasicAuth(basicUser, password)
		}
		for k, v := range hdr {
			if k == "Host" {
				req.Host = v
				continue
			}
			req.Header.Set(k, v)
		}
		rsp, err := app.Test(req, 120000)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		rsp.Body.Close()
		return rsp.StatusCode
	}
	return routes, do
}

func TestDevRoutesRequireAuthenticationAndSameOriginWrites(t *testing.T) {
	routes, do := devRoutes(t, "secret")
	for _, r := range routes {
		method, path := r[0], r[1]
		name := method + " " + path
		if got := do(method, path, nil, ""); got != http.StatusUnauthorized {
			t.Errorf("%s without credentials = %d, want 401", name, got)
		}
		if got := do(method, path, nil, "other"); got != http.StatusUnauthorized {
			t.Errorf("%s with a wrong user = %d, want 401", name, got)
		}
		if method == http.MethodGet {
			continue
		}
		if got := do(method, path, map[string]string{"Origin": "https://evil.example"}, "banbot"); got != http.StatusForbidden {
			t.Errorf("%s cross-origin write = %d, want 403", name, got)
		}
		if got := do(method, path, map[string]string{"Sec-Fetch-Site": "cross-site"}, "banbot"); got != http.StatusForbidden {
			t.Errorf("%s cross-site write = %d, want 403", name, got)
		}
	}
}

func TestDevRoutesRefuseNonLoopbackAuthorityWithoutPassword(t *testing.T) {
	routes, do := devRoutes(t, "")
	for _, r := range routes {
		name := r[0] + " " + r[1]
		if got := do(r[0], r[1], map[string]string{"Host": "workspace.example"}, ""); got != http.StatusForbidden {
			t.Errorf("%s on a non-loopback authority = %d, want 403", name, got)
		}
	}
}
