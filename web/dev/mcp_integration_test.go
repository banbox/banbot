package dev

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/workspace/deploy"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

type devMCPRoundTripper func(*http.Request) (*http.Response, error)

func (f devMCPRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func connectDevMCP(t *testing.T, url string, httpClient *http.Client) *protocol.ClientSession {
	t.Helper()
	client := protocol.NewClient(&protocol.Implementation{Name: "test"}, nil)
	session, err := client.Connect(t.Context(), &protocol.StreamableClientTransport{Endpoint: url + mcp.HTTPPath, HTTPClient: httpClient}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return session
}

func TestMCPDeploymentsRequireLocalAuthenticatedServer(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop() })
	s.deploy.Deployment().Base = &config.RunSpec{}
	s.deploy.Deployment().Inspect = func(context.Context, *config.RunSpec, string) []deploy.Check { return nil }
	s.deploy.Deployment().Runs.Seed(deploy.Record{ID: "paper-1", Account: "paper", Status: deploy.Running, Port: 12345, Failure: "private-error", Journal: "private-journal"})
	for _, tc := range []struct {
		name, password, host string
		enabled, forwarded   bool
		wantTools            bool
	}{
		{name: "local", enabled: true, password: "test-password", wantTools: true},
		{name: "forwarded", enabled: true, password: "test-password", forwarded: true},
		{name: "non-loopback host", enabled: true, password: "test-password", host: "remote.example"},
		{name: "no password", enabled: true},
		{name: "disabled", password: "test-password"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s.deploy.Deployment().Enabled = tc.enabled
			server := httptest.NewServer(s.mcpHTTPHandler(mcp.Read, tc.password))
			defer server.Close()
			client := &http.Client{Transport: devMCPRoundTripper(func(req *http.Request) (*http.Response, error) {
				req = req.Clone(req.Context())
				if tc.password != "" {
					req.SetBasicAuth("banbot", tc.password)
				}
				if tc.host != "" {
					req.Host = tc.host
				}
				if tc.forwarded {
					req.Header.Set("X-Forwarded-For", "192.0.2.42")
				}
				return http.DefaultTransport.RoundTrip(req)
			})}
			if tc.host != "" {
				req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+mcp.HTTPPath, nil)
				if err != nil {
					t.Fatal(err)
				}
				response, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				if response.StatusCode != http.StatusForbidden {
					t.Fatalf("non-loopback Host returned %d", response.StatusCode)
				}
				return
			}
			session := connectDevMCP(t, server.URL, client)
			defer session.Close()
			list, err := session.ListTools(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"list_deployments", "get_deployment"} {
				visible := slices.ContainsFunc(list.Tools, func(tool *protocol.Tool) bool { return tool.Name == name })
				if visible != tc.wantTools {
					t.Fatalf("%s visible = %t, want %t", name, visible, tc.wantTools)
				}
				args := map[string]any{}
				want := `"data":[{"account":"paper","id":"paper-1","status":"running"}]`
				if name == "get_deployment" {
					args["id"] = "paper-1"
					want = `"data":{"account":"paper","id":"paper-1","status":"running"}`
				}
				result, err := session.CallTool(t.Context(), &protocol.CallToolParams{Name: name, Arguments: args})
				if !tc.wantTools {
					if err == nil && !result.IsError {
						t.Fatalf("%s unexpectedly callable", name)
					}
					continue
				}
				if err != nil || result.IsError {
					t.Fatalf("%s = %+v, %v", name, result, err)
				}
				raw, err := json.Marshal(result.StructuredContent)
				if err != nil || !strings.Contains(string(raw), want) {
					t.Fatalf("%s wire result = %s, %v", name, raw, err)
				}
			}
		})
	}
}

func sameJSON(a, b string) bool {
	var x, y any
	return json.Unmarshal([]byte(a), &x) == nil && json.Unmarshal([]byte(b), &y) == nil && reflect.DeepEqual(x, y)
}
