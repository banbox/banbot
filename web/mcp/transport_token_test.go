package mcp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

type tokenRT struct{ token string }

func (t tokenRT) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	if t.token != "" {
		r.Header.Set("Authorization", "Bearer "+t.token)
	}
	return http.DefaultTransport.RoundTrip(r)
}

func toolNames(t *testing.T, url, token string) ([]string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := protocol.NewClient(&protocol.Implementation{Name: "test"}, nil)
	session, err := client.Connect(ctx, &protocol.StreamableClientTransport{Endpoint: url + HTTPPath,
		HTTPClient: &http.Client{Transport: tokenRT{token}}, MaxRetries: -1, DisableStandaloneSSE: true}, nil)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	var names []string
	for tool, err := range session.Tools(ctx, nil) {
		if err != nil {
			return nil, err
		}
		names = append(names, tool.Name)
	}
	return names, nil
}

func TestAPIKeyBearerCapsLevelAndRejectsInvalid(t *testing.T) {
	verify := func(secret string) (Level, bool) {
		switch secret {
		case "bbk_read":
			return Read, true
		case "bbk_operate":
			return Operate, true
		}
		return Read, false
	}
	// Loopback test client: the route grants the full level, tokens cap it.
	srv := httptest.NewServer(testRegistry().LocalHTTPWithTokens(Operate, "", nil, verify))
	defer srv.Close()
	if names, err := toolNames(t, srv.URL, "bbk_read"); err != nil || len(names) != 1 || names[0] != "echo" {
		t.Fatalf("read token: %v %v", names, err)
	}
	if names, err := toolNames(t, srv.URL, "bbk_operate"); err != nil || len(names) != 2 {
		t.Fatalf("operate token: %v %v", names, err)
	}
	if _, err := toolNames(t, srv.URL, "bbk_revoked"); err == nil {
		t.Fatal("invalid bearer must be rejected even without a password")
	}
	// No credentials on loopback without a password keeps working as before.
	if names, err := toolNames(t, srv.URL, ""); err != nil || len(names) != 2 {
		t.Fatalf("anonymous loopback: %v %v", names, err)
	}
}

func TestAPIKeyDoesNotOpenRemoteRoutesWithoutAuth(t *testing.T) {
	verify := func(secret string) (Level, bool) { return Operate, secret == "bbk_ok" }
	h := testRegistry().LocalHTTPWithTokens(Operate, "", nil, verify)
	req := func(auth string) int {
		r := httptest.NewRequest(http.MethodPost, HTTPPath, strings.NewReader(`{}`))
		r.RemoteAddr = "203.0.113.9:4000"
		if auth != "" {
			r.Header.Set("Authorization", auth)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}
	if code := req(""); code != http.StatusUnauthorized {
		t.Fatalf("anonymous remote got %d", code)
	}
	if code := req("Bearer bbk_bad"); code != http.StatusUnauthorized {
		t.Fatalf("bad token got %d", code)
	}
	if code := req("Bearer bbk_ok"); code == http.StatusUnauthorized || code == http.StatusForbidden {
		t.Fatalf("valid token rejected: %d", code)
	}
}

func TestAPIKeyBasicAuthStillWorks(t *testing.T) {
	h := testRegistry().LocalHTTPWithTokens(Operate, "pw", nil, func(string) (Level, bool) { return Read, false })
	r := httptest.NewRequest(http.MethodPost, HTTPPath, strings.NewReader(`{}`))
	r.RemoteAddr = "127.0.0.1:1"
	r.SetBasicAuth("banbot", "pw")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code == http.StatusUnauthorized {
		t.Fatal("basic auth broken by token support")
	}
	r = httptest.NewRequest(http.MethodPost, HTTPPath, strings.NewReader(`{}`))
	r.RemoteAddr = "127.0.0.1:1"
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("missing credentials accepted: %d", w.Code)
	}
}

func TestRemoteEntryFormats(t *testing.T) {
	e := RemoteEntry{Name: "banbot-live-main", URL: "https://bot.example/api/mcp", TokenEnv: "BANBOT_T", Account: "main"}
	for client, want := range map[string]string{
		"claude-code": `"Authorization": "Bearer ${BANBOT_T}"`, "cursor": `"Authorization": "Bearer ${env:BANBOT_T}"`,
		"vscode": `"servers"`, "gemini-cli": `"httpUrl"`, "windsurf": `"serverUrl"`,
		"codex": `bearer_token_env_var = 'BANBOT_T'`, "generic": `"type": "http"`,
	} {
		got, err := e.Snippet(client)
		if err != nil || !strings.Contains(string(got), want) || !strings.Contains(string(got), "banbot-live-main") {
			t.Fatalf("%s: want %q in %s (%v)", client, want, got, err)
		}
	}
	if _, err := e.Snippet("claude-desktop"); err == nil {
		t.Fatal("claude-desktop cannot take env refs")
	}
	lit := RemoteEntry{Name: "banbot-research", URL: "http://127.0.0.1:8001/api/mcp", Token: "bbk_secret"}
	if got, _ := lit.Snippet("claude-desktop"); !strings.Contains(string(got), "mcp-remote") {
		t.Fatalf("desktop: %s", got)
	}
	if got, _ := lit.Snippet("generic"); strings.Contains(string(got), "bbk_secret") {
		t.Fatal("generic snippet must not carry the token")
	}
	if !IsManagedRemoteEntry("banbot-research", []byte(`{"url":"http://h/api/mcp"}`)) ||
		IsManagedRemoteEntry("banbot-research", []byte(`{"command":"x"}`)) ||
		IsManagedRemoteEntry("other", []byte(`{"url":"http://h/api/mcp"}`)) {
		t.Fatal("managed detection")
	}
}
