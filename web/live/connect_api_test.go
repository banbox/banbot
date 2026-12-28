package live

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/gofiber/fiber/v2"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

func connectCall(t *testing.T, app *fiber.App, method, path, user, account string, body any, headers map[string]string) (int, []byte) {
	t.Helper()
	raw, _ := json.Marshal(body)
	req := httptest.NewRequest(method, path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	if user != "" {
		req.Header.Set("X-Authorization", "Bearer "+liveMCPToken(t, user))
	}
	if account != "" {
		req.Header.Set("X-Account", account)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := app.Test(req, 120000)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	out, _ := io.ReadAll(res.Body)
	return res.StatusCode, out
}

func TestLiveConnectCodeRequiresHumanAdminPasswordAndLevel(t *testing.T) {
	app, _ := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "operate"})
	post := func(user, account string, body map[string]any) (int, []byte) {
		return connectCall(t, app, http.MethodPost, "/api/bot/connect/code", user, account, body, nil)
	}
	if code, _ := connectCall(t, app, http.MethodPost, "/api/bot/connect/code", "", "acc", map[string]any{}, nil); code != http.StatusUnauthorized {
		t.Fatalf("anonymous: %d", code)
	}
	// Guest role on the account: not an admin.
	if code, _ := post("reader", "acc", map[string]any{"password": "private-password"}); code != http.StatusForbidden {
		t.Fatalf("guest: %d", code)
	}
	// Admin without the password, with a wrong one.
	if code, _ := post("trading-admin", "acc", map[string]any{"level": "read"}); code != http.StatusUnauthorized {
		t.Fatalf("no password: %d", code)
	}
	if code, _ := post("trading-admin", "acc", map[string]any{"password": "nope"}); code != http.StatusUnauthorized {
		t.Fatalf("wrong password: %d", code)
	}
	// Server cap (operate) bounds a user who may do trade.
	if code, body := post("trading-admin", "acc", map[string]any{"password": "mock-admin-password", "level": "trade"}); code != http.StatusForbidden ||
		!strings.Contains(string(body), "api_server.mcp.level is `operate`") || strings.Contains(string(body), "mcp_level of user") {
		t.Fatalf("level above server cap: %d %s", code, body)
	}
	// An admin whose own mcp_level is read cannot mint operate keys.
	if code, body := post("approver", "acc", map[string]any{"password": liveApprovalPassword, "level": "operate"}); code != http.StatusForbidden ||
		!strings.Contains(string(body), "mcp_level of user \\\"approver\\\" in api_server.users is `read`") ||
		strings.Contains(string(body), "api_server.mcp.level") {
		t.Fatalf("level above user cap: %d %s", code, body)
	}
	if code, _ := post("trading-admin", "acc", map[string]any{"password": "mock-admin-password", "level": "read", "scope": []string{"foreign"}}); code != http.StatusForbidden {
		t.Fatalf("foreign scope: %d", code)
	}
	code, body := post("trading-admin", "acc", map[string]any{"password": "mock-admin-password", "level": "operate", "client": "codex",
		"base_url": "https://bot.example/p", "lang": "en"})
	var resp pairing.CodeResponse
	if code != 200 || json.Unmarshal(body, &resp) != nil || resp.ServerName != "banbot-live-acc" || resp.URL != "https://bot.example/p/api/mcp" ||
		!strings.Contains(resp.Prompt, resp.Code) || strings.Contains(string(body), "bbk_") || resp.TokenTTLSeconds != 24*3600 {
		t.Fatalf("code response %d %s", code, body)
	}
	if !strings.Contains(resp.Prompt, "--from https://bot.example/p") {
		t.Fatalf("prompt lacks exchange base: %s", resp.Prompt)
	}
}

func TestLiveConnectExchangeTokenAuthAndLimits(t *testing.T) {
	app, _ := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "operate"})
	_, body := connectCall(t, app, http.MethodPost, "/api/bot/connect/code", "trading-admin", "acc",
		map[string]any{"password": "mock-admin-password", "level": "operate"}, nil)
	var code pairing.CodeResponse
	if err := json.Unmarshal(body, &code); err != nil {
		t.Fatal(err)
	}
	// Preview does not consume.
	st, body := connectCall(t, app, http.MethodPost, "/api/connect/exchange", "", "", pairing.ExchangeRequest{Code: code.Code, Preview: true}, nil)
	var pv pairing.ExchangeResponse
	if st != 200 || json.Unmarshal(body, &pv) != nil || pv.Auth.Token != "" || pv.Account != "acc" {
		t.Fatalf("preview %d %s", st, body)
	}
	st, body = connectCall(t, app, http.MethodPost, "/api/connect/exchange", "", "", pairing.ExchangeRequest{Code: code.Code}, nil)
	var ex pairing.ExchangeResponse
	if st != 200 || json.Unmarshal(body, &ex) != nil || !strings.HasPrefix(ex.Auth.Token, "bbk_") || ex.Level != "operate" || ex.Role != pairing.AudienceLive {
		t.Fatalf("exchange %d %s", st, body)
	}
	if st, _ = connectCall(t, app, http.MethodPost, "/api/connect/exchange", "", "", pairing.ExchangeRequest{Code: code.Code}, nil); st != http.StatusUnauthorized {
		t.Fatalf("replay: %d", st)
	}
	// The key works on the MCP route, capped by min(server, user, token).
	open := func(account string) (*protocol.ClientSession, error) {
		client := protocol.NewClient(&protocol.Implementation{Name: "t"}, nil)
		return client.Connect(t.Context(), &protocol.StreamableClientTransport{Endpoint: "http://localhost" + mcp.HTTPPath, MaxRetries: -1,
			HTTPClient: &http.Client{Transport: apiKeyTransport{app: app, token: ex.Auth.Token, account: account}}}, nil)
	}
	session, err := open("acc")
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	levels := map[string]mcp.Level{}
	for tool, err := range session.Tools(t.Context(), nil) {
		if err != nil {
			t.Fatal(err)
		}
		levels[tool.Name] = 0
	}
	if len(levels) == 0 {
		t.Fatal("token session sees no tools")
	}
	for name := range levels {
		if name == "force_enter" || name == "close_all_orders" || name == "set_job_params" {
			t.Fatalf("operate token exposes trade tool %s", name)
		}
	}
	// A different account is outside the token's scope.
	if s2, err := open("no-manager"); err == nil {
		if tools := s2.Tools(t.Context(), nil); tools != nil {
			for _, err := range tools {
				if err == nil {
					t.Fatal("token usable on an account outside its scope")
				}
				break
			}
		}
		s2.Close()
	}
	// Keys cannot be used on dashboard APIs, nor mint further keys or approvals.
	st, _ = connectCall(t, app, http.MethodPost, "/api/bot/connect/code", "", "acc", map[string]any{"password": "mock-admin-password"},
		map[string]string{"Authorization": "Bearer " + ex.Auth.Token, "X-Authorization": "Bearer " + ex.Auth.Token})
	if st != http.StatusUnauthorized {
		t.Fatalf("key accepted on the code endpoint: %d", st)
	}
	// Revoke by the owner; the key stops working immediately.
	st, body = connectCall(t, app, http.MethodGet, "/api/bot/connect/tokens", "trading-admin", "acc", nil, nil)
	var list struct{ Tokens []pairing.View }
	if st != 200 || json.Unmarshal(body, &list) != nil || len(list.Tokens) != 1 || strings.Contains(string(body), ex.Auth.Token) {
		t.Fatalf("list %d %s", st, body)
	}
	if st, _ = connectCall(t, app, http.MethodPost, "/api/bot/connect/revoke", "approver", "acc", map[string]string{"id": list.Tokens[0].ID}, nil); st != http.StatusNotFound {
		t.Fatalf("other user revoked: %d", st)
	}
	if st, _ = connectCall(t, app, http.MethodPost, "/api/bot/connect/revoke", "trading-admin", "acc", map[string]string{"id": list.Tokens[0].ID}, nil); st != 200 {
		t.Fatalf("revoke: %d", st)
	}
	if _, err := open("acc"); err == nil {
		t.Fatal("revoked key still connects")
	}
}

type apiKeyTransport struct {
	app            *fiber.App
	token, account string
}

func (t apiKeyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req.Header.Set("Authorization", "Bearer "+t.token)
	req.Header.Set("X-Account", t.account)
	return t.app.Test(req, 120000)
}

// With MCP off the dashboard gets an answer for its key list, not a 404, and no other pairing route.
func TestLiveConnectTokensWithMCPOff(t *testing.T) {
	app, _ := liveMCPTestApp(t, config.LiveMCPConfig{})
	st, body := connectCall(t, app, http.MethodGet, "/api/bot/connect/tokens", "trading-admin", "acc", nil, nil)
	if st != 200 || !strings.Contains(string(body), `"enabled":false`) || !strings.Contains(string(body), `"tokens":[]`) {
		t.Fatalf("list %d %s", st, body)
	}
	if st, _ = connectCall(t, app, http.MethodPost, "/api/bot/connect/code", "trading-admin", "acc", map[string]any{}, nil); st != http.StatusNotFound {
		t.Fatalf("code route mounted: %d", st)
	}
}

func TestLiveConnectCodeNamesTheRobotLevel(t *testing.T) {
	app, _ := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "read"})
	code, body := connectCall(t, app, http.MethodPost, "/api/bot/connect/code", "trading-admin", "acc",
		map[string]any{"password": "mock-admin-password", "level": "operate"}, nil)
	if code != http.StatusForbidden || !strings.Contains(string(body), "api_server.mcp.level is `read`") {
		t.Fatalf("operate on a read robot: %d %s", code, body)
	}
}
