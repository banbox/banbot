package dev

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/dev/common"

	"github.com/banbox/banbot/web/mcp/pairing"
)

func TestResearchConnectFlow(t *testing.T) {
	dataDir := t.TempDir()
	s := newTestDevServer(dataDir)
	t.Cleanup(func() { s.Stop() })
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	stop, err := s.listenMCP(&common.CmdArgs{MCPPort: port})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	app := newWebApp()
	s.deploy.RegConnectAPI(app.Group("/api/dev"))

	call := func(method, path, body string) (int, []byte) {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Host = "127.0.0.1:8000"
		res, err := app.Test(req, 5000)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		out, _ := io.ReadAll(res.Body)
		return res.StatusCode, out
	}
	// Research tokens above operate are refused for everybody.
	if st, _ := call("POST", "/api/dev/connect/code", `{"level":"trade"}`); st != http.StatusForbidden {
		t.Fatalf("trade: %d", st)
	}
	if st, _ := call("POST", "/api/dev/connect/code", `{"client":"emacs"}`); st != http.StatusBadRequest {
		t.Fatalf("bad client: %d", st)
	}
	st, body := call("POST", "/api/dev/connect/code", `{"level":"operate","client":"vscode","ttl_hours":2}`)
	var code pairing.CodeResponse
	if st != 200 || json.Unmarshal(body, &code) != nil || code.ServerName != "banbot-research" || code.TokenTTLSeconds != 7200 ||
		code.URL != fmt.Sprintf("http://127.0.0.1:%d/api/mcp", port) || strings.Contains(string(body), "bbk_") ||
		!strings.Contains(code.Prompt, "--from http://127.0.0.1:") {
		t.Fatalf("code: %d %s", st, body)
	}
	// Exchange lives on the MCP listener.
	post := func(req pairing.ExchangeRequest) (int, pairing.ExchangeResponse) {
		raw, _ := json.Marshal(req)
		res, err := http.Post(fmt.Sprintf("http://127.0.0.1:%d/api/connect/exchange", port), "application/json", bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var out pairing.ExchangeResponse
		_ = json.NewDecoder(res.Body).Decode(&out)
		return res.StatusCode, out
	}
	if st, r := post(pairing.ExchangeRequest{Code: code.Code, Preview: true}); st != 200 || r.Auth.Token != "" {
		t.Fatalf("preview %d %+v", st, r)
	}
	st2, ex := post(pairing.ExchangeRequest{Code: code.Code})
	if st2 != 200 || !strings.HasPrefix(ex.Auth.Token, "bbk_") || ex.Level != "operate" || ex.Role != pairing.AudienceResearch {
		t.Fatalf("exchange %d %+v", st2, ex)
	}
	if st2, _ = post(pairing.ExchangeRequest{Code: code.Code}); st2 != http.StatusUnauthorized {
		t.Fatalf("replay %d", st2)
	}
	// The key opens the MCP endpoint and stops working once revoked.
	mcpCall := func() int {
		req, _ := http.NewRequest(http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d/api/mcp", port), strings.NewReader(`{}`))
		req.Header.Set("Authorization", "Bearer "+ex.Auth.Token)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		return res.StatusCode
	}
	if c := mcpCall(); c == http.StatusUnauthorized {
		t.Fatalf("valid key rejected: %d", c)
	}
	st, body = call("GET", "/api/dev/connect/tokens", "")
	var list struct{ Tokens []pairing.View }
	if st != 200 || json.Unmarshal(body, &list) != nil || len(list.Tokens) != 1 || strings.Contains(string(body), ex.Auth.Token) {
		t.Fatalf("list %d %s", st, body)
	}
	if st, _ = call("POST", "/api/dev/connect/revoke", fmt.Sprintf(`{"id":%q}`, list.Tokens[0].ID)); st != 200 {
		t.Fatalf("revoke %d", st)
	}
	if c := mcpCall(); c != http.StatusUnauthorized {
		t.Fatalf("revoked key accepted: %d", c)
	}
}

func TestResearchConnectNeedsMCPListener(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop() })
	app := newWebApp()
	s.deploy.RegConnectAPI(app.Group("/api/dev"))
	req := httptest.NewRequest("POST", "/api/dev/connect/code", strings.NewReader(`{}`))
	req.Host = "127.0.0.1:8000"
	res, err := app.Test(req, 5000)
	if err != nil || res.StatusCode != http.StatusConflict {
		t.Fatalf("%v %v", err, res)
	}
}
