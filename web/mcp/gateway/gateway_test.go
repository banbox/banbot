package gateway_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/rtenv"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/live"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/gofiber/fiber/v2"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	clientToken = "client_token_0123456789_abcdefghijklmn"
	broadToken  = "broader_token_0123456789_abcdefghijklmn"
	eastSecret  = "east_node_token_0123456789_abcdefghijklmn"
	westSecret  = "west_node_token_0123456789_abcdefghijklmn"
	audience    = "banbot-mcp-test"
)

type botFixture struct {
	*httptest.Server
	calls  atomic.Int64
	probes atomic.Int64
	stall  atomic.Bool
	ready  chan struct{}
}

func startBot(t *testing.T, account, env, secret string) *botFixture {
	t.Helper()
	t.Setenv(env, secret)
	app := fiber.New()
	accounts := map[string]*config.AccountConfig{account: {}}
	deps := &biz.RuntimeDeps{
		Env:            &rtenv.Env{Config: config.NewSnapshot(&config.Config{Accounts: accounts})},
		DefaultAccount: account, Accounts: rtenv.NewAccountBook(accounts), Orders: ormo.NewOrderState()}
	live.RegisterBotAPI(app.Group("/api/bot"), deps)
	err := live.RegisterGatewayReadAPI(app, deps, config.GatewayReadConfig{
		TokenEnv: env, Grants: map[string][]string{"operator": {account}},
	})
	if err != nil {
		t.Fatal(err)
	}
	bot := &botFixture{ready: make(chan struct{}, 1)}
	bot.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == gateway.NodeReadPath {
			if r.Header.Get(gateway.AuthorizeOnlyHeader) == "1" {
				bot.probes.Add(1)
			} else {
				bot.calls.Add(1)
			}
			if bot.stall.Load() {
				_, _ = io.Copy(io.Discard, r.Body)
				bot.ready <- struct{}{}
				select {
				case <-r.Context().Done():
				case <-time.After(3 * time.Second):
				}
				return
			}
		}
		res, err := app.Test(r, 5000)
		if err != nil {
			http.Error(w, "fixture unavailable", http.StatusInternalServerError)
			return
		}
		defer res.Body.Close()
		for name, values := range res.Header {
			for _, value := range values {
				w.Header().Add(name, value)
			}
		}
		w.WriteHeader(res.StatusCode)
		_, _ = io.Copy(w, res.Body)
	}))
	t.Cleanup(bot.Close)
	return bot
}

type clientGrant struct {
	Digest    string              `json:"sha256"`
	Subject   string              `json:"subject"`
	Audience  string              `json:"audience"`
	IssuedAt  time.Time           `json:"issued_at"`
	ExpiresAt time.Time           `json:"expires_at"`
	Grants    map[string][]string `json:"grants"`
}

func grant(token string, grants map[string][]string) clientGrant {
	now := time.Now().UTC()
	return clientGrant{fmt.Sprintf("%x", sha256.Sum256([]byte(token))), "operator", audience, now.Add(-time.Minute), now.Add(10 * time.Minute), grants}
}

func writeJSON(t *testing.T, path string, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".new", raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".new", path); err != nil {
		t.Fatal(err)
	}
}

func writeRegistry(t *testing.T, path string, tokens []clientGrant, revoked ...string) {
	t.Helper()
	writeJSON(t, path, map[string]any{"tokens": tokens, "revoked_sha256": revoked})
}

func createGateway(t *testing.T, nodes ...map[string]any) (string, string) {
	t.Helper()
	dir := t.TempDir()
	path, store := filepath.Join(dir, "gateway.json"), filepath.Join(dir, "tokens.json")
	writeJSON(t, path, map[string]any{"audience": audience, "token_file": store, "nodes": nodes})
	return path, store
}

func serveGateway(t *testing.T, path string) *httptest.Server {
	t.Helper()
	g, err := gateway.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(g.Handler())
	t.Cleanup(srv.Close)
	return srv
}

type bearerTransport string

func (token bearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+string(token))
	return http.DefaultTransport.RoundTrip(req)
}

func connect(t *testing.T, url, bearer string) *protocol.ClientSession {
	t.Helper()
	c := protocol.NewClient(&protocol.Implementation{Name: "gateway-smoke"}, nil)
	s, err := c.Connect(t.Context(), &protocol.StreamableClientTransport{
		Endpoint: url + mcp.HTTPPath, HTTPClient: &http.Client{Transport: bearerTransport(bearer)},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

type readResult struct {
	RequestID string `json:"request_id"`
	Source    struct {
		NextCursor *string `json:"next_cursor"`
	} `json:"source"`
	Data struct {
		Node      string          `json:"node"`
		Account   string          `json:"account"`
		Cached    bool            `json:"cached"`
		UpdatedAt time.Time       `json:"updated_at"`
		DataAt    *time.Time      `json:"data_at"`
		Source    json.RawMessage `json:"source"`
		Data      json.RawMessage `json:"data"`
	} `json:"data"`
	Error *mcp.ToolError `json:"error"`
}

func read(ctx context.Context, s *protocol.ClientSession, tool string, args map[string]any) (readResult, error) {
	res, err := s.CallTool(ctx, &protocol.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		return readResult{}, err
	}
	raw, err := json.Marshal(res.StructuredContent)
	if err != nil {
		return readResult{}, err
	}
	var result readResult
	err = json.Unmarshal(raw, &result)
	if err == nil && res.IsError != (result.Error != nil) {
		err = fmt.Errorf("unexpected protocol error result: %s", raw)
	}
	return result, err
}

func call(t *testing.T, s *protocol.ClientSession, tool string, args map[string]any, stage string) readResult {
	t.Helper()
	r, err := read(t.Context(), s, tool, args)
	if err != nil || stage == "" && r.Error != nil || stage != "" && (r.Error == nil || r.Error.Stage != stage) {
		t.Fatalf("%s expected stage %q, got %+v, %v", tool, stage, r.Error, err)
	}
	return r
}

func TestTwoNodeGatewaySmoke(t *testing.T) {
	east := startBot(t, "paper", "EAST_NODE_TOKEN", eastSecret)
	west := startBot(t, "hedge", "WEST_NODE_TOKEN", westSecret)
	path, store := createGateway(t,
		map[string]any{"id": "east", "url": east.URL, "token_env": "EAST_NODE_TOKEN", "max_page_size": 3, "max_concurrency": 1, "timeout_ms": 750},
		map[string]any{"id": "west", "url": west.URL, "token_env": "WEST_NODE_TOKEN", "cache_ttl_ms": 0})
	narrow := grant(clientToken, map[string][]string{"east": {"paper"}, "west": {"hedge"}})
	broad := grant(broadToken, map[string][]string{"east": {"paper", "hedge"}})
	writeRegistry(t, store, []clientGrant{narrow, broad})
	srv := serveGateway(t, path)
	session := connect(t, srv.URL, clientToken)
	tools, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tool := range tools.Tools {
		names = append(names, tool.Name)
	}
	if want := []string{"get_balance", "get_bot_info", "get_exec_status", "get_fleet_overview", "get_fleet_risk", "get_performance", "get_risk_summary", "list_fleet_orders", "list_nodes", "list_orders", "list_strat_jobs"}; !reflect.DeepEqual(names, want) {
		t.Fatalf("tools: %v", names)
	}
	listing, err := session.CallTool(t.Context(), &protocol.CallToolParams{Name: "list_nodes"})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(listing.StructuredContent)
	if listing.IsError || !bytes.Contains(raw, []byte(`"max_page_size":3`)) || bytes.Contains(raw, []byte(east.URL)) {
		t.Fatalf("unexpected node list: %s", raw)
	}
	if result, err := session.CallTool(t.Context(), &protocol.CallToolParams{Name: "force_enter"}); err == nil && !result.IsError {
		t.Fatal("write unexpectedly available")
	}
	e := map[string]any{"node": "east", "account": "paper"}
	w := map[string]any{"node": "west", "account": "hedge"}
	first := call(t, session, "list_strat_jobs", e, "").Data
	second := call(t, session, "list_strat_jobs", e, "").Data
	if first.Node != "east" || first.Account != "paper" || first.UpdatedAt.IsZero() || len(first.Source) == 0 || first.Cached ||
		!second.Cached || !first.UpdatedAt.Equal(second.UpdatedAt) || east.calls.Load() != 1 || east.probes.Load() != 1 ||
		first.DataAt == nil || first.DataAt.IsZero() || first.DataAt.After(first.UpdatedAt) ||
		second.DataAt == nil || !first.DataAt.Equal(*second.DataAt) {
		t.Fatalf("unexpected cache or provenance: %+v and %+v", first, second)
	}
	if result := call(t, session, "list_strat_jobs", w, "").Data; result.Node != "west" || result.Account != "hedge" || result.Cached {
		t.Fatalf("incorrect second node: %+v", result)
	}
	call(t, session, "list_strat_jobs", map[string]any{"node": "east", "account": "hedge"}, "authorization")
	call(t, session, "list_orders", map[string]any{"node": "east", "account": "paper", "limit": 4}, "validation")
	for _, target := range []string{"../west", "east; whoami", west.URL} {
		call(t, session, "list_strat_jobs", map[string]any{"node": target, "account": "paper"}, "authorization")
	}
	if east.calls.Load() != 1 || west.calls.Load() != 1 {
		t.Fatal("gateway forwarded a denied request")
	}
	broadSession := connect(t, srv.URL, broadToken)
	if call(t, broadSession, "list_strat_jobs", e, "").Data.Cached {
		t.Fatal("different token reused a cache entry")
	}
	call(t, broadSession, "list_strat_jobs", map[string]any{"node": "east", "account": "hedge"}, "authorization")

	east.stall.Store(true)
	timed := make(chan error, 1)
	go func() {
		res, err := read(t.Context(), session, "get_balance", e)
		if err == nil && (res.Error == nil || res.Error.Stage != "timeout" ||
			res.Error.Code != mcp.CodeUnavailable || !res.Error.Retryable || res.Error.RetryAfterMS <= 0) {
			err = fmt.Errorf("expected timeout, got %+v", res.Error)
		}
		timed <- err
	}()
	select {
	case <-east.ready:
	case <-time.After(5 * time.Second):
		t.Fatal("slow node did not start")
	}
	busy := call(t, session, "get_risk_summary", e, "rate_limit").Error
	if busy.Code != mcp.CodeRateLimited || !busy.Retryable || busy.RetryAfterMS <= 0 {
		t.Fatalf("missing retry contract: %+v", busy)
	}
	call(t, session, "list_strat_jobs", w, "")
	if err := <-timed; err != nil {
		t.Fatal(err)
	}
	east.stall.Store(false)
	srv.Close()
	for _, bot := range []*botFixture{east, west} {
		response, err := bot.Client().Get(bot.URL + "/api/bot/version")
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("bot stopped serving after gateway shutdown: %d", response.StatusCode)
		}
	}
	restarted := serveGateway(t, path)
	resumed := connect(t, restarted.URL, clientToken)
	call(t, resumed, "list_strat_jobs", e, "")
	call(t, resumed, "list_strat_jobs", w, "")
	west.Close()
	call(t, resumed, "list_strat_jobs", w, "unavailable")
	call(t, resumed, "list_strat_jobs", e, "")
	writeRegistry(t, store, []clientGrant{narrow, broad}, narrow.Digest)
	assertStatus(t, restarted.URL, clientToken, "", http.StatusUnauthorized)
	assertStatus(t, restarted.URL, broadToken, "", http.StatusMethodNotAllowed)
}

func assertStatus(t *testing.T, endpoint, token, origin string, want int) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, endpoint+mcp.HTTPPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != want {
		t.Fatalf("status %d, want %d", res.StatusCode, want)
	}
}

func TestGatewayTokenChecks(t *testing.T) {
	t.Setenv("EAST_NODE_TOKEN", eastSecret)
	path, store := createGateway(t, map[string]any{"id": "east", "url": "http://127.0.0.1:29999", "token_env": "EAST_NODE_TOKEN"})
	grants := map[string][]string{"east": {"paper"}}
	valid := grant(clientToken, grants)
	writeRegistry(t, store, []clientGrant{valid})
	srv := serveGateway(t, path)
	assertStatus(t, srv.URL, "", "", http.StatusUnauthorized)
	assertStatus(t, srv.URL, clientToken, "https://other.example", http.StatusForbidden)
	assertStatus(t, srv.URL, clientToken, "", http.StatusMethodNotAllowed)
	for _, check := range []struct {
		name  string
		token clientGrant
	}{
		{"wrong audience", func() clientGrant { g := valid; g.Audience = "another-gateway"; return g }()},
		{"expired", func() clientGrant { g := valid; g.ExpiresAt = g.IssuedAt.Add(time.Second); return g }()},
		{"future", func() clientGrant { g := valid; g.IssuedAt = g.IssuedAt.Add(5 * time.Minute); return g }()},
		{"excess lifetime", func() clientGrant { g := valid; g.ExpiresAt = g.IssuedAt.Add(25 * time.Hour); return g }()},
	} {
		t.Run(check.name, func(t *testing.T) {
			writeRegistry(t, store, []clientGrant{check.token})
			assertStatus(t, srv.URL, clientToken, "", http.StatusUnauthorized)
		})
	}
	writeRegistry(t, store, []clientGrant{grant(eastSecret, grants)})
	assertStatus(t, srv.URL, eastSecret, "", http.StatusUnauthorized)
	if err := os.Remove(store); err != nil {
		t.Fatal(err)
	}
	assertStatus(t, srv.URL, clientToken, "", http.StatusUnauthorized)
}

func TestGatewayFixedTargetsAndPagination(t *testing.T) {
	var redirected atomic.Bool
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirected.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	defer sink.Close()
	var requests atomic.Int64
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		deadline, err := time.Parse(time.RFC3339Nano, r.Header.Get(gateway.DeadlineHeader))
		if err != nil || !deadline.After(time.Now()) || time.Until(deadline) > 3*time.Second {
			t.Errorf("gateway deadline: %v (%v)", deadline, err)
		}
		if r.URL.Path != gateway.NodeReadPath || r.URL.RawQuery != "" || r.Method != http.MethodPost ||
			r.Header.Get("Authorization") != "Bearer "+eastSecret || r.Header.Get(gateway.SubjectHeader) != "operator" || r.Header.Get(gateway.AccountHeader) != "paper" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		var req struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if req.Name != "list_orders" {
			http.Redirect(w, r, sink.URL, http.StatusTemporaryRedirect)
			return
		}
		if r.Header.Get(gateway.AuthorizeOnlyHeader) == "1" {
			w.Header().Set(gateway.AuthorizeOnlyHeader, "1")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		seq := requests.Add(1)
		if req.Arguments["limit"] != float64(2) || seq == 1 && len(req.Arguments) != 1 || seq == 2 && req.Arguments["cursor"] != "NDI" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if seq == 1 {
			_, _ = io.WriteString(w, `{"source":{"next_cursor":"NDI"},"data":{"items":[9007199254740993]}}`)
		} else {
			_, _ = io.WriteString(w, `{"source":{"next_cursor":null},"data":{"items":[]}}`)
		}
	}))
	defer node.Close()
	secretFile := filepath.Join(t.TempDir(), "node.token")
	if err := os.WriteFile(secretFile, []byte(eastSecret+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, badURL := range []string{node.URL + "/../api/bot/ops", node.URL + "/%2e%2e", node.URL + "?secret=redacted", "http://example.com", "https://user:password@example.com"} {
		path, _ := createGateway(t, map[string]any{"id": "east", "url": badURL, "token_file": secretFile})
		if _, err := gateway.Load(path); err == nil || bytes.Contains([]byte(err.Error()), []byte(badURL)) {
			t.Fatalf("invalid node URL accepted or echoed: %v", err)
		}
	}
	path, store := createGateway(t, map[string]any{"id": "east", "url": node.URL, "token_file": secretFile, "max_page_size": 2})
	writeRegistry(t, store, []clientGrant{grant(clientToken, map[string][]string{"east": {"paper"}})})
	srv := serveGateway(t, path)
	session := connect(t, srv.URL, clientToken)
	args := map[string]any{"node": "east", "account": "paper"}
	first := call(t, session, "list_orders", args, "")
	if first.RequestID == "" || first.Source.NextCursor == nil || *first.Source.NextCursor != "NDI" ||
		string(first.Data.Source) != `{"next_cursor":"NDI"}` || string(first.Data.Data) != `{"items":[9007199254740993]}` {
		t.Fatalf("unexpected first page: %+v", first)
	}
	cached := call(t, session, "list_orders", args, "")
	if !cached.Data.Cached || cached.Source.NextCursor == nil || *cached.Source.NextCursor != "NDI" {
		t.Fatalf("cached page lost its cursor: %+v", cached)
	}
	args["cursor"] = "NDI"
	last := call(t, session, "list_orders", args, "")
	if last.Source.NextCursor != nil {
		t.Fatalf("terminal page has a cursor: %+v", last)
	}
	if requests.Load() != 2 {
		t.Fatal("next page reused previous page's cache")
	}
	call(t, session, "get_exec_status", map[string]any{"node": "east", "account": "paper"}, "unavailable")
	if redirected.Load() {
		t.Fatal("gateway followed a redirect beyond the node allowlist")
	}
}

func TestGatewayListenerPolicy(t *testing.T) {
	t.Setenv("EAST_NODE_TOKEN", eastSecret)
	dir := t.TempDir()
	store := filepath.Join(dir, "tokens.json")
	writeRegistry(t, store, nil)
	path := filepath.Join(dir, "gateway.json")
	for _, test := range []struct {
		listen string
		proxy  bool
		valid  bool
	}{
		{"", false, true},
		{"127.0.0.2:8010", false, true},
		{"[::1]:8010", false, true},
		{"localhost:8010", false, false},
		{":8010", false, false},
		{"0.0.0.0:8010", false, false},
		{"[::]:8010", false, false},
		{"192.0.2.1:8010", false, false},
		{"0.0.0.0:8010", true, true},
		{"broken", true, false},
	} {
		writeJSON(t, path, map[string]any{
			"listen": test.listen, "behind_trusted_proxy": test.proxy, "audience": audience, "token_file": store,
			"nodes": []map[string]string{{"id": "east", "url": "http://127.0.0.1:8011", "token_env": "EAST_NODE_TOKEN"}},
		})
		if _, err := gateway.Load(path); (err == nil) != test.valid {
			t.Errorf("listen %q, proxy %v: %v", test.listen, test.proxy, err)
		}
	}
}

func TestGatewayRedactsNodeToolError(t *testing.T) {
	t.Setenv("EAST_NODE_TOKEN", eastSecret)
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"error":{"code":"invalid_argument","stage":"private-stage","field":"private-field","reason":"private-reason","retryable":true,"retry_after_ms":5,"details":"private-details"}}`)
	}))
	defer node.Close()
	path, store := createGateway(t, map[string]any{"id": "east", "url": node.URL, "token_env": "EAST_NODE_TOKEN"})
	writeRegistry(t, store, []clientGrant{grant(clientToken, map[string][]string{"east": {"paper"}})})
	session := connect(t, serveGateway(t, path).URL, clientToken)
	result := call(t, session, "get_balance", map[string]any{"node": "east", "account": "paper"}, "validation")
	failure := result.Error
	if result.RequestID == "" || failure.Code != mcp.CodeInvalidArgument || failure.Field != "arguments" ||
		failure.Reason != "node rejected read arguments" || failure.Retryable || failure.RetryAfterMS != 0 || failure.Details != nil {
		t.Fatalf("unexpected public error: %+v", failure)
	}
}
