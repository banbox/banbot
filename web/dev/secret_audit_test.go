package dev

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/rtenv"
)

// Every credential of the audit configuration starts with this prefix, so a single pattern finds a leak.
var auditSecret = regexp.MustCompile(`ZzSecret[A-Za-z0-9]*`)

const auditBase = `name: audit
markets:
  crypto: {venue: binance, options: {apiKey: ZzSecretMarketOption}}
venues:
  binance:
    fees: {linear: {taker: 0.0005}}
    options: {apiKey: ZzSecretVenueOption}
time_start: '20260101'
time_end: '20260201'
wallet_amounts: {USDT: 1000}
stake_amount: 10
pairs: ['BTC/USDT:USDT']
run_policy:
  - name: ma:demo
accounts:
  paper:
    api_server: {pwd: ZzSecretAccountPwd, role: admin}
    prod: {api_key: ZzSecretApiKey, api_secret: "ZzSecretApiSecret", password: 'ZzSecretApiPass', uid: visible-uid}
    test: {api_key: ZzSecretTestKey, extra: {signer: ZzSecretSigner}}
    rpc_channels:
      - {name: acc, corp_secret: ZzSecretAccCorp, chat_id: ZzSecretAccChat, webhook: 'https://h.example/ZzSecretAccHook'}
rpc_channels:
  tg: {type: telegram, token: ZzSecretTgToken, chat_id: ZzSecretChatId, proxy: 'http://u:ZzSecretProxyPw@127.0.0.1:1'}
  wx:
    type: wework
    corp_id: ZzSecretCorpId
    agent_id: ZzSecretAgentId
    corp_secret: ZzSecretCorpSecret
    touser: ZzSecretToUser
mail: {enable: false, host: smtp.example.com, username: ZzSecretMailUser, password: ZzSecretMailPw}
signal_push: {secret: ZzSecretSignal}
llm_models:
  m: {api_key: ZzSecretLlmKey, base_url: 'https://u:ZzSecretLlmUrl@llm.example/v1'}
api_server:
  jwt_secret_key: ZzSecretJwt
  users:
    - {user: admin, pwd: ZzSecretUserPwd, pwd_hash: ZzSecretHash}
# password: ZzSecretCommented
`

const auditLocal = `database:
  url: postgresql://banbot:ZzSecretDbPw@127.0.0.1:1/banbot?sslmode=disable
  sid_registry_url: postgresql://banbot:ZzSecretRegistryPw@127.0.0.1:1/reg
`

// No response of the developer API may carry a credential of the configuration or of a stored task.
func TestDevAPINeverReturnsCredentials(t *testing.T) {
	root := t.TempDir()
	dataDir, stratDir := filepath.Join(root, "data"), filepath.Join(root, "strat")
	write := func(name, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(name), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(dataDir, "config.yml"), auditBase)
	write(filepath.Join(dataDir, "config.local.yml"), auditLocal)
	write(filepath.Join(stratDir, "go.mod"), "module audit\n")
	server := newDevServer(DevDeps{Data: &data.RuntimeDeps{Env: &rtenv.Env{Config: config.NewSpecWithDirs(nil, dataDir, stratDir)}}})
	t.Cleanup(func() { server.Stop(); server.Join() })
	stored := auditBase + auditLocal
	qu, conn, err := server.Conn()
	if err != nil {
		t.Fatal(err)
	}
	task, addErr := qu.AddTask(context.Background(), ormu.AddTaskParams{Mode: "backtest", Path: "p", Status: ormu.BtStatusDone, Config: stored})
	conn.Close()
	if addErr != nil {
		t.Fatal(addErr)
	}
	report := filepath.Join(server.BacktestDir(), "p")
	write(filepath.Join(report, "config.yml"), stored)
	write(filepath.Join(report, "detail.json"), "{}")

	app := newDevHTTPApp("")
	server.RegAPI(app.Group("/api/dev"))
	call := func(method, path string, query url.Values, body any) (int, string) {
		t.Helper()
		var reader io.Reader
		if body != nil {
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			reader = strings.NewReader(string(raw))
		}
		req := httptest.NewRequest(method, path+"?"+query.Encode(), reader)
		req.Host = "localhost:8000"
		req.Header.Set("Content-Type", "application/json")
		rsp, err := app.Test(req, 60000)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		defer rsp.Body.Close()
		out, err := io.ReadAll(rsp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if found := auditSecret.FindAllString(string(out), -1); found != nil {
			t.Errorf("%s %s?%s returned %d credentials, first %s", method, path, query.Encode(), len(found), found[0])
		}
		return rsp.StatusCode, string(out)
	}

	id := strconv.FormatInt(task.ID, 10)
	queries := []url.Values{}
	for _, file := range []string{"@config.yml", "@config.local.yml", "@backtest/p/config.yml"} {
		queries = append(queries, url.Values{"task_id": {id}, "id": {id}, "path": {file}, "paths": {"@config.yml", "@config.local.yml"},
			"file": {"base"}, "config": {"true"}, "type": {"assets"}})
	}
	queries = append(queries, url.Values{"task_id": {id}, "file": {"local"}, "config": {"true"}})
	// listing strategies builds the strategy project, which this one can not be
	seen := map[string]bool{"/api/dev/available_strats": true, "/api/dev/strategy_catalog": true}
	for _, route := range app.GetRoutes(true) {
		if route.Method != http.MethodGet || seen[route.Path] || !strings.HasPrefix(route.Path, "/api/dev/") ||
			strings.HasSuffix(route.Path, "/ws") || strings.Contains(route.Path, ":") {
			continue
		}
		seen[route.Path] = true
		for _, query := range queries {
			call(http.MethodGet, route.Path, query, nil)
		}
	}

	// The editor view round-trips: saving it unchanged, or with an unrelated edit, keeps every credential.
	_, body := call(http.MethodGet, "/api/dev/texts", url.Values{"paths": {"@config.yml", "@config.local.yml"}}, nil)
	var texts struct {
		Files map[string]string `json:"files"`
	}
	if err := json.Unmarshal([]byte(body), &texts); err != nil || len(texts.Files) != 2 {
		t.Fatalf("editor texts = %s, %v", body, err)
	}
	for name, content := range map[string]string{"config.yml": auditBase, "config.local.yml": auditLocal} {
		_, body = call(http.MethodGet, "/api/dev/text", url.Values{"path": {"@" + name}}, nil)
		var text struct{ Data, Digest string }
		if err := json.Unmarshal([]byte(body), &text); err != nil {
			t.Fatal(err)
		}
		status, saved := call(http.MethodPost, "/api/dev/save_text", nil, map[string]any{"path": "@" + name,
			"content": text.Data + "# edited\n", "digest": text.Digest})
		after, err := os.ReadFile(filepath.Join(dataDir, name))
		if status != http.StatusOK || err != nil || string(after) != content+"# edited\n" {
			t.Fatalf("save %s = %d %s\n%s", name, status, saved, after)
		}
	}
	// Submitting the editor text restores the credentials; drafts of a stored run are placeholders too.
	configs := map[string]any{"configs": texts.Files, "paths": []string{"@config.yml", "@config.local.yml"}}
	call(http.MethodPost, "/api/dev/backtest_preflight", nil, configs)
	call(http.MethodPost, "/api/dev/factor_params_draft", nil, configs)
	_, body = call(http.MethodGet, "/api/dev/backtest_snapshot", url.Values{"task_id": {id}, "config": {"true"}}, nil)
	var snapshot struct{ Config string }
	if err := json.Unmarshal([]byte(body), &snapshot); err != nil || !strings.Contains(snapshot.Config, "visible-uid") {
		t.Fatalf("backtest snapshot lost the config: %s, %v", body, err)
	}
	call(http.MethodPost, "/api/dev/backtest_preflight", nil, map[string]any{"configs": map[string]string{"@config.yml": snapshot.Config}, "paths": []string{"@config.yml"}})
}
