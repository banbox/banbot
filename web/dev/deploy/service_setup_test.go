package deploy

import (
	"encoding/json"
	"github.com/banbox/banbot/strat/engine"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/web/workspace/setup"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5/pgproto3"
)

func setupTestApp(t *testing.T) (*fiber.App, string) {
	t.Helper()
	dir := t.TempDir()
	server := newTestDevServer(dir)
	server.SetupOnly = true
	t.Cleanup(func() { server.Stop() })
	app := fiber.New()
	server.RegSetupAPI(app)
	return app, dir
}

func setupRequest(t *testing.T, app *fiber.App, method, path string, payload any, expected int) map[string]any {
	t.Helper()
	status, result, err := editorRequest(app, method, "/setup"+path, payload)
	if err != nil || status != expected {
		t.Fatalf("%s %s: status=%d expected=%d %v", method, path, status, expected, err)
	}
	// the form reads the failing fields from the error details
	if fe, ok := result["error"].(map[string]any); ok {
		result["fields_errors"] = fe["details"]
	}
	return result
}

func TestSetupConfigEditsOnlySelectedFields(t *testing.T) {
	app, dir := setupTestApp(t)
	path := filepath.Join(dir, "config.local.yml")
	before := "markets: {crypto: {venue: binance, type: linear}}\nvenues: {binance: {fees: {spot: {taker: 0.001}}}}\n" +
		"accounts: {alice: {venue: binance, prod: {api_key: '${ALICE_KEY}', api_secret: alice-private}}, bob: {no_trade: false}}\n" +
		"third_party: {custom: [0, false, null, '1']}\n"
	if err := os.WriteFile(path, []byte(before), 0600); err != nil {
		t.Fatal(err)
	}
	data := setupRequest(t, app, http.MethodGet, "/config?account=alice", nil, 200)
	raw, _ := json.Marshal(data)
	if strings.Contains(string(raw), "alice-private") || !strings.Contains(string(raw), "${ALICE_KEY}") {
		t.Fatal("secret projection is incorrect")
	}
	values := make(map[string]any)
	for _, item := range data["fields"].([]any) {
		field := item.(map[string]any)
		values[field["key"].(string)] = field["value"]
	}
	if values["market.label"] != "crypto" || values["market.venue"] != "binance" || values["market.type"] != "linear" ||
		values["account.venue"] != "binance" || values["account.api_key"] != "${ALICE_KEY}" {
		t.Fatalf("form does not read the markets schema: %v", values)
	}
	change := map[string]any{"digest": data["digest"], "changes": map[string]any{
		"database.url": "postgresql://test:database-private@127.0.0.1:5432/qdb?sslmode=disable",
		"market.type":  "spot", "time_start": "20260101",
		"account.name": "new_account", "account.api_secret": "${NEW_ACCOUNT_SECRET}",
	}}
	saved := setupRequest(t, app, http.MethodPost, "/config", change, 200)
	encoded, _ := json.Marshal(saved)
	if strings.Contains(string(encoded), "database-private") || strings.Contains(string(encoded), "alice-private") {
		t.Fatal("save response exposed a credential")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	root, err := setup.ParseYAML(after)
	if err != nil || setup.Lookup(root, []string{"accounts", "new_account", "no_trade"}).Value != "true" {
		t.Fatal("new account must default to no_trade")
	}
	// the only configured market is edited in place; credentials sit beside the account's venue
	if setup.Lookup(root, []string{"markets", "crypto", "type"}).Value != "spot" ||
		setup.Lookup(root, []string{"markets", "crypto", "venue"}).Value != "binance" ||
		setup.Lookup(root, []string{"accounts", "new_account", "prod", "api_secret"}).Value != "${NEW_ACCOUNT_SECRET}" ||
		setup.Lookup(root, []string{"market_type"}) != nil || setup.Lookup(root, []string{"exchange"}) != nil {
		t.Fatalf("save did not write the markets schema:\n%s", after)
	}
	for _, fragment := range []string{"alice-private", "bob: {no_trade: false}", "custom: [0, false, null, '1']", "taker: 0.001"} {
		if !strings.Contains(string(after), fragment) {
			t.Fatalf("save lost untouched field %q", fragment)
		}
	}
	setupRequest(t, app, http.MethodPost, "/config", change, 409)
}

func TestSetupYAMLReservedPathsAndCredentialRoundTrip(t *testing.T) {
	app, dir := setupTestApp(t)
	path := filepath.Join(dir, "config.yml")
	initial := "# copied-password\ndatabase: {url: 'postgres://user:db-plain@host:5432/data'}\n" +
		"plugins: {data_provider: {proxy: 'https://user:proxy-plain@host', custom: null, access_token: '${PROVIDER_TOKEN}'}}\n"
	if err := os.WriteFile(path, []byte(initial), 0600); err != nil {
		t.Fatal(err)
	}
	data := setupRequest(t, app, http.MethodGet, "/yaml?file=base", nil, 200)
	projected := data["data"].(string)
	if strings.Contains(projected, "plain") || strings.Contains(projected, "copied-password") || !strings.Contains(projected, "${PROVIDER_TOKEN}") {
		t.Fatal("YAML exposed credentials or removed a reference")
	}
	payload := map[string]any{"file": "base", "content": strings.Replace(projected, "custom: null", "custom: false", 1), "digest": data["digest"]}
	setupRequest(t, app, http.MethodPost, "/yaml", payload, 200)
	after, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(after), "custom: false") || !strings.Contains(string(after), "db-plain") || !strings.Contains(string(after), "proxy-plain") {
		t.Fatal("YAML edit lost a masked value or extension field")
	}
	for _, bad := range []string{"../config.yml", "/config.yml", "local/../base"} {
		setupRequest(t, app, http.MethodGet, "/yaml?file="+bad, nil, 400)
	}
	outside := filepath.Join(t.TempDir(), "config.local.yml")
	if err := os.WriteFile(outside, []byte("outside: private\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "config.local.yml")); err != nil {
		t.Fatal(err)
	}
	setupRequest(t, app, http.MethodGet, "/yaml?file=local", nil, 400)
	payload["file"] = "local"
	setupRequest(t, app, http.MethodPost, "/yaml", payload, 400)
}

// Every value under accounts.<name>.(prod|test).extra is a secret whatever its key, and survives an edit masked.
func TestSetupYAMLMasksAccountCredentialExtras(t *testing.T) {
	app, dir := setupTestApp(t)
	path := filepath.Join(dir, "config.yml")
	initial := "name: bot\naccounts:\n  main:\n    venue: longbridge\n    prod:\n      api_key: KEY-MATERIAL\n" +
		"      api_secret: SECRET-MATERIAL\n      password: PASS-MATERIAL\n      uid: ACCOUNT-ID\n      token: TOKEN-MATERIAL\n" +
		"      extra: {refresh_token: REFRESH-MATERIAL, plain_name: PLAIN-MATERIAL, signer: {pem: SIGNER-MATERIAL}, account_no: 4242424242}\n" +
		"    test:\n      extra: {plain_name: TEST-MATERIAL}\n"
	if err := os.WriteFile(path, []byte(initial), 0600); err != nil {
		t.Fatal(err)
	}
	data := setupRequest(t, app, http.MethodGet, "/yaml?file=base", nil, 200)
	projected := data["data"].(string)
	secrets := []string{"KEY-MATERIAL", "SECRET-MATERIAL", "PASS-MATERIAL", "TOKEN-MATERIAL", "REFRESH-MATERIAL",
		"PLAIN-MATERIAL", "SIGNER-MATERIAL", "4242424242", "TEST-MATERIAL"}
	for _, secret := range secrets {
		if strings.Contains(projected, secret) {
			t.Fatalf("YAML exposed %s:\n%s", secret, projected)
		}
	}
	if !strings.Contains(projected, "ACCOUNT-ID") || !strings.Contains(projected, "plain_name") {
		t.Fatalf("YAML lost the account id or the extra keys:\n%s", projected)
	}
	payload := map[string]any{"file": "base", "content": strings.Replace(projected, "name: bot", "name: renamed", 1), "digest": data["digest"]}
	setupRequest(t, app, http.MethodPost, "/yaml", payload, 200)
	after, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(after), "name: renamed") {
		t.Fatalf("YAML edit was not saved: %v\n%s", err, after)
	}
	for _, secret := range secrets {
		if !strings.Contains(string(after), secret) {
			t.Fatalf("YAML edit lost the masked value %s:\n%s", secret, after)
		}
	}
}

func TestSetupRejectsCrossOriginAndInvalidProbeFields(t *testing.T) {
	app, _ := setupTestApp(t)
	req := httptest.NewRequest(http.MethodGet, "/setup/config", nil)
	req.Header.Set("Host", "dev.local")
	req.Header.Set("Origin", "https://other.local")
	rsp, err := app.Test(req, -1)
	if err != nil || rsp.StatusCode != 403 {
		t.Fatalf("setup accepted cross-origin request: %v", err)
	}
	rsp.Body.Close()
	read := setupRequest(t, app, http.MethodGet, "/config", nil, 200)
	raw := setupRequest(t, app, http.MethodPost, "/test", map[string]any{
		"digest": read["digest"], "target": "market", "changes": map[string]any{
			"market.label": "crypto", "market.venue": "binance; touch marker", "market.type": "spot",
		},
	}, 400)
	if raw["fields_errors"].(map[string]any)["market.venue"] != "invalid" {
		t.Fatal("invalid venue name did not identify the form field")
	}
	// market fields need the label of the market they edit when none is configured yet
	raw = setupRequest(t, app, http.MethodPost, "/test", map[string]any{
		"digest": read["digest"], "target": "market", "changes": map[string]any{"market.venue": "binance"},
	}, 400)
	if raw["fields_errors"].(map[string]any)["market.label"] != "required" {
		t.Fatal("a market edit without a label did not identify the label field")
	}
	// a venue the registry does not know is reported on the venue field without a network request
	raw = setupRequest(t, app, http.MethodPost, "/test", map[string]any{
		"digest": read["digest"], "target": "market", "changes": map[string]any{"market.label": "crypto", "market.venue": "no_such_venue"},
	}, 422)
	if raw["fields_errors"].(map[string]any)["market.venue"] != "invalid" {
		t.Fatal("unknown venue did not identify the form field")
	}
	setupRequest(t, app, http.MethodPost, "/test", map[string]any{
		"digest": read["digest"], "target": "database", "changes": map[string]any{
			"database.url": "postgres://ignored/db?host=%2Ftmp",
		},
	}, 400)
}

func TestSetupProbeRetriesCorrectedDatabaseDraft(t *testing.T) {
	app, dir := setupTestApp(t)
	read := setupRequest(t, app, http.MethodGet, "/config", nil, 200)
	data := map[string]any{"digest": read["digest"], "target": "database", "changes": map[string]any{}}
	missing := setupRequest(t, app, http.MethodPost, "/test", data, 422)
	if missing["fields_errors"].(map[string]any)["database.url"] != "required" {
		t.Fatal("missing URL did not identify the database field")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(5 * time.Second))
		backend := pgproto3.NewBackend(conn, conn)
		if _, err := backend.ReceiveStartupMessage(); err != nil {
			return
		}
		backend.Send(&pgproto3.AuthenticationOk{})
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		if backend.Flush() != nil {
			return
		}
		if _, err := backend.Receive(); err != nil {
			return
		}
		backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		_ = backend.Flush()
	}()
	data["changes"] = map[string]any{"database.url": "postgres://user@" + listener.Addr().String() + "/test?sslmode=disable"}
	success := setupRequest(t, app, http.MethodPost, "/test", data, 200)
	if success["ok"] != true {
		t.Fatal("database probe failed")
	}
	if _, err := os.Stat(filepath.Join(dir, "config.local.yml")); !os.IsNotExist(err) {
		t.Fatal("connection test persisted the candidate")
	}
}

func TestSetupCreatesFirstBacktestPolicyWithoutReplacingExistingPolicy(t *testing.T) {
	const name = "onboarding:example"
	strat.RegisterStrategy(name, func(*config.RunPolicyConfig) *strat.TradeStrat { return nil })
	t.Cleanup(func() { engine.UnregisterStrategy(name) })
	app, dir := setupTestApp(t)
	read := setupRequest(t, app, http.MethodGet, "/config", nil, 200)
	payload := map[string]any{"digest": read["digest"], "changes": map[string]any{
		"market.label": "crypto", "market.venue": "binance", "market.type": "spot", "time_start": "20260101",
		"base_currency": "USDT", "stake_amount": 15, "starter.strategy": name,
		"starter.pair": "BTC/USDT", "starter.balance": 1000,
	}}
	saved := setupRequest(t, app, http.MethodPost, "/config", payload, 200)
	spec, err := config.LoadSpec(&config.LoadOptions{DataDir: dir}, false)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := spec.ForRuntime()
	if err != nil {
		t.Fatal(err)
	}
	cfg := snapshot.View()
	if market := cfg.Markets["crypto"]; market == nil || market.Venue != "binance" || market.Type != "spot" || cfg.BaseCurrency != "USDT" {
		t.Fatalf("saved values did not produce the markets schema: %+v", cfg.Markets)
	}
	if cfg.WalletAmounts["USDT"] != 1000 || len(cfg.Policies) != 1 || cfg.Policies[0].Name != name ||
		cfg.Policies[0].RunTimeframes[0] != "5m" || cfg.Policies[0].Pairs[0] != "BTC/USDT" {
		t.Fatal("saved values did not produce a normalized example backtest")
	}
	payload["digest"] = saved["digest"]
	setupRequest(t, app, http.MethodPost, "/config", payload, 400)
}
