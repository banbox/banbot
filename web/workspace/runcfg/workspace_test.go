package runcfg

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

const workspaceYAML = `database:
  url: postgresql://ws:${OVERLAY_PW}@127.0.0.1:5432/ux
  sid_registry_url: postgresql://ws:sid-secret-pw@127.0.0.1:5432/sid
  db_type: timescale
pairs: [BTC]
markets: {other: {venue: binance, type: spot, quote: USDT}}
stake_pct: 10
time_start: "20200101"
mail: {enable: true, password: mail-secret-pw}
api_server: {jwt_secret_key: jwt-secret-pw}
llm_models: {m: {api_key: llm-secret-pw, base_url: "http://127.0.0.1"}}
rpc_channels: {c: {type: wework, corp_secret: rpc-secret-pw}}
accounts:
  a:
    no_trade: true
    proxy: http://u:proxy-secret-pw@127.0.0.1:1
    prod: {api_key: exchange-secret-pw, api_secret: "${OVERLAY_PW}"}
exchange_token: other-secret-pw
`

func TestWorkspaceUnder(t *testing.T) {
	t.Setenv("OVERLAY_PW", "env-secret-pw")
	dir := t.TempDir()
	file := filepath.Join(dir, "config.yml")
	if err := os.WriteFile(file, []byte(workspaceYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	ws := Workspace{Files: []string{file}}
	expand := func(p string) (string, error) { return filepath.Join(dir, p), nil }
	load := func(client string, databaseOnly bool) (map[string]any, []string) {
		t.Helper()
		merged, order, scrub, err := ws.Under(expand, map[string]string{"c.yml": client}, []string{"c.yml"}, databaseOnly)
		if err != nil {
			t.Fatal(err)
		}
		if order[len(order)-1] != "c.yml" || len(order) != 2 {
			t.Fatalf("the client file must be the last layer: %v", order)
		}
		if got := scrub("dial env-secret-pw sid-secret-pw"); !databaseOnly && !strings.Contains(client, "url:") && strings.Contains(got, "secret-pw") {
			t.Fatalf("not scrubbed: %s", got)
		}
		var layer map[string]any
		if err := yaml.Unmarshal([]byte(merged[order[0]]), &layer); err != nil {
			t.Fatal(err)
		}
		for _, secret := range []string{"mail-", "jwt-", "llm-", "rpc-", "proxy-", "exchange-", "other-"} {
			if strings.Contains(merged[order[0]], secret+"secret-pw") {
				t.Fatalf("%ssecret-pw laid below the client", secret)
			}
		}
		return layer, order
	}

	layer, _ := load("name: x\n", false)
	database := layer["database"].(map[string]any)
	if database["url"] != "postgresql://ws:env-secret-pw@127.0.0.1:5432/ux" || database["sid_registry_url"] == nil {
		t.Fatalf("database = %v", database)
	}
	if prod := layer["accounts"].(map[string]any)["a"].(map[string]any); prod["prod"] != nil || prod["proxy"] != nil {
		t.Fatalf("account credentials kept: %v", prod)
	}
	if layer["pairs"] == nil || layer["stake_pct"] != 10 {
		t.Fatalf("omitted keys must come from the workspace: %v", layer)
	}

	// a client that names another database gets none of the workspace's links
	layer, _ = load("database: {url: \"postgresql://me@127.0.0.1:1/x\"}\n", false)
	if database := layer["database"].(map[string]any); database["url"] != nil || database["sid_registry_url"] != nil || database["db_type"] != "timescale" {
		t.Fatalf("database = %v", database)
	}

	// collections a client declares replace the workspace's instead of merging with them
	layer, _ = load("markets: {crypto: {venue: binance}}\npairs: [ETH]\nstake_amount: 5\n", false)
	if layer["markets"] != nil || layer["pairs"] != nil || layer["stake_pct"] != nil {
		t.Fatalf("replaced keys kept: %v", layer)
	}

	layer, _ = load("name: x\n", true)
	if len(layer) != 1 || layer["database"] == nil {
		t.Fatalf("database only = %v", layer)
	}
}
