package deploy

import (
	"github.com/banbox/banbot/strat/engine"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	"golang.org/x/crypto/bcrypt"
)

// A managed deployment trades on the workspace feed, whatever feed the research source used.
func TestManagedConfigUsesWorkspaceFeed(t *testing.T) {
	dir := t.TempDir()
	hash, err := bcrypt.GenerateFromPassword([]byte("paper-dashboard"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("BANBOT_DEPLOY_TEST_HASH", string(hash))
	base, configErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, Env: config.EnvExpandAll(), DataDir: dir, ConfigData: `
config_version: 2
time_start: "2024-01-01T00:00:00Z"
markets:
  crypto: {venue: demo, type: linear}
database:
  url: postgresql://user:private-database@localhost/db
spider_addr: 127.0.0.1:19223
base_currency: USDT
wallet_amounts: {USDT: 1000}
pairs: ["BTC/USDT:USDT"]
execution:
  hub_socket: ./hub.sock
  funding_policy: explicit-zero
accounts:
  paper:
    api_server:
      pwd_hash: "${BANBOT_DEPLOY_TEST_HASH}"
  live:
    funding_policy: required-stream
    venue: demo
    prod: {api_key: private-venue-key, api_secret: private-venue-secret}
run_policy:
  - name: deploy-test
    run_timeframes: [1m]
    params: {period: 7}
`}, false)
	if configErr != nil {
		t.Fatal(configErr)
	}
	strat.RegisterStrategy("deploy-test", func(*config.RunPolicyConfig) *strat.TradeStrat { return &strat.TradeStrat{} })
	t.Cleanup(func() { engine.UnregisterStrategy("deploy-test") })
	workspace, research := base.View(), base.View().Clone()
	research.SpiderAddr = "127.0.0.1:19224"
	fields, err := managedConfig(base, workspace, research, &Draft{
		created: time.Now(),
		request: Request{Account: "paper", Port: 18081},
	})
	if err != nil || fields["spider_addr"] != "127.0.0.1:19223" {
		t.Fatalf("deployment must use the workspace feed: %v (%v)", fields["spider_addr"], err)
	}
}

// A base configuration without any execution key builds a managed paper config: nothing is required of the
// operator (the robot derives the declaration and hosts its Hub in-process), and an explicit key still passes.
func TestManagedConfigNeedsNoExecutionKeys(t *testing.T) {
	dir := t.TempDir()
	hash, err := bcrypt.GenerateFromPassword([]byte("pw"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("BANBOT_DEPLOY_TEST_HASH", string(hash))
	strat.RegisterStrategy("deploy-test", func(*config.RunPolicyConfig) *strat.TradeStrat { return &strat.TradeStrat{} })
	t.Cleanup(func() { engine.UnregisterStrategy("deploy-test") })
	for _, explicit := range []string{"", "  hub_socket: ./hub.sock\n"} {
		body := `
config_version: 2
time_start: "2024-01-01T00:00:00Z"
markets:
  crypto: {venue: demo, type: linear}
database:
  url: postgresql://user:private-database@localhost/db
spider_addr: 127.0.0.1:19223
base_currency: USDT
wallet_amounts: {USDT: 1000}
pairs: ["BTC/USDT:USDT"]
`
		if explicit != "" {
			body += "execution:\n" + explicit
		}
		body += `accounts:
  paper:
    api_server:
      pwd_hash: "${BANBOT_DEPLOY_TEST_HASH}"
run_policy:
  - name: deploy-test
    run_timeframes: [1m]
`
		base, configErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, Env: config.EnvExpandAll(), DataDir: dir, ConfigData: body}, false)
		if configErr != nil {
			t.Fatal(configErr)
		}
		workspace := base.View()
		fields, err := managedConfig(base, workspace, workspace.Clone(), &Draft{created: time.Now(), request: Request{Account: "paper", Port: 18081}})
		if err != nil {
			t.Fatalf("explicit=%q: %v", explicit, err)
		}
		exec, _ := fields["execution"].(map[string]any)
		_, hasSocket := exec["hub_socket"]
		if hasSocket != (explicit != "") || exec["live_provider"] != nil {
			t.Fatalf("explicit=%q: execution = %v", explicit, exec)
		}
	}
}

// A managed deployment over two venues that quote different currencies (crypto in USDT, US stocks in USD): every
// paper account gets only the pairs, the settlement currency and the capital of its own venue session, by the same
// rules (config.AccountPairs / AccountSettlement / AccountCapital) a `bot trade` of the generated configuration
// applies, and the run record's market sections name the account that session binds.
func TestManagedConfigGivesEachPaperAccountItsOwnSession(t *testing.T) {
	dir := t.TempDir()
	hash, err := bcrypt.GenerateFromPassword([]byte("pw"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("BANBOT_DEPLOY_TEST_HASH", string(hash))
	strat.RegisterStrategy("deploy-test", func(*config.RunPolicyConfig) *strat.TradeStrat { return &strat.TradeStrat{} })
	t.Cleanup(func() { engine.UnregisterStrategy("deploy-test") })
	base, configErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, Env: config.EnvExpandAll(), DataDir: dir, ConfigData: `
config_version: 2
time_start: "2024-01-01T00:00:00Z"
markets:
  crypto: {venue: binance, type: spot, profile: crypto, quote: USDT}
  us_stock: {data: eodhd, broker: longbridge, type: spot, asset: [stock, etf]}
venues:
  eodhd: {api_key: tok}
database:
  url: postgresql://user:private-database@localhost/db
spider_addr: 127.0.0.1:19223
base_currency: USD
fx_rates: {USDT/USD: 1}
wallet_amounts: {USD: 100000, USDT: 5000}
pairs: ["BTC/USDT", "ETH/USDT", "AAPL.US", "MSFT.US"]
accounts:
  paper_crypto: {venue: binance, api_server: {pwd_hash: "${BANBOT_DEPLOY_TEST_HASH}"}}
  paper_stock: {venue: longbridge, api_server: {pwd_hash: "${BANBOT_DEPLOY_TEST_HASH}"}}
run_policy:
  - name: deploy-test
    run_timeframes: [1d]
`}, false)
	if configErr != nil {
		t.Fatal(configErr)
	}
	workspace := base.View()
	draft := &Draft{created: time.Now(), request: Request{Account: "paper_crypto", Accounts: map[string]string{"us_stock": "paper_stock"}, Port: 18081}}
	draft.ID = "abc"
	fields, err := managedConfig(base, workspace, workspace.Clone(), draft)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := marshalConfig(fields)
	if err != nil {
		t.Fatal(err)
	}
	generated, configErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, Env: config.EnvExpandAll(), DataDir: dir, ConfigData: string(raw)}, false)
	if configErr != nil {
		t.Fatalf("the generated configuration must load: %v\n%s", configErr, raw)
	}
	cfg := generated.View()
	want := map[string]struct {
		pairs, currency string
		capital         float64
	}{
		"paper_crypto": {"BTC/USDT,ETH/USDT", "USDT", 5000},
		"paper_stock":  {"AAPL.US,MSFT.US", "USD", 100000},
	}
	for name, w := range want {
		var symbols []string
		for _, pair := range cfg.AccountPairs(name) {
			symbols = append(symbols, pair.Symbol)
		}
		currency, ok := cfg.AccountSettlement(name)
		capital, _ := cfg.AccountCapital(name, currency)
		if strings.Join(symbols, ",") != w.pairs || !ok || currency != w.currency || capital != w.capital {
			t.Errorf("%s: pairs %v currency %q capital %v, want %s %s %v", name, symbols, currency, capital, w.pairs, w.currency, w.capital)
		}
		// the policy copy of the account trades exactly what the account derives
		var carried []string
		for _, policy := range cfg.TimeSeriesPolicies() {
			if policy.Account == name {
				carried = append(carried, policy.Pairs...)
			}
		}
		slices.Sort(carried)
		if strings.Join(carried, ",") != w.pairs {
			t.Errorf("%s: its policy copy carries %v, want %s", name, carried, w.pairs)
		}
	}
	// the run record names, for each market, the account that session binds
	sections, err := deploySections(draft.ID, 18081, raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, section := range sections {
		binding, issue := cfg.BindAccount(section.Account)
		if issue != nil || !slices.Contains(binding.Labels, section.Label) {
			t.Errorf("market %s is recorded under %s, which binds %v (%v)", section.Label, section.Account, binding.Labels, issue)
		}
	}
	if len(sections) != 2 {
		t.Fatalf("sections = %+v", sections)
	}
}
