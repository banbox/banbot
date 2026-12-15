package deploy

import (
	"github.com/banbox/banbot/strat/engine"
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
