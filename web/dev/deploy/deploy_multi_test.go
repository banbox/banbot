package deploy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/deploy"
	"github.com/gofiber/fiber/v2"
	"golang.org/x/crypto/bcrypt"
)

// A managed paper deployment over several markets (venues, calendars and currencies differ): the options list the
// markets, the preview plans one paper account per venue and checks each of them, and the promotion review names
// every market with its own live account and refuses the whole move while one market's prerequisites fail.
func TestMultiMarketDeploymentPreviewAndLiveReview(t *testing.T) {
	multiMarketReview(t, false)
}

// With every market's live account funded and its execution declared the review is ready; the same deployment where
// one market's live account has no credentials is refused as a whole, and the review says which market fails.
func TestMultiMarketLiveReviewReadyAndPartlyReady(t *testing.T) {
	multiMarketReview(t, true)
}

func multiMarketReview(t *testing.T, ready bool) {
	hash, err := bcrypt.GenerateFromPassword([]byte("paper-dashboard"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("BANBOT_DEPLOY_TEST_HASH", string(hash))
	text := `
config_version: 2
time_start: "2024-01-01T00:00:00Z"
markets:
  crypto: {venue: binance, type: linear}
  us_stock: {data: eodhd, broker: alpaca, type: spot}
database:
  url: postgresql://user:private-database@localhost/db
spider_addr: 127.0.0.1:19223
base_currency: USDT
wallet_amounts: {USDT: 1000, USD: 5000}
pairs: ["BTC/USDT:USDT", "AAPL"]
execution:
  hub_socket: ./hub.sock
  funding_policy: explicit-zero
  store: ./ledger.db
  sender_lease_dir: ./leases
  instruments:
    1: {id: 'BTC/USDT:USDT', version: v1, valuation: linear_perpetual, settlement_currency: USDT, quantity_step: '0.01', price_tick: '0.1', contract_size: '1', money_scale: 8}
accounts:
  paper_crypto:
    api_server: {pwd_hash: "${BANBOT_DEPLOY_TEST_HASH}"}
  paper_stock:
    api_server: {pwd_hash: "${BANBOT_DEPLOY_TEST_HASH}"}
    instruments:
      2: {id: 'AAPL', version: v1, valuation: spot, settlement_currency: USD, quantity_step: '1', price_tick: '0.01', contract_size: '1', money_scale: 8}
  live_crypto:
    funding_policy: required-stream
    venue: binance
    prod: {api_key: private-venue-key, api_secret: private-venue-secret}
  live_stock:
    funding_policy: required-stream
    venue: alpaca
    instruments:
      2: {id: 'AAPL', version: v1, valuation: spot, settlement_currency: USD, quantity_step: '1', price_tick: '0.01', contract_size: '1', money_scale: 8}
    prod: {api_key: stock-key, api_secret: stock-secret}
run_policy:
  - name: deploy-multi
    run_timeframes: [1m]
`
	if !ready {
		text = strings.Replace(text, "    prod: {api_key: stock-key, api_secret: stock-secret}\n", "", 1)
	}
	baseSpec, configErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, Env: config.EnvExpandAll(), DataDir: t.TempDir(), ConfigData: text}, false)
	if configErr != nil {
		t.Fatal(configErr)
	}
	strat.RegisterStrategy("deploy-multi", func(*config.RunPolicyConfig) *strat.TradeStrat { return &strat.TradeStrat{} })
	t.Cleanup(func() { engine.UnregisterStrategy("deploy-multi") })
	var inspected []string
	s := newDevServer(testDeps{DeploymentConfig: baseSpec, InspectPaper: func(_ context.Context, spec *config.Spec, accounts []string) []deploy.Check {
		inspected = slices.Clone(accounts)
		u := spec.View()
		if len(u.Markets) != 2 || len(u.Accounts) != 2 || len(u.Policies) != 2 {
			t.Errorf("launch spec: %d markets, %d accounts, %d policies", len(u.Markets), len(u.Accounts), len(u.Policies))
		}
		for _, policy := range u.Policies {
			// each paper account runs the strategy on the pairs of its own market only
			if want := map[string]string{"paper_crypto": "BTC/USDT:USDT", "paper_stock": "AAPL"}[policy.Account]; len(policy.Pairs) != 1 || policy.Pairs[0] != want {
				t.Errorf("policy of %s has pairs %v, want [%s]", policy.Account, policy.Pairs, want)
			}
		}
		if len(u.Pairs) != 0 {
			t.Errorf("root pairs %v must move to the policies of a multi-account deployment", u.Pairs)
		}
		for _, name := range accounts {
			if u.Accounts[name] == nil || u.Accounts[name].Venue == "" || u.Accounts[name].APIServer.Role != "read" {
				t.Errorf("account %s is not a read-only paper account bound to its venue: %+v", name, u.Accounts[name])
			}
		}
		return []deploy.Check{{Area: "data", Code: "deploy_database", Status: "pass"}}
	}})
	s.deployment.Enabled = true
	revision, err := deploy.BinaryRevision()
	if err != nil {
		t.Fatal(err)
	}
	s.deployment.Runs.Revision = revision
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	op.Fiber(app, op.FiberOptions{Principal: base.OwnerPrincipal}, s.DeployOps()...)
	call := func(method, path, payload string, want int) []byte {
		t.Helper()
		req := httptest.NewRequest(method, "/deploy/"+path, strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		resp, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out strings.Builder
		buf := make([]byte, 4096)
		for {
			n, readErr := resp.Body.Read(buf)
			out.Write(buf[:n])
			if readErr != nil {
				break
			}
		}
		if resp.StatusCode != want {
			t.Fatalf("%s: %d, want %d: %s", path, resp.StatusCode, want, out.String())
		}
		return []byte(out.String())
	}

	var options deploy.Options
	if err := json.Unmarshal(call(http.MethodGet, "options", "", 200), &options); err != nil || len(options.Markets) != 2 ||
		options.Markets[0].Label != "crypto" || options.Markets[1].Venue != "alpaca" ||
		!slices.Equal(options.PaperAccounts, []string{"paper_crypto", "paper_stock"}) {
		t.Fatalf("options = %+v (%v)", options, err)
	}
	// one account cannot trade two venues
	call(http.MethodPost, "preview", `{"source":"strategy","strategy":"deploy-multi","revision":"`+revision+`","account":"paper_crypto","port":18791}`, 400)
	call(http.MethodPost, "preview", `{"source":"strategy","strategy":"deploy-multi","revision":"`+revision+`","account":"paper_crypto","accounts":{"nope":"paper_stock"},"port":18791}`, 400)
	body := `{"source":"strategy","strategy":"deploy-multi","revision":"` + revision + `","account":"paper_crypto","accounts":{"us_stock":"paper_stock"},"port":18791}`
	var preview deploy.Preview
	response := call(http.MethodPost, "preview", body, 200)
	if err := json.Unmarshal(response, &preview); err != nil || preview.ID == "" || !preview.CanStart {
		t.Fatalf("preview: %s (%v)", response, err)
	}
	if !slices.Equal(inspected, []string{"paper_crypto", "paper_stock"}) {
		t.Fatalf("the preflight inspected %v", inspected)
	}
	want := []deploy.PlanMarket{
		{Label: "crypto", Venue: "binance", Type: "linear", Account: "paper_crypto"},
		{Label: "us_stock", Venue: "alpaca", Type: "spot", Account: "paper_stock"},
	}
	if !slices.Equal(preview.Markets, want) {
		t.Fatalf("preview markets = %+v", preview.Markets)
	}
	for _, text := range []string{"crypto:", "us_stock:", "paper_crypto:", "paper_stock:", "env: dry_run", "venue: alpaca"} {
		if !strings.Contains(preview.Config, text) {
			t.Errorf("preview config lacks %q:\n%s", text, preview.Config)
		}
	}
	if strings.Count(preview.Config, "name: deploy-multi") != 2 {
		t.Errorf("every policy runs on every paper account:\n%s", preview.Config)
	}

	// promotion review: per market, every live account named
	var review deploy.LiveReview
	response = call(http.MethodPost, "live-preview", `{"id":"`+preview.ID+`","account":"live_crypto","accounts":{"us_stock":"live_stock"},"env":"prod"}`, 200)
	if err := json.Unmarshal(response, &review); err != nil || len(review.Markets) != 2 {
		t.Fatalf("review = %s (%v)", response, err)
	}
	crypto, stock := review.Markets[0], review.Markets[1]
	status := func(m deploy.LiveReviewMarket, code string) string {
		for _, c := range m.Checks {
			if c.Code == code {
				return c.Status
			}
		}
		return "missing"
	}
	if crypto.Label != "crypto" || crypto.Account != "live_crypto" || stock.Label != "us_stock" || stock.Account != "live_stock" ||
		!crypto.Ready || stock.Ready != ready || status(crypto, "deploy_target_credentials") != "pass" {
		t.Fatalf("market review = %+v", review.Markets)
	}
	if !ready && status(stock, "deploy_target_credentials") != "fail" {
		t.Fatalf("a live account without credentials passes: %+v", stock.Checks)
	}
	wantOverall := "pass"
	if !ready {
		wantOverall = "fail"
	}
	var overall string
	for _, c := range review.Checks {
		if c.Code == "deploy_live_markets_ready" {
			overall = c.Status
		}
		if c.Code == "deploy_target_credentials" && c.Market == "" {
			t.Errorf("a market check without its market: %+v", c)
		}
	}
	if overall != wantOverall {
		t.Fatalf("overall review %q, want %q: %+v", overall, wantOverall, review.Checks)
	}
	if !strings.Contains(review.Diff, "live_crypto") || !strings.Contains(review.Diff, "live_stock") {
		t.Fatalf("the diff shows every live account:\n%s", review.Diff)
	}
	for _, secret := range []string{"private-database", "private-venue-key", "private-venue-secret", "stock-key", "stock-secret", string(hash)} {
		if strings.Contains(string(response), secret) || strings.Contains(preview.Config, secret) {
			t.Fatalf("leaked %q", secret)
		}
	}
	// the live account of a market must not be one of the paper accounts, and must trade that market's venue only
	call(http.MethodPost, "live-preview", `{"id":"`+preview.ID+`","account":"live_crypto","accounts":{"us_stock":"paper_stock"},"env":"prod"}`, 403)
	call(http.MethodPost, "live-preview", `{"id":"`+preview.ID+`","account":"live_crypto","env":"prod"}`, 400)
	call(http.MethodPost, "live-preview", `{"id":"`+preview.ID+`","account":"live_crypto","accounts":{"missing":"live_stock"},"env":"prod"}`, 400)
}
