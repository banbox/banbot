package entry

import (
	"context"
	"path/filepath"
	"slices"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	faccount "github.com/banbox/banbot/factor/account"
	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
)

// The configuration a multi-market managed paper deployment generates (markets of two venues, currencies and one
// paper account per venue, execution keys that differ per account written under the account) builds one Hub paper
// execution config per account, each settling in its own currency.
func TestManagedPaperMultiMarketBuildsOneAccountPerVenue(t *testing.T) {
	body := `time_start: '2024-01-01T00:00:00Z'
config_version: 2
env: dry_run
markets:
  crypto: {venue: binance, type: linear}
  us_stock: {data: eodhd, broker: alpaca, type: spot}
base_currency: USDT
wallet_amounts: {USDT: 1000, USD: 5000}
accounts:
  paper_crypto:
    venue: binance
  paper_stock:
    venue: alpaca
    instruments:
      2: {id: 'AAPL', version: v1, valuation: spot, settlement_currency: USD, quantity_step: '1', price_tick: '0.01', contract_size: '1', money_scale: 8}
run_policy:
  - {name: ts-fixture, run_timeframes: [1m], account: paper_crypto, pairs: ['BTC/USDT:USDT']}
  - {name: ts-fixture, run_timeframes: [1m], account: paper_stock, pairs: ['AAPL']}
execution:
  live_provider: hub
  store: ledger.db
  sender_lease_dir: leases
  protection_mode: software
  funding_policy: explicit-zero
  margin_rate: '0.1'
  max_account_margin: '100'
  max_virtual_gross: '1000'
  strategy_gross_limit: '100'
  instruments:
    1: {id: 'BTC/USDT:USDT', version: v1, valuation: linear_perpetual, settlement_currency: USDT, quantity_step: '0.01', price_tick: '0.1', contract_size: '1', money_scale: 8}
`
	spec, loadErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	configs, err := buildTimeSeriesLiveConfigs(spec)
	if err != nil || len(configs) != 2 || !timeSeriesUsesHub(spec, []string{"paper_crypto", "paper_stock"}) {
		t.Fatalf("configs=%v err=%v", configs, err)
	}
	if got := configs["paper_crypto"].Manifest.Currency; got != "USDT" {
		t.Fatalf("crypto account settles in %q", got)
	}
	if got := configs["paper_stock"].Manifest.Currency; got != "USD" {
		t.Fatalf("stock account settles in %q", got)
	}
}

// A managed paper robot without a written hub_socket hosts its own Hub in-process, so the preview has no
// running Hub to probe; with hub_socket the external Hub must be ready.
func TestInspectManagedAccountProbesExternalHubOnly(t *testing.T) {
	market := &banexg.Market{ID: "BTCUSDTPERP", Symbol: "BTC/USDT:USDT", Contract: true, Linear: true, Swap: true, Settle: "USDT", ContractSize: 1, Precision: &banexg.Precision{Amount: 0.001, ModeAmount: banexg.PrecModeTickSize, Price: 2, ModePrice: banexg.PrecModeDecimalPlace}, Limits: banexg.MarketLimits{Amount: banexg.LimitRange{Min: 0.001}, Cost: banexg.LimitRange{Min: 5}}}
	currency := &banexg.Currency{Code: "USDT", Precision: 8, PrecMode: banexg.PrecModeDecimalPlace}
	exchange := &robotPublicExchange{market: market, currency: currency}
	unit, err := venue.InstrumentFromBanexgMarket("BTC", market, currency, banexgRules("fixture", market))
	if err != nil {
		t.Fatal(err)
	}
	markets := fakeAccountMarkets(exchange, "linear", "a")
	dir := t.TempDir()
	for _, tc := range []struct {
		execution map[string]any
		want      []string
	}{
		{nil, []string{"deploy_market_symbols:pass"}},
		{map[string]any{"hub_socket": filepath.Join(dir, "missing.sock")}, []string{"deploy_market_symbols:pass", "deploy_paper_hub:fail"}},
	} {
		spec := config.NewSpecWithDirs(&config.Config{Env: "dry_run", Markets: config.SingleMarket("crypto", "fixture", "linear"), Execution: tc.execution, Accounts: map[string]*config.AccountConfig{"a": {}}}, dir, "")
		c := runner.Config{
			AccountConfig: runner.AccountConfig{AccountID: "a", Execution: faccount.ExecutionConfig{Instruments: map[int32]ledger.Instrument{1: unit.Plain()}}},
			InputConfig:   runner.InputConfig{Snapshot: fcore.SnapshotSpec{SIDMap: map[int32]string{1: market.Symbol}}},
		}
		c.Manifest.Currency = "USDT"
		var got []string
		inspectManagedAccount(context.Background(), &data.RuntimeDeps{Env: &rtenv.Env{Markets: markets, Config: spec}}, spec, spec.View(), c, "a",
			func(_, code string, pass bool) {
				status := "fail"
				if pass {
					status = "pass"
				}
				got = append(got, code+":"+status)
			})
		if !slices.Equal(got, tc.want) {
			t.Fatalf("execution=%v: checks = %v, want %v", tc.execution, got, tc.want)
		}
	}
}
