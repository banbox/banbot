package entry

import (
	"testing"

	"github.com/banbox/banbot/config"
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
