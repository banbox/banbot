package data

import (
	"encoding/json"
	"testing"

	"github.com/banbox/banbot/web/mcp"
)

func callMCP(t *testing.T, r *mcp.Registry, level mcp.Level, name string, args any) mcp.Result {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	result := r.Call(t.Context(), level, name, raw)
	// operations answer with serialized JSON; tests inspect it as generic values
	if body, ok := result.Data.(json.RawMessage); ok {
		var value any
		if err := json.Unmarshal(body, &value); err != nil {
			t.Fatal(err)
		}
		result.Data = value
	}
	return result
}

const separateTestConfig = `name: separate-test
markets:
  crypto: {venue: binance, type: linear}
time_start: "2024-01-01"
time_end: "2024-01-02"
base_currency: USDT
stake_amount: 10
pairs: [BTC/USDT:USDT]
run_timeframes: [1m]
run_policy:
  - name: first
  - name: second
`

const btExtTestConfig = `markets: {crypto: {venue: binance, type: linear}}
time_start: '2024-01-01'
time_end: '2024-01-02'
wallet_amounts: {USDT: 10000}
base_currency: USDT
stake_amount: 10
database: {url: 'postgres://local/test'}
run_timeframes: [1m]
pairs: [BTC/USDT:USDT]
run_policy:
  - name: first
    params: {lookback: 5, risk: 0.1}
`

const webFactorConfig = `run_policy:
  - name: MomentumVol
    id: cross-section
    capital_weight: 0.5
    engine: factor
    archive: fixtures/history.jsonl
execution:
  mode: events
data:
  namespace: research-input
`

// fakeVenue is an adapter session with identity metadata only.
// fakeVenue is an adapter session with identity metadata only.
// bindTestMarkets makes the exchanges the markets of the server's runtime (one market per exchange, labelled
// "<venue>_<type>") and binds the catalog to them, as the composition root does.
// bindLabelledMarket makes exchange the runtime's only market under a label chosen by the test (the label a
// configuration fixture uses).
// wireData returns a tool result as a client reads it: its JSON form.
