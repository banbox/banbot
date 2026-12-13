package tasks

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

// resultData decodes the data of a tool result into T; operation results travel as raw JSON.
func resultData[T any](t *testing.T, result mcp.Result) (T, bool) {
	t.Helper()
	var out T
	raw, err := json.Marshal(result.Data)
	if err != nil || result.Data == nil {
		return out, false
	}
	return out, json.Unmarshal(raw, &out) == nil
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

// wireData returns a tool result as a client reads it: its JSON form.

// runBtOut and downloadTaskOut mirror the responses of the backtest submission and download task routes.
type runBtOut struct {
	ID   int64  `json:"id"`
	Path string `json:"path"`
}

type downloadTaskOut struct {
	ID       int64   `json:"id"`
	Status   int64   `json:"status"`
	Progress float64 `json:"progress"`
	Pairs    string  `json:"pairs"`
	Periods  string  `json:"periods"`
	CreateAt int64   `json:"createAt"`
	StartAt  int64   `json:"startAt"`
	StopAt   int64   `json:"stopAt"`
}
