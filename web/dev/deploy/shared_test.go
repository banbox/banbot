package deploy

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"

	"github.com/gofiber/fiber/v2"
)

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

func editorRequest(app *fiber.App, method, path string, body any) (int, map[string]any, error) {
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
	}
	req := httptest.NewRequest(method, path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	response, err := app.Test(req, -1)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	var result map[string]any
	err = json.NewDecoder(response.Body).Decode(&result)
	return response.StatusCode, result, err
}

// wireData returns a tool result as a client reads it: its JSON form.
