package tasks

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg"
	"github.com/gofiber/fiber/v2"
)

// wireData returns a tool result as a client reads it: its JSON form.
func wireData(t *testing.T, result mcp.Result) map[string]any {
	t.Helper()
	raw, err := json.Marshal(result.Data)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("result is not an object: %s", raw)
	}
	return out
}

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

// resultData decodes the data of a tool result into T; operation results travel as raw JSON.
// mustData decodes the data of a tool result into T and fails the test when it is absent.
func mustData[T any](t *testing.T, result mcp.Result) T {
	t.Helper()
	out, ok := resultData[T](t, result)
	if !ok {
		t.Fatalf("result has no %T data: %+v", out, result)
	}
	return out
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

func writeSeparateReport(t *testing.T, dir string, orderNum int) {
	t.Helper()
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.yml"), []byte(separateTestConfig), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "assets.html"), []byte("<html></html>"), 0644); err != nil {
		t.Fatal(err)
	}
	detail, err := json.Marshal(map[string]any{"orderNum": orderNum})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "detail.json"), detail, 0644); err != nil {
		t.Fatal(err)
	}
}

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

// fakeVenue is an adapter session with identity metadata only.
func fakeVenue(id, marketType string) banexg.BanExchange {
	return exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: id, MarketType: marketType}})
}

// fakeVenue is an adapter session with identity metadata only.
// bindTestMarkets makes the exchanges the markets of the server's runtime (one market per exchange, labelled
// "<venue>_<type>") and binds the catalog to them, as the composition root does.
func bindTestMarkets(s *Handlers, exchanges ...banexg.BanExchange) *exgmarket.Markets {
	markets := exgmarket.MarketsOf(exchanges...)
	s.Data.Markets = markets
	s.Data.Exchange, s.Data.ExchangeName, s.Data.MarketType = nil, "", ""
	if s.Data.Symbols != nil {
		s.Data.Symbols.BindMarkets(markets)
	}
	return markets
}

// bindLabelledMarket makes exchange the runtime's only market under a label chosen by the test (the label a
// configuration fixture uses).
func bindLabelledMarket(s *Handlers, label string, exchange banexg.BanExchange) *exgmarket.Markets {
	markets := &exgmarket.Markets{}
	markets.AddMarket(&exgmarket.MarketCtx{Label: label, Type: exchange.Info().MarketType}, exchange, exchange)
	s.Data.Markets = markets
	if s.Data.Symbols != nil {
		s.Data.Symbols.BindMarkets(markets)
	}
	return markets
}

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
