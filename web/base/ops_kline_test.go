package base

import (
	"context"
	"encoding/json"
	"github.com/banbox/banbot/rtenv"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

func klineTestApp() (*fiber.App, *mcp.Registry) {
	deps := &data.RuntimeDeps{
		Env: &rtenv.Env{},
	}
	app := fiber.New(fiber.Config{ErrorHandler: ErrHandler})
	op.Fiber(app.Group("/api/kline"), op.FiberOptions{}, KlineOps(deps)...)
	reg := mcp.NewRegistry("test", "UTC")
	op.MCP(reg, append([]op.Op{KlineToolOp(deps)}, IndicatorOps()...)...)
	return app, reg
}

func getJSON(t *testing.T, app *fiber.App, method, path, body string) (int, op.ErrorBody) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out op.ErrorBody
	_ = json.Unmarshal(raw, &out)
	return resp.StatusCode, out
}

// The chart route and the get_kline tool validate the same input alike, before any storage is touched.
func TestKlineValidationMatchesAcrossRouteAndTool(t *testing.T) {
	app, reg := klineTestApp()
	for _, tc := range []struct {
		name, query string
		args        string
		field       string
	}{
		{"bad timeframe", "symbol=BTC/USDT&timeframe=7x&from=5&to=9", `{"symbol":"BTC/USDT","timeframe":"7x","from_ms":5,"to_ms":9}`, "timeframe"},
		{"inverted range", "symbol=BTC/USDT&timeframe=1m&from=9&to=5", `{"symbol":"BTC/USDT","timeframe":"1m","from_ms":9,"to_ms":5}`, ""},
		{"missing from", "symbol=BTC/USDT&timeframe=1m&to=5", `{"symbol":"BTC/USDT","timeframe":"1m","to_ms":5}`, "from_ms"},
	} {
		status, body := getJSON(t, app, "GET", "/api/kline/hist?"+tc.query, "")
		res := reg.Call(context.Background(), mcp.Read, "get_kline", json.RawMessage(tc.args))
		if status != 400 || body.Error.Code != mcp.CodeInvalidArgument || res.Error == nil || res.Error.Code != mcp.CodeInvalidArgument {
			t.Fatalf("%s: status %d body %+v mcp %+v", tc.name, status, body, res.Error)
		}
		if tc.field != "" && (body.Error.Field != tc.field || res.Error.Field != tc.field) {
			t.Errorf("%s: fields %q / %q, want %q", tc.name, body.Error.Field, res.Error.Field, tc.field)
		}
	}
	// the tool bounds the range, the chart route does not
	secs := int64(60_000)
	res := reg.Call(context.Background(), mcp.Read, "get_kline",
		json.RawMessage(`{"symbol":"BTC/USDT","timeframe":"1m","from_ms":1000000,"to_ms":`+jsonInt(1000000+(KlineMaxBars+1)*secs)+`}`))
	if res.Error == nil || res.Error.Field != "to_ms" || !strings.Contains(res.Error.Reason, "1500 bars") {
		t.Fatalf("oversized tool range: %+v", res.Error)
	}
}

func jsonInt(v int64) string { raw, _ := json.Marshal(v); return string(raw) }

func TestSeriesPagingAndIndicatorInputBounds(t *testing.T) {
	app, reg := klineTestApp()
	if status, body := getJSON(t, app, "GET", "/api/kline/series?source=kline&sid=1&timeframe=1m&limit=1001", ""); status != 400 || body.Error.Field != "limit" {
		t.Fatalf("limit above the maximum: %d %+v", status, body)
	}
	row := `[1,2,3]`
	status, body := getJSON(t, app, "POST", "/api/kline/calc_ind", `{"name":"sma","kline":[`+row+`],"params":[5]}`)
	res := reg.Call(context.Background(), mcp.Read, "calc_indicator", json.RawMessage(`{"name":"sma","kline":[`+row+`],"params":[5]}`))
	if status != 400 || res.Error == nil || res.Error.Code != mcp.CodeInvalidArgument || body.Error.Message != res.Error.Reason {
		t.Fatalf("short candle row: %d %+v / %+v", status, body, res.Error)
	}
	// the chart client's extra field is accepted
	status, _ = getJSON(t, app, "POST", "/api/kline/calc_ind", `{"name":"no-such-indicator","kline":[[1,2,3,4,5,6]],"params":[],"kwargs":{"a":1}}`)
	if status == 400 {
		if _, body := getJSON(t, app, "POST", "/api/kline/calc_ind", `{"name":"no-such-indicator","kline":[[1,2,3,4,5,6]],"params":[],"kwargs":{"a":1}}`); body.Error.Field == "arguments" {
			t.Fatalf("kwargs must be accepted: %+v", body)
		}
	}
}
