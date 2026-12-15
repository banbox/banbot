package live

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/core"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/gofiber/fiber/v2"
)

func equityTestApp(t *testing.T, real bool) (*fiber.App, *biz.RuntimeDeps, int64) {
	t.Helper()
	deps := testHandlerDeps(t)
	if real {
		deps.Core.SetMode(core.ModeLive)
		deps.Core.SetEnv(core.EnvProd)
	}
	deps.Orders.BindTradesPath(filepath.Join(t.TempDir(), "orders.db"))
	if err := ormo.InitLiveTasksWithState(context.Background(), deps.Orders, []string{"acc"}, "bot", real); err != nil {
		t.Fatal(err)
	}
	deps.Clock.SetTimeMS(10_000_000)
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	RegisterBotAPI(app, deps)
	return app, deps, deps.Orders.GetTaskID("acc")
}

func seedEquity(t *testing.T, deps *biz.RuntimeDeps, rows ...*ormo.EquitySnapshot) {
	t.Helper()
	for _, r := range rows {
		if err := ormo.SaveEquitySnapshot(context.Background(), deps.Orders, r); err != nil {
			t.Fatal(err)
		}
	}
}

type equityResp struct {
	Kind       string `json:"kind"`
	Currency   string `json:"currency"`
	IntervalMS int64  `json:"interval_ms"`
	Available  struct{ Bot, Exchange bool }
	Base       *float64 `json:"base"`
	Points     []map[string]any
}

func getEquity(t *testing.T, app *fiber.App, query string) (int, equityResp) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/equity_curve"+query, nil)
	req.Header.Set("X-Account", "acc")
	resp, err := app.Test(req, 120000)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out equityResp
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestEquityCurveBotAndExchangeSeries(t *testing.T) {
	app, deps, task := equityTestApp(t, true)
	a1, a2 := 10100.0, 15300.0
	seedEquity(t, deps,
		&ormo.EquitySnapshot{TaskID: task, TsMS: 1000, BotPnL: 0, BotEquity: 10000, AccountEquity: &a1, Currency: "USDT"},
		&ormo.EquitySnapshot{TaskID: task, TsMS: 2000, BotPnL: 30, BotEquity: 10030, AccountEquity: &a2, Currency: "USDT", OpenOrders: 3},
	)
	code, bot := getEquity(t, app, "")
	if code != 200 || bot.Kind != "bot" || bot.IntervalMS != 300000 || !bot.Available.Bot || !bot.Available.Exchange {
		t.Fatalf("bot resp: %d %+v", code, bot)
	}
	if bot.Base == nil || *bot.Base != 10000 || bot.Currency != "USDT" {
		t.Fatalf("base/currency: %+v", bot)
	}
	// two stored points plus the unsaved live end point (no open orders -> pnl 0)
	if len(bot.Points) != 3 || bot.Points[1]["v"] != 10030.0 || bot.Points[1]["pnl"] != 30.0 || bot.Points[1]["open"] != 3.0 {
		t.Fatalf("bot points: %v", bot.Points)
	}
	if last := bot.Points[2]; last["t"] != 10_000_000.0 || last["v"] != 10000.0 {
		t.Fatalf("live point: %v", last)
	}
	code, ex := getEquity(t, app, "?kind=exchange&start_ms=1500&end_ms=5000")
	if code != 200 || ex.Base != nil || len(ex.Points) != 1 || ex.Points[0]["v"] != 15300.0 {
		t.Fatalf("exchange resp: %d %+v", code, ex)
	}
	if _, has := ex.Points[0]["pnl"]; has {
		t.Fatalf("exchange point carries pnl: %v", ex.Points[0])
	}
}

func TestEquityCurveDryRunHasNoExchangeSeries(t *testing.T) {
	app, deps, task := equityTestApp(t, false)
	seedEquity(t, deps, &ormo.EquitySnapshot{TaskID: task, TsMS: 1000, BotEquity: 1000, Currency: "USDT"})
	code, ex := getEquity(t, app, "?kind=exchange")
	if code != 200 || ex.Available.Exchange || !ex.Available.Bot || len(ex.Points) != 0 {
		t.Fatalf("dry_run exchange: %d %+v", code, ex)
	}
	if _, bot := getEquity(t, app, "?kind=bot"); len(bot.Points) < 1 {
		t.Fatalf("dry_run bot: %+v", bot)
	}
}

func TestEquityCurveJustStartedReturnsLivePointAndValidatesKind(t *testing.T) {
	app, _, _ := equityTestApp(t, true)
	code, bot := getEquity(t, app, "")
	if code != 200 || len(bot.Points) != 1 || bot.Points[0]["pnl"] != 0.0 {
		t.Fatalf("fresh bot: %d %+v", code, bot)
	}
	if code, _ := getEquity(t, app, "?kind=other"); code != http.StatusBadRequest {
		t.Fatalf("bad kind status %d", code)
	}
}

func TestEquityCurveWithoutTaskIsUnavailable(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Core.SetEnv(core.EnvProd)
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	RegisterBotAPI(app, deps)
	code, bot := getEquity(t, app, "")
	if code != 200 || bot.Available.Bot || len(bot.Points) != 0 {
		t.Fatalf("no task: %d %+v", code, bot)
	}
}

func TestEquityCurveBotPnLIncludesClosedAndOpenOrders(t *testing.T) {
	app, deps, task := equityTestApp(t, true)
	seedEquity(t, deps, &ormo.EquitySnapshot{TaskID: task, TsMS: 1000, BotEquity: 5000, Currency: "USDT"})
	_, conn, err := deps.Orders.Conn(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	_, execErr := conn.ExecContext(context.Background(), `insert into iorder (task_id, symbol, sid, timeframe, short, status, enter_tag, stop, init_price, quote_cost, exit_tag, leverage, enter_at, exit_at, strategy, stg_ver, max_pft_rate, max_draw_down, profit_rate, profit, info)
		values (?, 'A/USDT', 1, '1h', 0, ?, '', 0, 0, 0, '', 1, 0, 0, 's', 1, 0, 0, 0, 42, '{}')`, task, ormo.InOutStatusFullExit)
	conn.Close()
	if execErr != nil {
		t.Fatal(execErr)
	}
	_, bot := getEquity(t, app, "")
	last := bot.Points[len(bot.Points)-1]
	if last["pnl"] != 42.0 || last["v"] != 5042.0 {
		t.Fatalf("live point: %v", last)
	}
}

func TestDownsampleIndexesKeepsEndsAndExtremes(t *testing.T) {
	n := 5000
	vals := make([]float64, n)
	for i := range vals {
		vals[i] = float64(i % 7)
	}
	vals[1234], vals[3456] = -100, 900
	keep := portfolio.DownsampleIndexes(n, 600, func(i int) float64 { return vals[i] })
	if len(keep) > 600 || keep[0] != 0 || keep[len(keep)-1] != n-1 {
		t.Fatalf("len=%d first=%d last=%d", len(keep), keep[0], keep[len(keep)-1])
	}
	has := map[int]bool{}
	for _, i := range keep {
		has[i] = true
	}
	if !has[1234] || !has[3456] {
		t.Fatal("extremes dropped")
	}
	if got := portfolio.DownsampleIndexes(10, 600, func(i int) float64 { return 0 }); len(got) != 10 {
		t.Fatalf("small input resampled: %v", got)
	}
	if portfolio.DownsampleIndexes(0, 600, nil) != nil {
		t.Fatal("empty input")
	}
}

type strategyEquityResp struct {
	SchemaVersion int       `json:"schema_version"`
	Currency      string    `json:"currency"`
	Initial       float64   `json:"initial"`
	Dates         []int64   `json:"dates"`
	Equity        []float64 `json:"equity"`
	Strategies    struct {
		Series       map[string][]float64 `json:"series"`
		Unattributed []float64            `json:"unattributed"`
	} `json:"strategies"`
	Markets struct {
		Series       map[string][]float64 `json:"series"`
		Unattributed []float64            `json:"unattributed"`
	} `json:"markets"`
	SumRule string `json:"sum_rule"`
}

func getStrategyEquity(t *testing.T, app *fiber.App, account, query string) (int, strategyEquityResp) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/strategy_equity"+query, nil)
	req.Header.Set("X-Account", account)
	resp, err := app.Test(req, 120000)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out strategyEquityResp
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

// GET /strategy_equity splits the bot curve of the account by strategy and market: each dimension's series plus its
// unattributed remainder add up to the equity of every day, the live end point included.
func TestStrategyEquitySumsToTheBotCurve(t *testing.T) {
	app, deps, task := equityTestApp(t, false)
	day := int64(86400000)
	seedEquity(t, deps,
		&ormo.EquitySnapshot{TaskID: task, TsMS: day / 2, BotPnL: 30, BotEquity: 1030, Currency: "USDT"},
		&ormo.EquitySnapshot{TaskID: task, TsMS: day + day/2, BotPnL: 20, BotEquity: 1020, Currency: "USDT"},
	)
	_, conn, err := deps.Orders.Conn(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range []struct {
		strat  string
		exitAt int64
		profit float64
	}{{"alpha", day - 10, 50}, {"beta", day - 5, -20}, {"alpha", day + day/5, -10}} {
		res, err := conn.ExecContext(context.Background(), `insert into iorder (task_id, symbol, sid, timeframe, short, status, enter_tag, stop, init_price, quote_cost, exit_tag, leverage, enter_at, exit_at, strategy, stg_ver, max_pft_rate, max_draw_down, profit_rate, profit, info)
			values (?, 'A/USDT', 1, '1h', 0, ?, '', 0, 0, 0, '', 1, 1, ?, ?, 1, 0, 0, 0, ?, '{}')`, task, ormo.InOutStatusFullExit, o.exitAt, o.strat, o.profit)
		if err == nil {
			var id int64
			if id, err = res.LastInsertId(); err == nil {
				// GetOrders only returns orders that have their entry leg
				_, err = conn.ExecContext(context.Background(), `insert into exorder (task_id, inout_id, symbol, enter, order_type, order_id, side, create_at, price, average, amount, filled, status, fee, fee_quote, fee_type, update_at)
					values (?, ?, 'A/USDT', 1, 'market', 'x', 'buy', 1, 1, 1, 1, 1, ?, 0, 0, '', 1)`, task, id, ormo.OdStatusClosed)
			}
		}
		if err != nil {
			conn.Close()
			t.Fatal(err)
		}
	}
	conn.Close()
	code, se := getStrategyEquity(t, app, "acc", "")
	if code != 200 || se.SchemaVersion != 1 || se.Currency != "USDT" || se.Initial != 1000 || len(se.Dates) < 2 || se.SumRule == "" {
		t.Fatalf("resp: %d %+v", code, se)
	}
	if a, b := se.Strategies.Series["alpha"], se.Strategies.Series["beta"]; len(se.Dates) != 2 || a[0] != 50 || a[1] != 40 || b[1] != -20 {
		t.Fatalf("series = %+v", se.Strategies.Series)
	}
	for i := range se.Dates {
		for name, dim := range map[string]struct {
			series map[string][]float64
			rest   []float64
		}{"strategies": {se.Strategies.Series, se.Strategies.Unattributed}, "markets": {se.Markets.Series, se.Markets.Unattributed}} {
			sum := se.Initial + dim.rest[i]
			for _, s := range dim.series {
				sum += s[i]
			}
			if d := sum - se.Equity[i]; d > 1e-9 || d < -1e-9 {
				t.Fatalf("%s[%d]: %v != equity %v", name, i, sum, se.Equity[i])
			}
		}
	}
	if code, _ := getStrategyEquity(t, app, "acc", "?start_ms=9&end_ms=3"); code != http.StatusBadRequest {
		t.Fatalf("inverted range = %d", code)
	}
}

// An account without a task has no history: an empty block, not an error.
func TestStrategyEquityWithoutTaskIsEmpty(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Core.SetEnv(core.EnvProd)
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	RegisterBotAPI(app, deps)
	code, se := getStrategyEquity(t, app, "acc", "")
	if code != 200 || se.SchemaVersion != 1 || len(se.Dates) != 0 {
		t.Fatalf("no task: %d %+v", code, se)
	}
}
