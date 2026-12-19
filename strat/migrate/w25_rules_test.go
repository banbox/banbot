package migrate

import (
	"bytes"
	"go/parser"
	"go/token"
	"strings"
	"testing"
)

// migrateOnce migrates src, checks that the result parses and that a second run changes nothing, and returns it.
func migrateOnce(t *testing.T, src string) (string, *FileResult) {
	t.Helper()
	out, res, err := MigrateSource("x.go", []byte(src))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parser.ParseFile(token.NewFileSet(), "x.go", out, 0); err != nil {
		t.Fatalf("migrated source does not parse: %v\n%s", err, out)
	}
	again, res2, err := MigrateSource("x.go", out)
	if err != nil || !bytes.Equal(again, out) || res2.Changed {
		t.Fatalf("second run changed the file (err %v):\n%s", err, again)
	}
	return string(out), res
}

func wantAll(t *testing.T, out string, parts ...string) {
	t.Helper()
	for _, part := range parts {
		if !strings.Contains(out, part) {
			t.Errorf("output lacks %q:\n%s", part, out)
		}
	}
}

const wsHead = `package p

import (
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

`

func TestWsHandlersWithoutOnData(t *testing.T) {
	out, res := migrateOnce(t, wsHead+`var _ = &strat.TradeStrat{
	WarmupNum: 1,
	OnWsTrades: func(s *strat.StratJob, pair string, trades []*banexg.Trade) { _ = pair; _ = trades },
	OnWsDepth:  func(s *strat.StratJob, dep *banexg.OrderBook) { _ = dep },
	OnWsKline:  func(s *strat.StratJob, _ string, k *banexg.Kline) { _ = k },
}
`)
	wantAll(t, out, "OnData: func(s *strat.StratJob, ev *strat.DataEvent)",
		"if ev.Role == strat.DataRoleTrades {", "pair := ev.Symbol.Symbol", "trades := ev.Trades",
		"if ev.Role == strat.DataRoleDepth {", "dep := ev.Depth",
		"if ev.Role == strat.DataRoleLive {", "k := ev.LiveBar()")
	if strings.Contains(out, "OnWs") || strings.Contains(out, `"github.com/banbox/banexg"`) {
		t.Errorf("old callbacks or the unused banexg import remain:\n%s", out)
	}
	if len(res.Skipped) != 0 {
		t.Errorf("skipped: %+v", res.Skipped)
	}
}

func TestWsHandlersIntoOnDataFunc(t *testing.T) {
	out, _ := migrateOnce(t, wsHead+`var _ = &strat.TradeStrat{
	OnData: func(job *strat.StratJob, _ strat.DataEvent) { _ = job.Env },
	OnWsKline: func(s *strat.StratJob, pair string, k *banexg.Kline) {
		_ = s.Env
		_ = pair
		_ = k
		return
	},
}
`)
	wantAll(t, out, "OnData: func(job *strat.StratJob, ev *strat.DataEvent) {", "if ev.Role == strat.DataRoleLive {",
		"s := job", "pair := ev.Symbol.Symbol", "_ = job.Env")
	if strings.Count(out, "return") != 1 {
		t.Errorf("a guard body ending in return gets no second return:\n%s", out)
	}
}

func TestWsHandlersIntoRouteData(t *testing.T) {
	out, _ := migrateOnce(t, wsHead+`var _ = &strat.TradeStrat{
	OnData: strat.RouteData(strat.DataHandlers{
		Main: func(s *strat.StratJob, _ strat.DataEvent) {},
	}),
	OnWsDepth: func(s *strat.StratJob, dep *banexg.OrderBook) { _ = dep.TimeStamp },
}
`)
	wantAll(t, out, "Main: func(s *strat.StratJob, _ *strat.DataEvent)", "Depth: func(s *strat.StratJob, ev *strat.DataEvent) {", "dep := ev.Depth")
}

func TestWsHandlersUnsupportedShapes(t *testing.T) {
	_, res := migrateOnce(t, wsHead+`func h(s *strat.StratJob, d *banexg.OrderBook) {}

var _ = &strat.TradeStrat{
	OnData:    strat.RouteData(strat.DataHandlers{Depth: func(s *strat.StratJob, e strat.DataEvent) {}}),
	OnWsDepth: func(s *strat.StratJob, dep *banexg.OrderBook) {},
	OnWsKline: h,
}
`)
	if len(res.Skipped) != 2 {
		t.Fatalf("want two manual sites (Depth already routed, Kline not a literal), got %+v", res.Skipped)
	}
	for _, it := range res.Skipped {
		if it.Rule != RuleWsHandlers {
			t.Errorf("site %+v is not a %s site", it, RuleWsHandlers)
		}
	}
}

func TestEnvDataSyncMap(t *testing.T) {
	out, _ := migrateOnce(t, `package p

import (
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

func f(s *strat.StratJob, e *ta.BarEnv) any {
	v, ok := e.Data["a"]
	_ = ok
	e.Data["b"] = v
	delete(s.Env.Data, "c")
	return e.Data["d"]
}
`)
	wantAll(t, out, `v, ok := e.Data.Load("a")`, `e.Data.Store("b", v)`, `s.Env.Data.Delete("c")`,
		`return func() any { v, _ := e.Data.Load("d"); return v }()`)
}

func TestJobEnvMapKey(t *testing.T) {
	out, res := migrateOnce(t, `package p

import "github.com/banbox/banbot/strat"

var a = &strat.TradeStrat{OnBatchInfos: func(tf string, jobs map[string]*strat.JobEnv) {
	for _, je := range jobs {
		_ = je.Job
	}
	_ = len(jobs)
}}

var b = &strat.TradeStrat{OnBatchInfos: func(tf string, jobs map[string]*strat.JobEnv) {
	_ = jobs["BTC/USDT"]
}}
`)
	if strings.Count(out, "map[int32]*strat.JobEnv") != 1 || strings.Count(out, "map[string]*strat.JobEnv") != 1 {
		t.Errorf("only the map whose keys are never read changes:\n%s", out)
	}
	if len(res.Skipped) != 1 || res.Skipped[0].Suggest != "map[int32]*strat.JobEnv" {
		t.Errorf("the keyed read is a manual site with a suggestion: %+v", res.Skipped)
	}
}

func TestSuggestIsReported(t *testing.T) {
	_, res := migrateOnce(t, `package p

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

func f(s *strat.StratJob) { _ = s.MaxOpenLong }

func g() { _, _ = orm.GetExSymbolCur("BTC/USDT") }
`)
	got := map[string]string{}
	for _, it := range res.Skipped {
		got[it.Reason[:strings.Index(it.Reason, ":")]] = it.Suggest
	}
	if got["orm.GetExSymbolCur"] == "" || got["MaxOpenLong"] != "s.Orders().CanOpen(false)" {
		t.Errorf("manual sites carry a suggestion: %+v", res.Skipped)
	}
}

func TestExSymbolFieldsOfLookedUpValues(t *testing.T) {
	_, res := migrateOnce(t, `package p

import "github.com/banbox/banbot/strat"

func f(s *strat.StratJob, sub *strat.DataSub) bool {
	ins := s.Symbol
	if sub.ExSymbol != nil {
		ins = sub.ExSymbol
	}
	return ins.Market == "linear" || s.Symbol.Exchange == "binance"
}
`)
	n := 0
	for _, it := range res.Skipped {
		if strings.HasPrefix(it.Reason, "ExSymbol.") {
			n++
		}
	}
	if n != 2 {
		t.Errorf("want ExSymbol.Market and ExSymbol.Exchange reported, got %+v", res.Skipped)
	}
	out, _ := migrateOnce(t, `package p

import "github.com/banbox/banbot/strat"

func f(s *strat.StratJob) bool { return s.Symbol.Market == "spot" || s.Symbol.Market != "spot" }
`)
	if !strings.Contains(string(out), `s.Ins.Kind == "spot" || s.Ins.Kind != "spot"`) {
		t.Errorf("the spot test becomes a Kind test:\n%s", out)
	}
}

func TestTakeProfitLadderElidedElementType(t *testing.T) {
	out, _ := migrateOnce(t, `package p

import "github.com/banbox/banbot/strat"

func f(s *strat.StratJob) {
	_ = s.OpenOrder(&strat.EnterReq{Tag: "x", TakeProfits: []strat.TakeProfitTarget{{Rate: 0.1, ExitRate: 1}}})
}
`)
	wantAll(t, out, "strat.TakeProfitLadder(strat.TakeProfitTarget{Rate: 0.1, ExitRate: 1})")
}

func TestEnterInfosMapInIfCondition(t *testing.T) {
	out, res := migrateOnce(t, `package p

import "github.com/banbox/banbot/strat"

func f(s *strat.StratJob, infos map[string]string) bool {
	if s.OpenOrder(&strat.EnterReq{Tag: "x", Infos: infos}) != nil {
		return false
	}
	return true
}
`)
	wantAll(t, out, "enterOpts := []strat.Opt{", "strat.Info(k, v)", "s.Enter(strat.Long, enterOpts...)")
	if len(res.Skipped) != 0 {
		t.Errorf("skipped: %+v", res.Skipped)
	}
}

func TestBatchWeightsKeyedBySid(t *testing.T) {
	out, res := migrateOnce(t, `package p

import "github.com/banbox/banbot/strat"

func f(jobs []*strat.StratJob) {
	targets := make(map[string]float64, len(jobs))
	for _, job := range jobs {
		targets[job.Symbol.Symbol] = 0.5
	}
	strat.RebalanceBatchWeights(jobs, targets, strat.BatchRebalanceOpts{})
}

func g(jobs []*strat.StratJob, w map[string]float64) {
	for _, job := range jobs {
		w[job.Symbol.Symbol] = 1
	}
	strat.RebalanceBatchWeights(jobs, w, strat.BatchRebalanceOpts{})
	other := map[string]float64{}
	other["a"] = 1
	strat.InverseVolWeights(jobs, other, 14, 1)
}
`)
	wantAll(t, out, "targets := make(map[int32]float64, len(jobs))", "targets[job.Ins.ID] = 0.5")
	if len(res.Skipped) != 2 {
		t.Fatalf("a map that is a parameter and a map with a constant key are manual sites: %+v", res.Skipped)
	}
	for _, it := range res.Skipped {
		if it.Suggest == "" {
			t.Errorf("site %+v has no suggestion", it)
		}
	}
}

func TestExSymbolLookup(t *testing.T) {
	out, res := migrateOnce(t, `package p

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

var cache *orm.ExSymbol

func f(s *strat.StratJob) []*strat.DataSub {
	btc, err := orm.GetExSymbolCur("BTC/USDT")
	if err != nil {
		return nil
	}
	return []*strat.DataSub{{ExSymbol: btc, TimeFrame: "1h"}}
}

func g() { _, _ = orm.GetExSymbolCur("ETH/USDT") }
`)
	wantAll(t, out, "var cache *orm.Instrument", `s.Feeds().Ref("BTC/USDT", "").Ins`, "return nil, errors.New(", "{Ins: btc, TimeFrame:", `"errors"`)
	if len(res.Skipped) != 1 || !strings.HasPrefix(res.Skipped[0].Reason, "orm.GetExSymbolCur") {
		t.Errorf("a lookup outside a function with a job stays a manual site: %+v", res.Skipped)
	}
}

func TestWalletEquityLookup(t *testing.T) {
	out, res := migrateOnce(t, `package p

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/strat"
)

func f(s *strat.StratJob) float64 {
	equity := 0.0
	if wallets := biz.GetWallets(s.Account); wallets != nil {
		equity = wallets.TotalLegal(nil, true)
	}
	return equity
}
`)
	if !strings.Contains(string(out), "equity = s.Wallet().Equity()") || strings.Contains(string(out), "banbot/biz") || len(res.Skipped) != 0 {
		t.Errorf("wallet lookup:\n%s\n%+v", out, res.Skipped)
	}
}

func TestEnterRequestVariable(t *testing.T) {
	out, res := migrateOnce(t, `package p

import "github.com/banbox/banbot/strat"

func f(s *strat.StratJob, sl, tp float64) {
	req := &strat.EnterReq{Tag: "x"}
	if sl > 0 {
		req.StopLossVal = sl
	}
	if tp > 0 {
		req.TakeProfitVal = tp
	}
	_ = s.OpenOrder(req)
}

func g(s *strat.StratJob, sl float64) {
	req := &strat.EnterReq{Tag: "x"}
	req.Amount = sl
	req.LegalCost = sl * 2
	_ = s.OpenOrder(req)
}
`)
	text := string(out)
	for _, want := range []string{"enterOpts := []strat.Opt{strat.Tag(\"x\"), strat.Quiet()}", "enterOpts = append(enterOpts, strat.StopLossDist(sl))",
		"enterOpts = append(enterOpts, strat.TakeProfitDist(tp))", "_ = s.Enter(strat.Long, enterOpts...)"} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in\n%s", want, text)
		}
	}
	// g sets two fields of one sizing group: left alone and reported
	if !strings.Contains(text, "req.LegalCost = sl * 2") || len(res.Skipped) != 1 {
		t.Errorf("two fields of one sizing group stay manual:\n%s\n%+v", text, res.Skipped)
	}
}

func TestOnInfoBarAndOnWsData(t *testing.T) {
	out, res := migrateOnce(t, `package p

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

func New() *strat.TradeStrat {
	return &strat.TradeStrat{
		OnInfoBar: func(s *strat.StratJob, e *ta.BarEnv, pair, tf string) {
			_ = e.Close.Get(0) + float64(len(pair+tf))
		},
		OnWsData: func(s *strat.StratJob, evt *orm.DataSeries) {
			_ = evt
		},
	}
}
`)
	text := string(out)
	for _, want := range []string{"ev.Role == strat.DataRoleInfo", "e := ev.Env", "pair := ev.Symbol.Symbol", "tf := ev.TimeFrame",
		"ev.Role == strat.DataRoleLive", "evt := ev.Row"} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in\n%s", want, text)
		}
	}
	if len(res.Skipped) != 0 {
		t.Errorf("both callbacks merge: %+v\n%s", res.Skipped, text)
	}
}
