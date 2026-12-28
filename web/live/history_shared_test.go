package live

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/gofiber/fiber/v2"
)

// getAs reads a dashboard route for an account and decodes the reply.
func getAs(t *testing.T, f *historyFixture, account, path string) (int, map[string]any) {
	t.Helper()
	code, body := doReqAs(t, f.app, http.MethodGet, path, account)
	out := map[string]any{}
	_ = json.Unmarshal([]byte(body), &out)
	return code, out
}

func shared(out map[string]any) bool { return out["history_shared_across_accounts"] == true }

// Accounts of one dry-run bot write one order history: every read of it that can tell the owner of a row by its
// archive key shows the selected account's rows only; the rest says the history is shared.
func TestDryRunHistoryReadsAreScopedOrFlagged(t *testing.T) {
	f := newHistoryFixture(t, "acc", "other")
	exitMS := f.deps.Clock.TimeMS() - 1000
	mine := f.archive(t, "acc", "ts/a/1", 1, exitMS)
	theirs := f.archive(t, "other", "ts/b/1", 100, exitMS)

	ids := func(out map[string]any) (res []int64, flagged bool) {
		for _, raw := range out["items"].([]any) {
			item := raw.(map[string]any)
			res, flagged = append(res, int64(item["id"].(float64))), flagged || shared(item)
		}
		return
	}
	check := func(wantSum float64, wantNum int, wantFlag bool) {
		t.Helper()
		_, out := getAs(t, f, "acc", "/orders?status=his&limit=10")
		if got, flagged := ids(out); len(got) != wantNum || flagged != wantFlag {
			t.Fatalf("orders = %v flagged=%v, want %d rows flagged=%v", got, flagged, wantNum, wantFlag)
		}
		for path, read := range map[string]func(map[string]any) (float64, float64){
			"/statistics": func(o map[string]any) (float64, float64) {
				return o["doneProfitSum"].(float64), o["doneOrderNum"].(float64)
			},
			"/performance?group_by=symbol": func(o map[string]any) (float64, float64) {
				total := o["total"].(map[string]any)
				return total["profitSum"].(float64), total["closeNum"].(float64)
			},
			"/group_sta?group_by=symbol": func(o map[string]any) (sum, num float64) {
				for _, raw := range o["items"].([]any) {
					item := raw.(map[string]any)
					sum, num = sum+item["profitSum"].(float64), num+item["closeNum"].(float64)
				}
				return
			},
			"/today_num": func(o map[string]any) (float64, float64) {
				return o["dayDonePft"].(float64), o["dayDoneNum"].(float64)
			},
		} {
			code, out := getAs(t, f, "acc", path)
			if code != http.StatusOK {
				t.Fatalf("%s = %d %v", path, code, out)
			}
			sum, num := read(out)
			if sum != wantSum || int(num) != wantNum || shared(out) != wantFlag {
				t.Errorf("%s = sum %v num %v flagged=%v, want %v %v %v", path, sum, num, shared(out), wantSum, wantNum, wantFlag)
			}
		}
		_, summary := getAs(t, f, "acc", "/trade_summary")
		if shared(summary) != wantFlag {
			t.Errorf("trade_summary = %v", summary)
		}
		_, pairs := getAs(t, f, "acc", "/task_pairs")
		if fmt.Sprint(pairs["pairs"]) != "[A/USDT]" || shared(pairs) != wantFlag {
			t.Errorf("task_pairs = %v", pairs)
		}
	}
	check(1, 1, false)
	if code, out := getAs(t, f, "acc", fmt.Sprintf("/order_detail?order_id=%d", theirs)); code != http.StatusNotFound {
		t.Errorf("another account's order detail = %d %v", code, out)
	}
	if code, out := getAs(t, f, "acc", fmt.Sprintf("/order_detail?order_id=%d", mine)); code != http.StatusOK {
		t.Errorf("own order detail = %d %v", code, out)
	}
	h := newAPIHandlers(f.deps)
	if _, _, _, err := h.LookupLifecycleOrder(context.Background(), "acc", theirs); !errors.Is(err, fiber.ErrNotFound) {
		t.Errorf("another account's lifecycle lookup = %v", err)
	}
	// an account's own task has its own curve
	for _, path := range []string{"/equity_curve?kind=bot", "/strategy_equity"} {
		if code, out := getAs(t, f, "acc", path); code != http.StatusOK || shared(out) {
			t.Errorf("%s of an own task = %d %v", path, code, out)
		}
	}
	// a task the accounts once shared is stored per task only: its curve cannot be split by account
	f.deps.Orders.SetTask("acc", &ormo.BotTask{ID: 1, Info: `{"account":"acc","shared_since":1}`})
	for _, path := range []string{"/equity_curve?kind=bot", "/strategy_equity"} {
		if code, out := getAs(t, f, "acc", path); code != http.StatusOK || !shared(out) {
			t.Errorf("%s = %d %v", path, code, out)
		}
	}

	// a row without an archive key cannot be attributed: it stays, and the reply says so
	legacy := f.archive(t, "acc", "ts/a/2", 5, exitMS)
	_, conn, err := f.deps.Orders.Conn(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(context.Background(), "update iorder set info='{}' where id=$1", legacy); err != nil {
		t.Fatal(err)
	}
	conn.Close()
	check(6, 2, true)
}

func TestSingleAccountHistoryIsNotFlagged(t *testing.T) {
	f := newHistoryFixture(t, "acc")
	f.archive(t, "renamed", "ts/a/1", 3, f.deps.Clock.TimeMS()-1000)
	_, out := getAs(t, f, "acc", "/statistics")
	if out["doneOrderNum"].(float64) != 1 || shared(out) {
		t.Errorf("statistics = %v", out)
	}
}

// Real accounts keep their own tasks: nothing of a real bot's history is filtered or flagged.
func TestRealBotHistoryIsNotScoped(t *testing.T) {
	f := newHistoryFixture(t, "acc", "other")
	f.deps.Core.SetMode(core.ModeLive)
	f.deps.Core.SetEnv(core.EnvProd)
	f.archive(t, "acc", "ts/a/1", 1, f.deps.Clock.TimeMS()-1000)
	f.archive(t, "moved", "ts/b/1", 2, f.deps.Clock.TimeMS()-1000)
	_, out := getAs(t, f, "acc", "/statistics")
	if out["doneOrderNum"].(float64) != 2 || shared(out) {
		t.Errorf("statistics = %v", out)
	}
}

// The traded pairs of one account of a large shared history are one query, not a load of every order.
func TestTaskPairsOfLargeSharedHistory(t *testing.T) {
	f := newHistoryFixture(t, "acc", "other")
	_, conn, openErr := f.deps.Orders.Conn(context.Background(), true)
	if openErr != nil {
		t.Fatal(openErr)
	}
	_, err := conn.ExecContext(context.Background(), `with recursive c(x) as (select 1 union all select x+1 from c where x<50000)
insert into iorder(task_id,symbol,sid,timeframe,short,status,enter_tag,stop,init_price,quote_cost,exit_tag,leverage,enter_at,exit_at,strategy,stg_ver,max_pft_rate,max_draw_down,profit_rate,profit,info)
select 1,case when x%2=0 then 'A/USDT' else 'B/USDT' end,1,'1m',0,4,'t',0,1,1,'x',1,x,x,'s',1,0,0,0,0,
json_object('archive_key','venue|'||case when x%2=0 then 'acc' else 'other' end||'|USDT|s|'||x) from c`)
	conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	code, out := getAs(t, f, "acc", "/task_pairs")
	if code != http.StatusOK || fmt.Sprint(out["pairs"]) != "[A/USDT]" || shared(out) {
		t.Fatalf("task_pairs = %d %v", code, out)
	}
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("task_pairs took %v", took)
	}
	if _, out = getAs(t, f, "acc", "/task_pairs?start_ms=100000&end_ms=200000"); fmt.Sprint(out["pairs"]) != "[]" {
		t.Errorf("window: %v", out)
	}
}

// An account that got a task of its own still reads, on every surface, the orders it wrote to the shared one.
func TestPaperAccountReadsItsEarlierOrders(t *testing.T) {
	f := newHistoryFixture(t, "acc", "aaa") // "aaa" sorts first and gets the shared task
	exitMS := f.deps.Clock.TimeMS() - 1000
	theirs := f.archive(t, "aaa", "ts/a/1", 2, exitMS)
	mine := f.archive(t, "acc", "ts/b/1", 1, exitMS)
	// the task as an earlier version left it
	_, conn, err := f.deps.Orders.Conn(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(context.Background(), `insert into bottask(id,mode,name,create_at,start_at,stop_at,info) values(1,'live','bot',1,1,0,'')`); err != nil {
		t.Fatal(err)
	}
	conn.Close()
	if err := ormo.InitLiveTasksWithState(context.Background(), f.deps.Orders, []string{"acc", "aaa"}, "bot", false); err != nil {
		t.Fatal(err)
	}
	if f.deps.Orders.GetTaskID("acc") == 1 {
		t.Fatal("acc has no task of its own")
	}
	code, out := getAs(t, f, "acc", "/statistics")
	if code != http.StatusOK || out["doneOrderNum"].(float64) != 1 || out["doneProfitSum"].(float64) != 1 {
		t.Errorf("statistics = %d %v", code, out)
	}
	if _, pairs := getAs(t, f, "acc", "/task_pairs"); fmt.Sprint(pairs["pairs"]) != "[A/USDT]" {
		t.Errorf("task_pairs = %v", pairs)
	}
	if code, out = getAs(t, f, "acc", fmt.Sprintf("/order_detail?order_id=%d", mine)); code != http.StatusOK {
		t.Errorf("order_detail = %d %v", code, out)
	}
	if code, out = getAs(t, f, "acc", fmt.Sprintf("/order_detail?order_id=%d", theirs)); code != http.StatusNotFound {
		t.Errorf("another account's order_detail = %d %v", code, out)
	}
	h := newAPIHandlers(f.deps)
	if _, _, _, err := h.LookupLifecycleOrder(context.Background(), "acc", mine); err != nil {
		t.Errorf("own earlier order lifecycle: %v", err)
	}
	if _, _, _, err := h.LookupLifecycleOrder(context.Background(), "acc", theirs); !errors.Is(err, fiber.ErrNotFound) {
		t.Errorf("another account's lifecycle lookup = %v", err)
	}
}
