package live

import (
	"net/http"
	"testing"

	"github.com/banbox/banbot/strat/refusal"

	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

// Entries the engine refused are listed for their account only, filterable and paged, and say that the list
// covers the time since the start.
func TestRefusedEntriesArePerAccount(t *testing.T) {
	m, alpha, _, _ := multiAccountFixture(t, "dry_run")
	submit := func(tag string, amount float64) {
		t.Helper()
		if err := engine.Of(alpha.job).SubmitEnter(&strat.EnterReq{Tag: tag, Amount: amount}); err != nil {
			t.Fatal(err)
		}
		_, _, _ = alpha.manager.ProcessOrders(alpha.job)
	}
	// below the lot step
	submit("small", 0.01)
	// paused entries: refused by the gate of the order manager
	alpha.deps.Core.SetNoEnterUntil("alpha", alpha.deps.Clock.TimeMS()+60_000)
	submit("paused", 1)

	list := func(user, account, query string) (items []map[string]any, out map[string]any) {
		t.Helper()
		code, out := m.call(http.MethodGet, "/api/bot/refused_entries"+query, user, account, nil)
		if code != http.StatusOK {
			t.Fatalf("%s %s = %d %v", account, query, code, out)
		}
		for _, raw := range out["items"].([]any) {
			items = append(items, raw.(map[string]any))
		}
		return items, out
	}
	items, out := list("alice", "alpha", "")
	if len(items) != 2 || items[0]["code"] != refusal.EntryDisabled || items[1]["code"] != refusal.SizeRejected ||
		items[1]["pair"] != "BTC" || items[1]["strategy"] != "legacy" || items[1]["side"] != "long" ||
		items[1]["account"] != "alpha" || items[1]["time_ms"] == nil {
		t.Fatalf("alpha = %v", items)
	}
	if out["capacity"].(float64) <= 0 || out["since_ms"] == nil {
		t.Errorf("the reply must say what it covers: %v", out)
	}
	if other, _ := list("bob", "beta", ""); len(other) != 0 {
		t.Errorf("beta sees alpha's refusals: %v", other)
	}
	for query, want := range map[string]int{"?code=size_rejected": 1, "?pair=BTC": 2, "?pair=ETH": 0, "?strategy=legacy": 2,
		"?strategy=x": 0, "?from_ms=1000000": 0, "?to_ms=1000000": 2} {
		if got, _ := list("alice", "alpha", query); len(got) != want {
			t.Errorf("%s = %d rows, want %d: %v", query, len(got), want, got)
		}
	}
	first, page := list("alice", "alpha", "?limit=1")
	cursor, _ := page["next_cursor"].(string)
	if len(first) != 1 || cursor == "" {
		t.Fatalf("first page = %v %v", first, page)
	}
	second, last := list("alice", "alpha", "?limit=1&cursor="+cursor)
	if len(second) != 1 || second[0]["code"] != refusal.SizeRejected || last["next_cursor"] != nil {
		t.Errorf("second page = %v %v", second, last)
	}
	if code, _ := m.call(http.MethodGet, "/api/bot/refused_entries", "bob", "alpha", nil); code != http.StatusForbidden {
		t.Errorf("bob on alpha = %d", code)
	}

	// an advice refusal keeps the id of the decision behind it
	alpha.deps.Strategies.NoteRefusal(refusal.Refusal{TimeMS: 200, Account: "alpha", Code: strat.RejectAdviceDirection, Msg: "advice record rec-1"})
	if got, _ := list("alice", "alpha", "?code="+strat.RejectAdviceDirection); len(got) != 1 || got[0]["advice_record_id"] != "rec-1" || got[0]["detail"] != nil {
		t.Errorf("advice refusal = %v", got)
	}
}
