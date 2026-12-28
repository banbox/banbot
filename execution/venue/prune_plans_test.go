package venue

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
)

// Plans no order, intent origin or internal match refers to are history: only the newest ones are kept. A command
// plan carries the account's still-open intents as members, which must not pin it for ever.
func TestPruneSupersededPlansBoundsCommandPlanHistory(t *testing.T) {
	ctx := context.Background()
	s, _, _, _ := testStore(t)
	// the origin plan of an intent and its order
	origin := planOrder(t, s, "origin", 0, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 1})
	carried := origin.Allocations[0].IntentID
	prefixes := []string{"time-series-exit-", "pending-command-", "pending-tick-", "rebalance-"}
	const total = 41
	ids := []string{}
	for n := 1; n <= total; n++ {
		id := prefixes[n%len(prefixes)] + string(rune('A'+n/26)) + string(rune('a'+n%26))
		ids = append(ids, id)
		if err := s.Transaction(ctx, func(tx *sql.Tx) error {
			if _, err := tx.Exec("INSERT INTO exec_plan(account,id,sequence,payload) VALUES(?,?,?,?)", s.AccountID, id, n, `{"ID":"`+id+`"}`); err != nil {
				return err
			}
			if _, err := tx.Exec("INSERT INTO exec_plan_intent(account,plan_id,intent_id) VALUES(?,?,?)", s.AccountID, id, string(carried)); err != nil {
				return err
			}
			_, err := tx.Exec("INSERT INTO exec_checkpoint(account,kind,strategy,name,payload) VALUES(?,'strategy','a',?,'{}')", s.AccountID, "target-revision:"+id)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	pruned, err := s.PruneSupersededPlans(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	// the newest is the latest plan, 10 older ones are kept; a plan of another identity is never touched
	removable := 0
	for n, id := range ids {
		sequence := n + 1
		gone := sequence < total-10 && id[:10] != "rebalance-"
		if gone {
			removable++
		}
		_, err := s.Plan(ctx, id)
		if gone != errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("plan %s (sequence %d): pruned=%v, err=%v", id, sequence, gone, err)
		}
		_, err = s.StrategyCheckpoint(ctx, "a", "target-revision:"+id)
		if gone != errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("identity record of %s: pruned=%v, err=%v", id, gone, err)
		}
	}
	if pruned != removable {
		t.Fatalf("pruned %d plans, want %d", pruned, removable)
	}
	if _, err := s.Plan(ctx, "plan-origin"); err != nil {
		t.Fatal("the plan of an order was pruned", err)
	}
	if _, err := s.Order(ctx, origin.ID); err != nil {
		t.Fatal(err)
	}
	if again, err := s.PruneSupersededPlans(ctx, 10); err != nil || again != 0 {
		t.Fatal(again, err)
	}
	if disabled, err := s.PruneSupersededPlans(ctx, -1); err != nil || disabled != 0 {
		t.Fatal(disabled, err)
	}
}
