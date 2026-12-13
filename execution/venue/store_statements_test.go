package venue

import (
	"context"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
)

// fillStatementBudget is the number of SQL statements one committed partial fill of a plain linear order may
// run (reads that miss the transaction cache and the deferred batched writes included). It was 35 when every
// repository call ran its own statement.
const fillStatementBudget = 24

func TestFillRunsFewStatements(t *testing.T) {
	s, _, h, _ := testStore(t)
	order := planOrder(t, s, "stmts", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 20})
	if err := executorFor(s, h, &fakeExecutionAdapter{}).Send(order.ID, 11); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	reports := groupFills(order.ID, 10, 0)
	for _, r := range reports[:2] {
		if _, err := s.ApplyFill(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	before := s.StatementCount()
	if _, err := s.ApplyFill(ctx, reports[2]); err != nil {
		t.Fatal(err)
	}
	single := s.StatementCount() - before
	before = s.StatementCount()
	if _, err := s.ApplyFills(ctx, reports[3:7]); err != nil {
		t.Fatal(err)
	}
	group := s.StatementCount() - before
	t.Logf("statements: single fill %d, 4-fill group %d (%.1f per fill)", single, group, float64(group)/4)
	if single > fillStatementBudget {
		t.Fatalf("a fill ran %d statements, budget %d", single, fillStatementBudget)
	}
	if group >= 4*single {
		t.Fatalf("a group of 4 fills ran %d statements, no fewer than 4 single fills (%d)", group, 4*single)
	}
}
