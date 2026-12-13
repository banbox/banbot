package venue

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// freshReader opens a brand-new read-only connection: it sees only what a crash-surviving WAL commit made
// durable, never the writer connection's in-flight state.
func freshReader(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", (&url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "mode=ro"}).String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func groupFills(order string, n int, from int) []ledger.FillReport {
	reports := make([]ledger.FillReport, n)
	for i := range reports {
		reports[i] = ledger.FillReport{EventID: fmt.Sprintf("%s-fill-%d", order, from+i), OrderID: order, Steps: 1, Price: intentPrice("100"), Fee: intentPrice("0.01"), AtMS: int64(12 + from + i)}
	}
	return reports
}

// TestGroupCommitKeepsPersistBeforeSend proves the ordering contract under group commit: several fills of one
// owner step commit as ONE transaction, and that commit is durable and visible to an unrelated connection
// before the next command's send reaches the venue; the send itself sees its own Sending record committed.
func TestGroupCommitKeepsPersistBeforeSend(t *testing.T) {
	s, _, h, path := testStore(t)
	first := planOrder(t, s, "first", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 10})
	e := executorFor(s, h, &fakeExecutionAdapter{})
	if err := e.Send(first.ID, 11); err != nil {
		t.Fatal(err)
	}
	reader := freshReader(t, path)

	before := s.DurableCommits()
	if err := e.ApplyTrades(groupFills(first.ID, 4, 0)); err != nil {
		t.Fatal(err)
	}
	if got := s.DurableCommits() - before; got != 1 {
		t.Fatalf("4 fills of one owner step took %d transactions, want 1 group commit", got)
	}
	var fills int
	if err := reader.QueryRow("SELECT count(*) FROM exec_event WHERE kind='ExchangeFill'").Scan(&fills); err != nil || fills != 4 {
		t.Fatalf("group commit not durable for a fresh connection: %d %v", fills, err)
	}

	second := planOrder(t, s, "second", 2, ledger.Buy, ledger.EntryIntent, map[string]int64{"b": 5})
	sent := false
	a := &fakeExecutionAdapter{}
	a.submit = func(ctx context.Context, o ledger.OrderIntent, client string) (ledger.SubmitReceipt, error) {
		sent = true
		var state string
		if err := reader.QueryRow("SELECT state FROM exec_order WHERE id=?", o.ID).Scan(&state); err != nil || state != string(ledger.OrderSending) {
			t.Fatalf("command not durably committed before send: %q %v", state, err)
		}
		var n int
		if err := reader.QueryRow("SELECT count(*) FROM exec_event WHERE kind='ExchangeFill'").Scan(&n); err != nil || n != 4 {
			t.Fatalf("earlier group not committed before send: %d %v", n, err)
		}
		return ledger.SubmitReceipt{ExchangeID: "exchange-" + o.ID}, nil
	}
	if err := executorFor(s, h, a).Send(second.ID, 20); err != nil || !sent {
		t.Fatal(sent, err)
	}
}

// TestGroupCommitIsAtomicAndReplaySafe: a failing member rolls the whole group back (no event ID consumed, no
// partial highwater), and replaying a committed group applies nothing twice.
func TestGroupCommitIsAtomicAndReplaySafe(t *testing.T) {
	s, _, h, _ := testStore(t)
	order := planOrder(t, s, "order", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 10})
	e := executorFor(s, h, &fakeExecutionAdapter{})
	if err := e.Send(order.ID, 11); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	bad := groupFills(order.ID, 3, 0)
	bad[2].Steps = 99 // exceeds the frozen order
	before := s.DurableCommits()
	if _, err := s.ApplyFills(ctx, bad); err == nil {
		t.Fatal("overfilling group committed")
	}
	if s.DurableCommits() != before {
		t.Fatal("failed group committed a transaction")
	}
	stored, _ := s.Order(ctx, order.ID)
	if stored.FilledSteps != 0 {
		t.Fatal("failed group left a partial highwater", stored.FilledSteps)
	}
	good := groupFills(order.ID, 3, 0)
	applied, err := s.ApplyFills(ctx, good)
	if err != nil || len(applied) != 3 || !applied[0] || !applied[1] || !applied[2] {
		t.Fatal(applied, err)
	}
	applied, err = s.ApplyFills(ctx, good)
	if err != nil || applied[0] || applied[1] || applied[2] {
		t.Fatal("replayed group applied again", applied, err)
	}
	if stored, _ = s.Order(ctx, order.ID); stored.FilledSteps != 3 {
		t.Fatal(stored.FilledSteps)
	}
}

// TestReadsDoNotWaitForTheWriter: a snapshot reader neither blocks behind an open write transaction nor sees
// its uncommitted rows, and sees them as soon as the commit returned.
func TestReadsDoNotWaitForTheWriter(t *testing.T) {
	s, _, _, _ := testStore(t)
	ctx := context.Background()
	fundStrategies(t, s)
	before, err := s.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	entered, release, committed := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		committed <- s.Atomically(ctx, func(ctx context.Context) error {
			if _, err := s.ApplyCashEvent(ctx, ledger.CashEvent{ID: "held-write", Kind: ledger.CapitalTransfer, Postings: []ledger.CashPosting{{Strategy: "a", Amount: intentPrice("-10")}, {Strategy: "b", Amount: intentPrice("10")}}}); err != nil {
				return err
			}
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered
	read := make(chan error, 1)
	var during ledger.AccountSnapshot
	go func() {
		var err error
		during, err = s.Snapshot(ctx)
		read <- err
	}()
	select {
	case err := <-read:
		if err != nil || during.Checkpoint != before.Checkpoint {
			t.Fatal("reader saw uncommitted state", during.Checkpoint, before.Checkpoint, err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("snapshot read blocked behind the open write transaction")
	}
	close(release)
	if err := <-committed; err != nil {
		t.Fatal(err)
	}
	after, err := s.Snapshot(ctx)
	if err != nil || after.Checkpoint <= before.Checkpoint {
		t.Fatal("committed write invisible to the next read", after.Checkpoint, before.Checkpoint, err)
	}
}

// TestGroupCommitCrashMidGroupRecovers: a failure while writing the third fill of a group leaves nothing of the
// group behind (also across a restart), and the same group applies in full once the fault is gone.
func TestGroupCommitCrashMidGroupRecovers(t *testing.T) {
	s, _, h, path := testStore(t)
	ctx := context.Background()
	order := planOrder(t, s, "order", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 10})
	if err := executorFor(s, h, &fakeExecutionAdapter{}).Send(order.ID, 11); err != nil {
		t.Fatal(err)
	}
	group := groupFills(order.ID, 4, 0)
	if _, err := s.Db.Exec(`CREATE TRIGGER crash_mid_group BEFORE INSERT ON exec_event WHEN NEW.id='` + group[2].EventID + `' BEGIN SELECT RAISE(ABORT,'crash'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ApplyFills(ctx, group); err == nil {
		t.Fatal("group survived the injected failure")
	}
	key := s.Key
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := store.OpenStore(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if stored, err := reopened.Order(ctx, order.ID); err != nil || stored.FilledSteps != 0 {
		t.Fatal("partial group visible after restart", stored.FilledSteps, err)
	}
	var n int
	if err := reopened.Db.QueryRow("SELECT count(*) FROM exec_event WHERE kind='ExchangeFill'").Scan(&n); err != nil || n != 0 {
		t.Fatal("fill events of a failed group persisted", n, err)
	}
	if _, err := reopened.Db.Exec("DROP TRIGGER crash_mid_group"); err != nil {
		t.Fatal(err)
	}
	applied, err := reopened.ApplyFills(ctx, group)
	if err != nil || len(applied) != 4 || !applied[0] || !applied[3] {
		t.Fatal(applied, err)
	}
	if stored, _ := reopened.Order(ctx, order.ID); stored.FilledSteps != 4 {
		t.Fatal(stored.FilledSteps)
	}
}

// TestReadAfterCloseFailsCleanly: reads racing or following Close return an error, never touch a closed pool.
func TestReadAfterCloseFailsCleanly(t *testing.T) {
	s, _, _, _ := testStore(t)
	ctx := context.Background()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = s.Snapshot(ctx)
			}
		}
	}()
	time.Sleep(20 * time.Millisecond)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	close(stop)
	<-done
	if _, err := s.Snapshot(ctx); err == nil {
		t.Fatal("snapshot after close succeeded")
	}
}
