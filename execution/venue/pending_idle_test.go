package venue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
)

func dbBytes(t testing.TB, path string) int64 {
	t.Helper()
	var total int64
	for _, suffix := range []string{"", "-wal"} {
		if info, err := os.Stat(path + suffix); err == nil {
			total += info.Size()
		}
	}
	return total
}

// restingStops saves n resting stop entries (stop above the quote) as the pending book.
func restingStops(t testing.TB, n int, memory bool) (*account.SharedAccountBorrow, func(price string)) {
	t.Helper()
	borrow, _ := strategyService(t, memory)
	service := borrow.Service()
	price := "100"
	market := service.Markets["BTC"]
	market.Quote = func(_ context.Context, _ string, now int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{Bid: intentPrice(price), Ask: intentPrice(price), AtMS: now, ReceivedMS: now, ValidUntilMS: now + 1000000, Bar: now}, nil
	}
	service.Markets["BTC"] = market
	definitions := make([]ledger.PendingDefinition, 0, n)
	for i := 0; i < n; i++ {
		order := pendingTestOrder(service.AccountStore, "a")
		suffix := fmt.Sprintf("%d", i)
		order.Lot = ledger.VirtualLotID("lot-a" + suffix)
		order.Entry.Lot = order.Lot
		order.Entry.ID = ledger.VirtualIntentID("pending-a" + suffix)
		order.Entry.Conditions.Stop = intentPrice("105")
		definitions = append(definitions, ledger.PendingDefinition{Order: *order, Instrument: ledgerInstrument()})
	}
	saveTestPendingBook(t, service.AccountStore, definitions)
	return borrow, func(p string) { price = p }
}

// storeProbe reads a SQLite store through its own connection: row counts per table and the file data
// version, which changes only when another connection committed a page change (a read-only transaction
// leaves it alone).
type storeProbe struct {
	db   *sql.DB
	conn *sql.Conn
	path string
}

func newStoreProbe(t *testing.T, path string) *storeProbe {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(); db.Close() })
	return &storeProbe{db: db, conn: conn, path: path}
}

func (p *storeProbe) version(t *testing.T) int64 {
	t.Helper()
	var v int64
	if err := p.conn.QueryRowContext(context.Background(), "PRAGMA data_version").Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func (p *storeProbe) rows(t *testing.T) map[string]int {
	t.Helper()
	ctx := context.Background()
	names, err := p.conn.QueryContext(ctx, "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'exec_%'")
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for names.Next() {
		var name string
		if err := names.Scan(&name); err != nil {
			t.Fatal(err)
		}
		tables = append(tables, name)
	}
	names.Close()
	counts := make(map[string]int)
	for _, name := range tables {
		var n int
		if err := p.conn.QueryRowContext(ctx, "SELECT count(*) FROM "+name).Scan(&n); err != nil {
			t.Fatal(err)
		}
		counts[name] = n
	}
	return counts
}

func rowDelta(before, after map[string]int) string {
	var parts []string
	for name, n := range after {
		if n != before[name] {
			parts = append(parts, fmt.Sprintf("%s+%d", name, n-before[name]))
		}
	}
	return strings.Join(parts, " ")
}

// An order that merely rests must cost the store nothing: a tick that decides nothing new stores no plan and no
// identity record (SQLite: no committed page change at all; memory: no record).
func TestPendingIdleTickWritesNothing(t *testing.T) {
	for _, n := range []int{1, 10, 100} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			borrow, _ := restingStops(t, n, false)
			ctx := context.Background()
			path := borrow.Service().Opts.StorePath
			probe := newStoreProbe(t, path)
			if err := borrow.AdvancePendingExecution(ctx, 1000); err != nil {
				t.Fatal(err)
			}
			rows, size, writing := probe.rows(t), dbBytes(t, path), 0
			for tick := int64(1); tick <= 50; tick++ {
				version := probe.version(t)
				if err := borrow.AdvancePendingExecution(ctx, 1000+tick*1000); err != nil {
					t.Fatal(err)
				}
				if probe.version(t) != version {
					writing++
				}
			}
			delta := rowDelta(rows, probe.rows(t))
			t.Logf("n=%d writingTicks=%d/50 bytes=%d rows: %s", n, writing, dbBytes(t, path)-size, delta)
			if writing != 0 || delta != "" || dbBytes(t, path) != size {
				t.Fatalf("idle ticks wrote: %d of 50 ticks, bytes %d, rows %s", writing, dbBytes(t, path)-size, delta)
			}
		})
	}
	t.Run("memory", func(t *testing.T) {
		borrow, _ := restingStops(t, 10, true)
		ctx := context.Background()
		if err := borrow.AdvancePendingExecution(ctx, 1000); err != nil {
			t.Fatal(err)
		}
		before, err := borrow.Service().AccountStore.MemoryHistoryStats(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for tick := int64(1); tick <= 50; tick++ {
			if err := borrow.AdvancePendingExecution(ctx, 1000+tick*1000); err != nil {
				t.Fatal(err)
			}
		}
		after, err := borrow.Service().AccountStore.MemoryHistoryStats(ctx)
		if err != nil || after != before {
			t.Fatalf("idle ticks grew the memory store: %+v -> %+v (%v)", before, after, err)
		}
	})
}

// The first tick on which a stop crosses its trigger sends the entry, however many idle ticks came before; the
// idle ticks write nothing and so do not delay or replace the decision.
func TestPendingIdleTickThenCrossingActsOnThatTick(t *testing.T) {
	for _, memory := range []bool{false, true} {
		t.Run(fmt.Sprint("memory=", memory), func(t *testing.T) {
			borrow, setPrice := restingStops(t, 1, memory)
			ctx := context.Background()
			if err := borrow.AdvancePendingExecution(ctx, 1000); err != nil {
				t.Fatal(err)
			}
			var probe *storeProbe
			if !memory {
				probe = newStoreProbe(t, borrow.Service().Opts.StorePath)
			}
			const k = 6
			for tick := int64(1); tick < k; tick++ {
				var version int64
				if probe != nil {
					version = probe.version(t)
				}
				setPrice(fmt.Sprint(100 + tick%3)) // quotes move below the stop
				if err := borrow.AdvancePendingExecution(ctx, 1000+tick*1000); err != nil {
					t.Fatal(err)
				}
				if probe != nil && probe.version(t) != version {
					t.Fatalf("tick %d below the stop wrote to the store", tick)
				}
				snapshot, err := borrow.Snapshot(ctx)
				if err != nil || len(snapshot.Orders) != 0 {
					t.Fatalf("tick %d sent an order before the trigger: %v %v", tick, snapshot.Orders, err)
				}
			}
			setPrice("110")
			if err := borrow.AdvancePendingExecution(ctx, 1000+k*1000); err != nil {
				t.Fatal(err)
			}
			snapshot, err := borrow.Snapshot(ctx)
			if err != nil || len(snapshot.Lots) != 1 || snapshot.Lots[0].SignedSteps != 10 {
				t.Fatal("the crossing tick did not execute the stop entry", snapshot.Lots, err)
			}
			if _, err := borrow.Service().AccountStore.LatestPlan(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A restart while an order rests, with no write between the last idle tick and the restart, loses nothing: the
// persisted book and latest plan are all the owner needs, the first tick after the restart is idle again (the
// latest plan already declares the same state, so it stores nothing), and the stop still acts on the tick that
// crosses.
func TestPendingIdleRestartWithRestingOrder(t *testing.T) {
	borrow, venue := strategyService(t, false)
	service := borrow.Service()
	ctx := context.Background()
	market := service.Markets["BTC"]
	market.Quote = func(_ context.Context, _ string, now int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{Bid: intentPrice("100"), Ask: intentPrice("100"), AtMS: now, ReceivedMS: now, ValidUntilMS: now + 1000000, Bar: now}, nil
	}
	service.Markets["BTC"] = market
	definition := ledger.PendingDefinition{Order: *pendingTestOrder(service.AccountStore, "a"), Instrument: ledgerInstrument()}
	definition.Order.Entry.Conditions.Stop = intentPrice("105")
	saveTestPendingBook(t, service.AccountStore, []ledger.PendingDefinition{definition})
	for tick := int64(0); tick < 5; tick++ {
		if err := borrow.AdvancePendingExecution(ctx, 1000+tick*1000); err != nil {
			t.Fatal(err)
		}
	}
	bookBefore, err := service.AccountStore.StrategyCheckpoint(ctx, storepkg.PendingBookStrategy, storepkg.PendingBookName)
	if err != nil {
		t.Fatal(err)
	}
	planBefore, err := service.AccountStore.LatestPlan(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// plans an old build stored for every tick: the owner prunes them when it opens the store
	if err := service.AccountStore.Transaction(ctx, func(tx *sql.Tx) error {
		for n := int64(1); n <= 3; n++ {
			id := fmt.Sprintf("pending-tick-old%d", n)
			if _, err := tx.Exec("INSERT INTO exec_plan(account,id,sequence,payload) VALUES(?,?,?,'{}')", service.AccountStore.AccountID, id, -n); err != nil {
				return err
			}
			if _, err := tx.Exec("INSERT INTO exec_checkpoint(account,kind,strategy,name,payload) VALUES(?,'strategy','a',?,'{}')", service.AccountStore.AccountID, "target-revision:"+id); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	opts, path := service.Opts, service.Opts.StorePath
	borrow.Release()
	if err := service.Close(); err != nil {
		t.Fatal(err)
	}
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(definition.Order.Entry.Account)
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := account.NewSharedAccount(owner, opts)
	if err != nil {
		t.Fatal(err)
	}
	reopened := restarted.Borrow()
	t.Cleanup(func() { reopened.Release(); registry.Close(); restarted.Close() })
	if err := reopened.Reconcile("restart", 11); err != nil {
		t.Fatal(err)
	}
	price := "100"
	if err := reopened.RegisterAccountQuotes([]ledger.Instrument{ledgerInstrument()}, func(_ context.Context, _ string, now int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{Bid: intentPrice(price), Ask: intentPrice(price), AtMS: now, ReceivedMS: now, ValidUntilMS: now + 1000000, Bar: now}, nil
	}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.AccountStore.Plan(ctx, "pending-tick-old1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("opening the account did not prune the idle tick plans of the old build", err)
	}
	if _, err := restarted.AccountStore.StrategyCheckpoint(ctx, "a", "target-revision:pending-tick-old3"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("opening the account did not prune their identity records", err)
	}
	probe := newStoreProbe(t, path)
	for tick := int64(0); tick < 5; tick++ {
		version := probe.version(t)
		if err := reopened.AdvancePendingExecution(ctx, 20000+tick*1000); err != nil {
			t.Fatal(err)
		}
		if probe.version(t) != version {
			t.Fatalf("idle tick %d after the restart wrote to the store", tick)
		}
	}
	bookAfter, err := restarted.AccountStore.StrategyCheckpoint(ctx, storepkg.PendingBookStrategy, storepkg.PendingBookName)
	planAfter, planErr := restarted.AccountStore.LatestPlan(ctx)
	if err != nil || planErr != nil || string(bookAfter) != string(bookBefore) || planAfter.ID != planBefore.ID {
		t.Fatal("restart changed the resting order's durable state", err, planErr, planAfter.ID, planBefore.ID)
	}
	price = "110"
	if err := reopened.AdvancePendingExecution(ctx, 30000); err != nil {
		t.Fatal(err)
	}
	snapshot, err := reopened.Snapshot(ctx)
	if err != nil || len(snapshot.Lots) != 1 || snapshot.Lots[0].SignedSteps != 10 {
		t.Fatal("the stop did not act on the crossing tick after the restart", snapshot.Lots, err)
	}
	if position, err := venue.Snapshot(ctx); err != nil || position.Positions["BTC"] != 10 {
		t.Fatal("the stop entry did not reach the venue", position, err)
	}
}

// A closed entry gate does not make resting orders write every tick: once the entries it refuses have ended, a
// tick that clamps nothing is idle like any other.
func TestPendingIdleTickWithClosedEntryGate(t *testing.T) {
	borrow, _ := restingStops(t, 3, false)
	ctx := context.Background()
	if _, err := borrow.Service().SetEntryGate(ctx, true, "test", "closed"); err != nil {
		t.Fatal(err)
	}
	probe := newStoreProbe(t, borrow.Service().Opts.StorePath)
	for tick := int64(0); tick < 4; tick++ { // the first ticks end the refused entries
		if err := borrow.AdvancePendingExecution(ctx, 1000+tick*1000); err != nil {
			t.Fatal(err)
		}
	}
	for tick := int64(4); tick < 30; tick++ {
		version := probe.version(t)
		if err := borrow.AdvancePendingExecution(ctx, 1000+tick*1000); err != nil {
			t.Fatal(err)
		}
		if probe.version(t) != version {
			t.Fatalf("tick %d under a closed entry gate wrote to the store", tick)
		}
	}
}

// BenchmarkPendingIdleTick measures one tick of an account whose book only rests: time, allocations, and the
// store bytes / committing ticks per tick (SQLite).
func BenchmarkPendingIdleTick(b *testing.B) {
	for _, n := range []int{0, 1, 10, 100} {
		b.Run(fmt.Sprint(n, "orders"), func(b *testing.B) {
			borrow, _ := restingStops(b, n, false)
			ctx := context.Background()
			path := borrow.Service().Opts.StorePath
			if err := borrow.AdvancePendingExecution(ctx, 1000); err != nil {
				b.Fatal(err)
			}
			size := dbBytes(b, path)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := borrow.AdvancePendingExecution(ctx, 2000+int64(i)*1000); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(dbBytes(b, path)-size)/float64(b.N), "store-bytes/tick")
		})
	}
}
