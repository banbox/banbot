package venue

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

func staleMetadata(timeframe string, createdMS int64) *store.TimeSeriesMetadata {
	return &store.TimeSeriesMetadata{OrderID: 7, StrategyName: "strat", Symbol: "BTC/USDT", TimeFrame: timeframe, EnterTag: "t", CreatedMS: createdMS, InitPrice: intentPrice("100")}
}

func staleCreate(id string, md *store.TimeSeriesMetadata) account.PendingCommand {
	c := pendingCreate(id, "a")
	c.Metadata = md
	return c
}

func wantStaleEntry(t *testing.T, err error) {
	t.Helper()
	if code, ok := account.RejectionCode(err); !ok || code != account.RejectStaleEntry {
		t.Fatalf("want typed %s, got %v", account.RejectStaleEntry, err)
	}
}

func TestStaleEntryWindowTable(t *testing.T) {
	const now = int64(10_000_000_000)
	min := time.Minute.Milliseconds()
	for name, tc := range map[string]struct {
		timeframe string
		age       int64
		stale     bool
	}{
		"1m fresh":                {"1m", 30_000, false},
		"1m just inside floor":    {"1m", 2*min - 1, false},
		"1m exactly floor":        {"1m", 2 * min, false},
		"1m just past floor":      {"1m", 2*min + 1, true},
		"5m inside 2x":            {"5m", 9 * min, false},
		"5m past 2x":              {"5m", 10*min + 1, true},
		"1h inside 2x":            {"1h", 119 * min, false},
		"1h past 2x":              {"1h", 121 * min, true},
		"ws uses floor, inside":   {"ws", 2 * min, false},
		"ws uses floor, past":     {"ws", 3 * min, true},
		"unparsable uses floor":   {"zz", 3 * min, true},
		"unparsable inside floor": {"zz", min, false},
		"future signal time":      {"1m", -5_000, false},
	} {
		if got := account.StaleEntry(&store.TimeSeriesMetadata{TimeFrame: tc.timeframe, CreatedMS: now - tc.age}, now); got != tc.stale {
			t.Errorf("%s: stale=%v, want %v", name, got, tc.stale)
		}
	}
	if account.StaleEntry(&store.TimeSeriesMetadata{TimeFrame: "1m", CreatedMS: 0}, now) {
		t.Error("a create without a signal time is not judged stale")
	}
}

func TestPendingCreateStaleEntryAdmission(t *testing.T) {
	for _, memory := range []bool{true, false} {
		t.Run(map[bool]string{true: "memory", false: "sqlite"}[memory], func(t *testing.T) {
			b, _ := strategyService(t, memory)
			ctx := context.Background()
			now := time.Now().UnixMilli()
			swapQuote(t, b, func(_ context.Context, _ string, at int64) (ledger.VisibleQuote, error) {
				return ledger.VisibleQuote{Bid: intentPrice("100"), Ask: intentPrice("100"), AtMS: at, ReceivedMS: at, ValidUntilMS: at + 3_600_000, Bar: at}, nil
			})

			// A fresh create is accepted.
			fresh := staleCreate("fresh", staleMetadata("1m", now-30_000))
			if revision, err := b.ApplyPendingCommand(ctx, fresh, now); err != nil || revision != 1 {
				t.Fatal(revision, err)
			}
			// Without time-series metadata the create is unaffected, whatever the clock.
			plain := pendingCreate("plain", "b")
			if _, err := b.ApplyPendingCommand(ctx, plain, now); err != nil {
				t.Fatal("create without metadata refused:", err)
			}

			// A stale create is refused with the typed code and commits nothing.
			before, err := b.PendingOrders(ctx)
			if err != nil {
				t.Fatal(err)
			}
			beforeSnap, _ := b.Snapshot(ctx)
			stale := staleCreate("stale", staleMetadata("1m", now-3*time.Minute.Milliseconds()))
			stale.Strategy, stale.Lot = "b", "lot-stale"
			_, err = b.ApplyPendingCommand(ctx, stale, now)
			wantStaleEntry(t, err)
			var rej *ledger.RejectedError
			if !errors.As(err, &rej) || rej.Scope.Lot != "lot-stale" || rej.Scope.Kind != ledger.EntryIntent {
				t.Fatalf("rejection lost its scope: %+v", rej)
			}
			if _, err := b.Service().AccountStore.StrategyCheckpoint(ctx, "b", "pending-command:stale"); !errors.Is(err, sql.ErrNoRows) {
				t.Fatal("stale create left a receipt:", err)
			}
			after, _ := b.PendingOrders(ctx)
			afterSnap, _ := b.Snapshot(ctx)
			if len(after) != len(before) || beforeSnap.RiskFrozen != afterSnap.RiskFrozen {
				t.Fatalf("stale create changed the book: %d -> %d", len(before), len(after))
			}
			// The same time-series timeframe widens the window: 3 minutes is fresh for 1h.
			wide := staleCreate("wide", staleMetadata("1h", now-3*time.Minute.Milliseconds()))
			wide.Strategy, wide.Lot = "b", "lot-wide"
			if _, err := b.ApplyPendingCommand(ctx, wide, now); err != nil {
				t.Fatal("1h create 3 minutes old refused:", err)
			}

			// An accepted command resent much later replays idempotently, even though stale now.
			later := now + time.Hour.Milliseconds()
			if revision, err := b.ApplyPendingCommand(ctx, fresh, later); err != nil || revision != 1 {
				t.Fatalf("accepted command replay after the window: revision %d, %v", revision, err)
			}
		})
	}
}

func TestStaleEntryRejectionIsTransportedForCreateOnly(t *testing.T) {
	if !account.HubRejectCodes[account.RejectStaleEntry] {
		t.Fatal("stale_entry missing from the closed rejection set")
	}
	err := (&hub.HubFault{Rejected: account.RejectStaleEntry}).Err()
	if code, ok := account.RejectionCode(err); !ok || code != account.RejectStaleEntry {
		t.Fatalf("reply decoding: %v", err)
	}
	request := hub.HubAccountCmd[account.PendingCommand]{Command: account.PendingCommand{Action: account.PendingCreate}}
	if got := hub.HubRejectionCode(ledger.Rejected(account.RejectStaleEntry, "x"), hub.RoutePendingCommand.EntryRejections(request)); got != account.RejectStaleEntry {
		t.Fatalf("create rejection not transported: %q", got)
	}
	request.Command.Action = account.PendingSetProtections
	if got := hub.HubRejectionCode(ledger.Rejected(account.RejectStaleEntry, "x"), hub.RoutePendingCommand.EntryRejections(request)); got != "" {
		t.Fatalf("non-create must stay generic: %q", got)
	}
}

// A committed entry whose order never left stays unsent once its signal is stale: a late retry of the command
// confirms it was accepted and transmits nothing.
func TestPendingCreateStaleReplayDoesNotSend(t *testing.T) {
	b, venue := strategyService(t, false)
	ctx := context.Background()
	now := time.Now().UnixMilli()
	swapQuote(t, b, func(_ context.Context, _ string, at int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{Bid: intentPrice("100"), Ask: intentPrice("100"), AtMS: at, ReceivedMS: at, ValidUntilMS: at + 3_600_000, Bar: at}, nil
	})
	if _, err := b.Service().AccountStore.Db.Exec(`CREATE TRIGGER fail_pending_send BEFORE UPDATE OF state ON exec_order WHEN NEW.state='Sending' BEGIN SELECT RAISE(ABORT,'injected pre-send failure'); END`); err != nil {
		t.Fatal(err)
	}
	create := staleCreate("late", staleMetadata("1m", now))
	create.Create.Conditions.Limit = intentPrice("100")
	if _, err := b.ApplyPendingCommand(ctx, create, now); err == nil {
		t.Fatal("pre-send failure not exercised")
	}
	if _, err := b.Service().AccountStore.Db.Exec(`DROP TRIGGER fail_pending_send`); err != nil {
		t.Fatal(err)
	}
	before := venue.Metrics()
	revision, err := b.ApplyPendingCommand(ctx, create, now+10*time.Minute.Milliseconds())
	if err != nil || revision != 1 {
		t.Fatal("the accepted command is not confirmed", revision, err)
	}
	if venue.Metrics() != before {
		t.Fatalf("a stale entry was sent: %+v -> %+v", before, venue.Metrics())
	}
}

// A ticker fallback price closes and protects, but never triggers or sends an entry.
func TestPendingEntryWaitsForDepth(t *testing.T) {
	b, venue := strategyService(t, true)
	ctx := context.Background()
	now := time.Now().UnixMilli()
	quote := func(fallback bool) {
		swapQuote(t, b, func(_ context.Context, _ string, at int64) (ledger.VisibleQuote, error) {
			return ledger.VisibleQuote{Bid: intentPrice("100"), Ask: intentPrice("100"), AtMS: at, ReceivedMS: at, ValidUntilMS: at + 3_600_000, Bar: at, Fallback: fallback}, nil
		})
	}
	quote(true)
	create := pendingCreate("waits", "a")
	create.Create.Conditions.Limit = intentPrice("100")
	if _, err := b.ApplyPendingCommand(ctx, create, now); err != nil {
		t.Fatal(err)
	}
	if fills := venue.Metrics().Fills; fills != 0 {
		t.Fatalf("an entry was sent on a ticker price: %d fills", fills)
	}
	quote(false)
	if err := b.AdvancePendingExecution(ctx, now+1000); err != nil {
		t.Fatal(err)
	}
	if fills := venue.Metrics().Fills; fills != 1 {
		t.Fatalf("the entry did not resume with depth: %d fills", fills)
	}
}
