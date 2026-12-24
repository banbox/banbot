package venue

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/botstatus"
)

// stopBook opens a long for "a" at 100 with a stop at 95 (hedged also opens the opposite short of "b") on a venue
// quoting *price.
func stopBook(t *testing.T, hedged bool, price *string) (*account.SharedAccountBorrow, *PaperAdapter) {
	t.Helper()
	b, venue := strategyService(t, true)
	svc := b.Service()
	market := svc.Markets["BTC"]
	market.Quote = func(_ context.Context, _ string, now int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{Bid: intentPrice(*price), Ask: intentPrice(*price), AtMS: now, ReceivedMS: now, ValidUntilMS: now + 1000, Bar: now}, nil
	}
	svc.Markets["BTC"] = market
	ctx := context.Background()
	svc.Executor.Lease = leaseGuard(t, leaseBody(7, time.Minute))
	a := pendingCreate("create-a", "a")
	a.Create.Conditions = ledger.IntentConditions{}
	a.Create.Protections = []ledger.PositionProtection{{Kind: ledger.StopLossProtection, Level: intentPrice("95")}}
	if _, err := b.ApplyPendingCommand(ctx, a, 12); err != nil {
		t.Fatal(err)
	}
	if hedged {
		sb := pendingCreate("create-b", "b")
		sb.Create.Side, sb.Create.Conditions = ledger.Sell, ledger.IntentConditions{}
		if _, err := b.ApplyPendingCommand(ctx, sb, 13); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.AdvancePendingExecution(ctx, 20); err != nil {
		t.Fatal(err)
	}
	return b, venue
}

func lotsOf(t *testing.T, b *account.SharedAccountBorrow, strategy ledger.StrategyID) (steps int64) {
	t.Helper()
	snap, err := b.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, lot := range snap.Lots {
		if lot.Strategy == strategy {
			steps += lot.SignedSteps
		}
	}
	return steps
}

func heldCondition() (open bool, params map[string]any) {
	for _, c := range botstatus.Conditions() {
		if c.Code == botstatus.StopsUnwatched && c.Key == "lease:BTC" && c.ResolvedMS == 0 {
			return true, c.Params
		}
	}
	return false, nil
}

func advance(t *testing.T, b *account.SharedAccountBorrow, now int64) {
	t.Helper()
	if err := b.AdvancePendingExecution(context.Background(), now); err != nil {
		t.Fatal(err)
	}
}

// A lapsed lease holds a stop netted against another strategy: it stays pending, is reported, and fires when the
// lease is renewed.
func TestLeaseHoldsNettedStopAndFiresAfterRenewal(t *testing.T) {
	price := "100"
	b, _ := stopBook(t, true, &price)
	svc := b.Service()
	svc.Executor.Lease = leaseGuard(t, leaseBody(7, -time.Minute))
	price = "90"
	advance(t, b, 61_000)
	advance(t, b, 122_000)
	orders := func() int {
		snap, _ := b.Snapshot(context.Background())
		return len(snap.Orders)
	}
	held := orders()
	for i := int64(3); i < 8; i++ {
		advance(t, b, i*61_000)
	}
	if got := orders(); got != held {
		t.Fatalf("held exit stored %d more orders", got-held)
	}
	if got := lotsOf(t, b, "a"); got == 0 {
		t.Fatal("the netted stop was sent while the lease was lapsed")
	}
	open, params := heldCondition()
	if !open || params["reason"] != "lease_lapsed_exit_held" || params["exit_count"] != 1 {
		t.Fatalf("condition = %v %v", open, params)
	}
	svc.Executor.Lease = leaseGuard(t, leaseBody(7, time.Minute))
	price = "80"
	advance(t, b, 500_000)
	advance(t, b, 561_000)
	if got := lotsOf(t, b, "a"); got != 0 {
		t.Fatalf("stop did not fire after renewal: %d", got)
	}
	if got := lotsOf(t, b, "b"); got == 0 {
		t.Fatal("the other strategy was closed")
	}
	if open, _ := heldCondition(); open {
		t.Fatal("condition still open")
	}
}

// A stop that only reduces the venue position fires while the lease is lapsed.
func TestLeaseLapsedReducingStopFires(t *testing.T) {
	price := "100"
	b, _ := stopBook(t, false, &price)
	b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, -time.Minute))
	price = "90"
	advance(t, b, 61_000)
	advance(t, b, 122_000)
	if got := lotsOf(t, b, "a"); got != 0 {
		t.Fatalf("reducing stop not sent: %d", got)
	}
}

// A superseded process sends nothing.
func TestLeaseSupersededSendsNoStop(t *testing.T) {
	price := "100"
	b, _ := stopBook(t, false, &price)
	b.Service().Executor.Lease = leaseGuard(t, leaseBody(8, time.Minute))
	price = "90"
	_ = b.AdvancePendingExecution(context.Background(), 61_000)
	if got := lotsOf(t, b, "a"); got == 0 {
		t.Fatal("a superseded process sent the stop")
	}
}

// A venue-refused stop is sent again after ProtectionRetry, up to ProtectionAttempts times.
func TestVenueRefusedSoftwareStopIsRetried(t *testing.T) {
	price := "100"
	b, venue := stopBook(t, false, &price)
	venue.InjectFaults(PaperFaults{RefuseExits: true})
	price = "90"
	advance(t, b, 61_000)
	book, err := b.PendingOrders(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if od := book[0].Order; od.ProtectionRefusals != 1 || od.ProtectionDone[string(ledger.StopLossProtection)] {
		t.Fatalf("refusals=%d done=%v", od.ProtectionRefusals, od.ProtectionDone)
	}
	venue.InjectFaults(PaperFaults{})
	advance(t, b, 200_000)
	advance(t, b, 261_000)
	if got := lotsOf(t, b, "a"); got != 0 {
		t.Fatalf("refused stop was not retried: %d", got)
	}
}
