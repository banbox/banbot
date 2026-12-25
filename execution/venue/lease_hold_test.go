package venue

import (
	"context"
	"path/filepath"
	"strings"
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
		if c.Code == botstatus.StopsUnwatched && strings.HasPrefix(c.Key, "lease:") && strings.HasSuffix(c.Key, ":BTC") && c.ResolvedMS == 0 {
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

// splitBook is a long 10 of "a" (stop 95) against a short 6 of "b": the venue holds long 4.
func splitBook(t *testing.T, price *string) (*account.SharedAccountBorrow, *PaperAdapter) {
	t.Helper()
	for _, c := range botstatus.Conditions() { // the board outlives a test
		botstatus.Clear(c.Code, c.Key)
	}
	b, venue := strategyService(t, true)
	quoteAt(b.Service(), price)
	b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, time.Minute))
	openSplit(t, b)
	return b, venue
}

func quoteAt(svc *account.SharedAccount, price *string) {
	market := svc.Markets["BTC"]
	market.Quote = func(_ context.Context, _ string, now int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{Bid: intentPrice(*price), Ask: intentPrice(*price), AtMS: now, ReceivedMS: now, ValidUntilMS: now + 1000, Bar: now}, nil
	}
	svc.Markets["BTC"] = market
}

func openSplit(t *testing.T, b *account.SharedAccountBorrow) {
	t.Helper()
	ctx := context.Background()
	a := pendingCreate("create-a", "a")
	a.Create.Conditions = ledger.IntentConditions{}
	a.Create.Protections = []ledger.PositionProtection{{Kind: ledger.StopLossProtection, Level: intentPrice("95")}}
	sb := pendingCreate("create-b", "b")
	sb.Create.Side, sb.Create.Conditions, sb.Create.QuantitySteps = ledger.Sell, ledger.IntentConditions{}, 6
	for i, command := range []account.PendingCommand{a, sb} {
		if _, err := b.ApplyPendingCommand(ctx, command, int64(12+i)); err != nil {
			t.Fatal(err)
		}
	}
	advance(t, b, 20)
}

func ticks(t *testing.T, b *account.SharedAccountBorrow, from, n int64) {
	t.Helper()
	for i := from; i < from+n; i++ {
		advance(t, b, i*61_000)
	}
}

func wantLots(t *testing.T, b *account.SharedAccountBorrow, a, other int64) {
	t.Helper()
	if gotA, gotB := lotsOf(t, b, "a"), lotsOf(t, b, "b"); gotA != a || gotB != other {
		t.Fatalf("lots a=%d b=%d, want %d and %d", gotA, gotB, a, other)
	}
}

func orderCount(t *testing.T, b *account.SharedAccountBorrow) int {
	t.Helper()
	snap, err := b.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return len(snap.Orders)
}

func rearmedCondition() map[string]any {
	for _, c := range botstatus.Conditions() {
		if c.Code == botstatus.StopsUnwatched && strings.HasSuffix(c.Key, ":BTC:a") && strings.HasPrefix(c.Key, "rearmed:") && c.ResolvedMS == 0 {
			return c.Params
		}
	}
	return nil
}

// A lapsed lease splits a netted stop: what only reduces the venue position is sent at once, the rest is held,
// and the held part goes out when the lease is renewed with the price still beyond the stop.
func TestLeaseSplitsNettedStop(t *testing.T) {
	price := "100"
	b, _ := splitBook(t, &price)
	b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, -time.Minute))
	price = "90"
	ticks(t, b, 1, 2)
	wantLots(t, b, 6, -6)
	sent := orderCount(t, b)
	price = "50"
	ticks(t, b, 3, 5)
	wantLots(t, b, 6, -6)
	if got := orderCount(t, b); got != sent {
		t.Fatalf("the held part made %d more orders", got-sent)
	}
	if open, params := heldCondition(); !open || params["exit_count"] != 1 {
		t.Fatalf("condition = %v %v", open, params)
	}
	b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, time.Minute))
	ticks(t, b, 10, 2)
	wantLots(t, b, 0, -6)
	if open, _ := heldCondition(); open {
		t.Fatal("condition still open")
	}
}

// The part that reduces fills in pieces: what is still working is not sent again and the held part stays held.
func TestLeaseSplitStopFillsInParts(t *testing.T) {
	price := "100"
	b, venue := splitBook(t, &price)
	if err := venue.SetLiquidity(context.Background(), "BTC", 1); err != nil {
		t.Fatal(err)
	}
	b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, -time.Minute))
	price = "90"
	ticks(t, b, 1, 1)
	if got := lotsOf(t, b, "a"); got <= 6 || got >= 10 {
		t.Fatalf("first part: a=%d", got)
	}
	sent := orderCount(t, b)
	ticks(t, b, 2, 8)
	wantLots(t, b, 6, -6)
	if got := orderCount(t, b); got > sent {
		t.Fatalf("%d orders for the part already working", got-sent)
	}
}

// The other strategy closes while the rest is held: the held part became a reduction and goes out, while lapsed.
func TestLeaseHeldStopSentWhenPositionsMakeItReducing(t *testing.T) {
	price := "100"
	b, _ := splitBook(t, &price)
	b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, -time.Minute))
	price = "90"
	ticks(t, b, 1, 2)
	wantLots(t, b, 6, -6)
	exit := account.PendingCommand{ID: "exit-b", Strategy: "b", Lot: "lot-b", ExpectedRevision: revisionOf(t, b, "b"), Action: account.PendingSetExit, Exit: &account.PendingExitSpec{}}
	if _, err := b.ApplyPendingCommand(context.Background(), exit, 200_000); err != nil {
		t.Fatal(err)
	}
	ticks(t, b, 4, 3)
	wantLots(t, b, 0, 0)
}

// The price recovers while the rest is held: nothing is fired late, also not once it became a reduction; at
// renewal the stop is armed again, the window is reported, and a later cross fires it.
func TestLeaseHeldStopIsRearmedWhenThePriceRecovered(t *testing.T) {
	price := "100"
	b, _ := splitBook(t, &price)
	b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, -time.Minute))
	price = "90"
	ticks(t, b, 1, 2)
	price = "99"
	ticks(t, b, 3, 3)
	wantLots(t, b, 6, -6)
	if rearmedCondition() != nil {
		t.Fatal("re-armed while the lease is still lapsed")
	}
	b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, time.Minute))
	ticks(t, b, 6, 3)
	wantLots(t, b, 6, -6)
	params := rearmedCondition()
	if params == nil || params["reason"] != "lease_lapsed_stop_rearmed" || params["low"] != 90.0 || params["high"] != 99.0 || params["stop_price"] != 95.0 {
		t.Fatalf("rearmed condition = %v", params)
	}
	if open, _ := heldCondition(); open {
		t.Fatal("held condition still open")
	}
	price = "94"
	ticks(t, b, 9, 2)
	wantLots(t, b, 0, -6)
}

// A held remainder whose price left the stop stays unsent when the other strategy asks to close during the lapse:
// the two would cross and complete the stop that the price no longer justifies.
func TestLeaseRecoveredPriceIsNotFiredLateByAReduction(t *testing.T) {
	price := "100"
	b, _ := splitBook(t, &price)
	b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, -time.Minute))
	price = "90"
	ticks(t, b, 1, 2)
	price = "99"
	ticks(t, b, 3, 1)
	exit := account.PendingCommand{ID: "exit-b", Strategy: "b", Lot: "lot-b", ExpectedRevision: revisionOf(t, b, "b"), Action: account.PendingSetExit, Exit: &account.PendingExitSpec{}}
	if _, err := b.ApplyPendingCommand(context.Background(), exit, 250_000); err != nil {
		t.Fatal(err)
	}
	ticks(t, b, 5, 3)
	wantLots(t, b, 6, -6)
}

func revisionOf(t *testing.T, b *account.SharedAccountBorrow, strategy ledger.StrategyID) int64 {
	t.Helper()
	book, err := b.PendingOrders(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range book {
		if d.Order.Strategy == strategy {
			return d.CommandRevision
		}
	}
	t.Fatal("no order of", strategy)
	return 0
}

// The held remainder is in the durable book: a restarted owner still holds it and sends it at renewal.
func TestLeaseHeldStopSurvivesRestart(t *testing.T) {
	price := "100"
	dir, locks := t.TempDir(), t.TempDir()
	open := func(left time.Duration) (*account.SharedAccountBorrow, func()) {
		registry := &account.AccountRegistry{}
		owner, err := registry.Acquire(testIntent(ledger.Buy).Account)
		if err != nil {
			t.Fatal(err)
		}
		adapter, err := NewDurablePaperAdapter(intentPrice("1000"), intentPrice("0"), intentPrice("0"), PaperBidAsk)
		if err != nil {
			t.Fatal(err)
		}
		svc, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{Adapter: adapter, AuthoritativeSnapshot: true, StorePath: filepath.Join(dir, "execution.db"), SenderLeaseDir: locks})
		if err != nil {
			t.Fatal(err)
		}
		svc.Executor.Lease = leaseGuard(t, leaseBody(7, left))
		b := svc.Borrow()
		if len(mustPending(t, b)) == 0 {
			fundStrategies(t, svc.AccountStore)
		}
		if err := b.Reconcile("ready-"+left.String(), 0); err != nil {
			t.Fatal(err)
		}
		if err := b.RegisterRiskPolicy("v1", domainRisk()); err != nil {
			t.Fatal(err)
		}
		if err := b.RegisterAccountQuotes([]ledger.Instrument{ledgerInstrument()}, func(context.Context, string, int64) (ledger.VisibleQuote, error) {
			return ledger.VisibleQuote{}, nil
		}, nil); err != nil {
			t.Fatal(err)
		}
		quoteAt(svc, &price)
		return b, func() { b.Release(); registry.Close(); svc.Close() }
	}
	b, stop := open(time.Minute)
	openSplit(t, b)
	b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, -time.Minute))
	price = "90"
	ticks(t, b, 1, 2)
	wantLots(t, b, 6, -6)
	stop()

	b, stop = open(-time.Minute)
	held := 0
	for _, d := range mustPending(t, b) {
		if d.Order.Strategy == "a" && d.Order.ExitHeld != nil && d.Order.Exit != nil && d.Order.Desired == 0 {
			held++
		}
	}
	if held != 1 {
		t.Fatalf("held exit not in the book: %+v", mustPending(t, b))
	}
	ticks(t, b, 3, 2)
	wantLots(t, b, 6, -6)
	b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, time.Minute))
	ticks(t, b, 6, 2)
	wantLots(t, b, 0, -6)
	stop()
}

func mustPending(t *testing.T, b *account.SharedAccountBorrow) []ledger.PendingDefinition {
	t.Helper()
	book, err := b.PendingOrders(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return book
}

// splitBookWithMinimum is splitBook on an instrument with a minimum order.
func splitBookWithMinimum(t *testing.T, price *string, minSteps int64, minNotional string) *account.SharedAccountBorrow {
	t.Helper()
	for _, c := range botstatus.Conditions() {
		botstatus.Clear(c.Code, c.Key)
	}
	b, _ := strategyService(t, true)
	quoteAt(b.Service(), price)
	market := b.Service().Markets["BTC"]
	market.Instrument.MinSteps = minSteps
	if minNotional != "" {
		market.Instrument.MinNotional = intentPrice(minNotional)
	}
	b.Service().Markets["BTC"] = market
	b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, time.Minute))
	openSplit(t, b)
	wantLots(t, b, 10, -6)
	return b
}

// The held remainder is worth less than the minimum notional: the reducing part still goes out, at a lapsed lease
// and after its renewal; the remainder is held with that reason and sent once it is large enough.
func TestSplitRemainderBelowTheMinimumDoesNotBlockTheReducingPart(t *testing.T) {
	for _, lapsed := range []bool{true, false} {
		t.Run(map[bool]string{true: "lapsed", false: "valid"}[lapsed], func(t *testing.T) {
			price := "100"
			b := splitBookWithMinimum(t, &price, 0, "54.5") // 6 steps of 0.1 are worth 54 at 90
			if lapsed {
				b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, -time.Minute))
			}
			price = "90"
			ticks(t, b, 1, 3)
			wantLots(t, b, 6, -6)
			b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, time.Minute))
			ticks(t, b, 4, 2)
			wantLots(t, b, 6, -6)
			if open, params := heldCondition(); !open || params["reason"] != "exit_below_venue_minimum" {
				t.Fatalf("condition = %v %v", open, params)
			}
			price = "91" // 6 steps are now worth 54.6
			ticks(t, b, 6, 2)
			wantLots(t, b, 0, -6)
			if open, _ := heldCondition(); open {
				t.Fatal("condition still open")
			}
		})
	}
}

// The reducing part is itself below the minimum quantity: nothing can be sent, and that is reported instead of
// failing the tick.
func TestSplitReducingPartBelowTheMinimumIsReported(t *testing.T) {
	price := "100"
	b := splitBookWithMinimum(t, &price, 5, "")
	b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, -time.Minute))
	price = "90"
	sent := orderCount(t, b)
	ticks(t, b, 1, 3)
	wantLots(t, b, 10, -6)
	if got := orderCount(t, b); got != sent {
		t.Fatalf("%d orders below the minimum", got-sent)
	}
	open, params := heldCondition()
	if !open || params["reason"] != "exit_below_venue_minimum" || params["account"] == "" {
		t.Fatalf("condition = %v %v", open, params)
	}
}

// The price left the stop while the rest was held; once the other strategy asks to close, the two net to a pure
// reduction, which is sent as soon as the stop is crossed again - without waiting for the renewal.
func TestLeaseHeldStopCrossedAgainIsSentWhenItBecameAReduction(t *testing.T) {
	price := "100"
	b, _ := splitBook(t, &price)
	b.Service().Executor.Lease = leaseGuard(t, leaseBody(7, -time.Minute))
	price = "90"
	ticks(t, b, 1, 2)
	price = "99"
	ticks(t, b, 3, 1)
	exit := account.PendingCommand{ID: "exit-b", Strategy: "b", Lot: "lot-b", ExpectedRevision: revisionOf(t, b, "b"), Action: account.PendingSetExit, Exit: &account.PendingExitSpec{}}
	if _, err := b.ApplyPendingCommand(context.Background(), exit, 250_000); err != nil {
		t.Fatal(err)
	}
	ticks(t, b, 5, 3)
	wantLots(t, b, 6, -6)
	price = "94"
	ticks(t, b, 8, 2)
	wantLots(t, b, 0, 0)
}
