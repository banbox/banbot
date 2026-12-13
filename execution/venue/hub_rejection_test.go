package venue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	hubpkg "github.com/banbox/banbot/execution/hub"
)


type rejectionHub struct {
	b        *account.SharedAccountBorrow
	venue    *PaperAdapter
	client   *hubpkg.HubClient
	recorder *hubErrorRecorder
	key      ledger.AccountKey
}


// newRejectionHub serves a strategy account over the real Unix-socket RPC. The
// market's quote is made valid at the hub's wall clock; mutate may reshape the
// instrument before the account is registered.
func newRejectionHub(t *testing.T, mutate func(*ledger.Instrument)) *rejectionHub {
	t.Helper()
	b, venue := strategyService(t, true)
	market := b.Service().Markets["BTC"]
	if mutate != nil {
		mutate(&market.Instrument)
	}
	market.Quote = func(_ context.Context, _ string, now int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{Bid: intentPrice("100"), Ask: intentPrice("100"), AtMS: now, ReceivedMS: now, ValidUntilMS: now + 60000, Bar: 1}, nil
	}
	b.Service().Markets["BTC"] = market
	hub, err := hubpkg.NewHub(func(context.Context, hubpkg.HubAccountRegistration) (hubpkg.HubAccountBinding, error) {
		return hubpkg.HubAccountBinding{Account: b.Service(), Shutdown: func() error { return nil }}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	path := hubTestSocket(t)
	server, err := hubpkg.ListenHubUnix(path, hub)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	recorder := &hubErrorRecorder{}
	server.SetErrorObserver(recorder.Observe)
	client := hubpkg.NewHubClient(path)
	t.Cleanup(client.Close)
	key := b.Service().AccountKey()
	ctx := context.Background()
	if err := client.Register(ctx, hubpkg.HubAccountRegistration{Account: key, Env: "dry_run", Configuration: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.ClaimStrategyWriter(ctx, key, account.StrategyWriterClaim{Strategy: "a", WriterID: "session-a"}); err != nil {
		t.Fatal(err)
	}
	return &rejectionHub{b: b, venue: venue, client: client, recorder: recorder, key: key}
}


// assertUntouched fails if a rejected command left any trace: account state,
// pending book, plans, command receipt/revision, writer sequence or venue.
type accountTrace struct {
	snapshot ledger.AccountSnapshot
	book     []ledger.PendingDefinition
	hasPlan  bool
	metrics  PaperMetrics
	writer   store.StrategyWriterState
}


func (h *rejectionHub) trace(t *testing.T) accountTrace {
	t.Helper()
	ctx := context.Background()
	var out accountTrace
	var err error
	if out.snapshot, err = h.b.Snapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if out.book, err = h.b.PendingOrders(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = h.b.Service().AccountStore.LatestPlan(ctx); err == nil {
		out.hasPlan = true
	} else if !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	out.metrics = h.venue.Metrics()
	if out.writer, err = h.b.Service().AccountStore.StrategyWriter(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	return out
}


func (h *rejectionHub) assertNoReceipt(t *testing.T, command account.PendingCommand) {
	t.Helper()
	ctx := context.Background()
	for _, name := range []string{"pending-command:" + command.ID, "pending-revision:" + string(command.Lot)} {
		if _, err := h.b.Service().AccountStore.StrategyCheckpoint(ctx, command.Strategy, name); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("rejected command left checkpoint %s: %v", name, err)
		}
	}
}


func TestHubPendingCreateRejectionsAreTypedPreCommitAndSurviveRPC(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*ledger.Instrument)
		edit   func(*account.PendingCommand)
		code   string
		text   string
	}{
		{"tick", nil, func(c *account.PendingCommand) { c.Create.Conditions.Limit = intentPrice("110.005") }, ledger.RejectLimitOffTick, "violates instrument tick"},
		{"risk gross", nil, func(c *account.PendingCommand) {
			c.Create.QuantitySteps = 1000000000
			c.Create.Conditions.Limit = intentPrice("100")
		}, ledger.RejectRiskLimit, "budget exceeded"},
		{"spot short", func(i *ledger.Instrument) { i.Valuation = ledger.ValuationSpot }, func(c *account.PendingCommand) {
			c.Create.Side = ledger.Sell
			c.Create.Conditions.Limit = intentPrice("90")
		}, ledger.RejectSpotShort, "spot"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRejectionHub(t, tc.mutate)
			ctx := context.Background()
			command := pendingCreate("create-"+tc.code, "a")
			command.StrategyEpoch, command.StrategySequence = 1, 1
			command.Create.Conditions.Limit = intentPrice("110") // marketable
			tc.edit(&command)
			before := h.trace(t)
			_, err := h.client.ApplyPendingCommand(ctx, h.key, command)
			if code, ok := account.RejectionCode(err); !ok || code != tc.code {
				observed := h.recorder.snapshot()
				t.Fatalf("want typed %s over RPC, got %v (host saw %v)", tc.code, err, observed)
			}
			if !errors.Is(err, &ledger.RejectedError{Code: tc.code}) || errors.Is(err, ledger.ErrVenueMinimum) {
				t.Fatalf("typed rejection must match its code only: %v", err)
			}
			if strings.Contains(err.Error(), "budget") || strings.Contains(err.Error(), "instrument tick") {
				t.Fatalf("owner error text crossed the RPC: %v", err)
			}
			seen := h.recorder.snapshot()
			if len(seen) == 0 || !strings.Contains(seen[len(seen)-1].err.Error(), tc.text) {
				t.Fatalf("host log lost the raw error: %+v", seen)
			}
			after := h.trace(t)
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("rejected command changed the account:\nbefore %+v\nafter  %+v", before, after)
			}
			h.assertNoReceipt(t, command)

			// The identical command is refused again (deterministic), and a
			// valid one with a newer sequence is accepted afterwards.
			if _, again := h.client.ApplyPendingCommand(ctx, h.key, command); !errors.Is(again, &ledger.RejectedError{Code: tc.code}) {
				t.Fatalf("resend not refused identically: %v", again)
			}
			good := pendingCreate("create-good", "a")
			good.Lot = "lot-good"
			good.StrategyEpoch, good.StrategySequence = 1, 2
			if revision, err := h.client.ApplyPendingCommand(ctx, h.key, good); err != nil || revision != 1 {
				t.Fatalf("valid command after a rejection: %d %v", revision, err)
			}
		})
	}
}


// Self-cross and venue-minimum style rejections are raised while the plan is
// prepared. Self-cross is reached directly (a same-strategy opposing delta).
func TestHubSelfCrossRejectionIsTypedAndPreCommit(t *testing.T) {
	h := newRejectionHub(t, nil)
	before := h.trace(t)
	request := strategyRequest("a", "cross", 10, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "long", SignedSteps: 10}, ledger.ExecutableTarget{Lot: "short", SignedSteps: -10})
	_, err := h.b.PrepareStrategy(request)
	if code, ok := account.RejectionCode(err); !ok || code != ledger.RejectSelfCross {
		t.Fatalf("want self-cross rejection, got %v", err)
	}
	after := h.trace(t)
	if !reflect.DeepEqual(before, after) {
		t.Fatal("self-cross left a trace")
	}
}


// Only a new entry may be dropped. The same refusals for any other command, on
// another endpoint, or with a code outside the closed set stay generic.
func TestHubRPCRejectionGate(t *testing.T) {
	risk := ledger.Rejected(ledger.RejectRiskLimit, "secret detail")
	entry := func(action account.PendingCommandAction) bool {
		return hubpkg.RoutePendingCommand.EntryRejections(hubpkg.HubAccountCmd[account.PendingCommand]{Command: account.PendingCommand{Action: action}})
	}
	for _, tc := range []struct {
		name  string
		entry bool
		err   error
		want  string
	}{
		{"create", entry(account.PendingCreate), risk, ledger.RejectRiskLimit},
		{"wrapped", entry(account.PendingCreate), errors.Join(errors.New("x"), risk), ledger.RejectRiskLimit},
		{"edit", entry(account.PendingEditLimit), risk, ""},
		{"set exit", entry(account.PendingSetExit), risk, ""},
		{"protections", entry(account.PendingSetProtections), risk, ""},
		{"other endpoints", hubpkg.RouteTSExit.EntryRejections != nil || hubpkg.RouteRebalance.EntryRejections != nil, risk, ""},
		{"unknown code", entry(account.PendingCreate), &ledger.RejectedError{Code: "free text", Err: errors.New("x")}, ""},
		{"plain", entry(account.PendingCreate), errors.New("stale pending command revision"), ""},
		{"venue minimum any kind", false, ledger.ErrVenueMinimum, hubpkg.HubRejectedVenueMinimum},
		{"venue minimum edit", entry(account.PendingEditLimit), ledger.ErrVenueMinimum, hubpkg.HubRejectedVenueMinimum},
	} {
		if got := hubpkg.HubRejectionCode(tc.err, tc.entry); got != tc.want {
			t.Errorf("%s: got %q want %q", tc.name, got, tc.want)
		}
	}
}


// Anything that is not classified keeps the generic fail-closed answer.
func TestHubUnclassifiedPendingErrorsStayGeneric(t *testing.T) {
	h := newRejectionHub(t, nil)
	ctx := context.Background()
	stale := account.PendingCommand{ID: "stale", Strategy: "a", Lot: "missing", Action: account.PendingCancelEntry, StrategyEpoch: 1, StrategySequence: 1}
	_, err := h.client.ApplyPendingCommand(ctx, h.key, stale)
	if err == nil || !strings.Contains(err.Error(), "hub operation failed") {
		t.Fatalf("unclassified error must be the generic failure: %v", err)
	}
	if _, typed := account.RejectionCode(err); typed || errors.Is(err, ledger.ErrVenueMinimum) {
		t.Fatalf("unclassified error became typed: %v", err)
	}
	malformed := pendingCreate("bad", "a")
	malformed.StrategyEpoch, malformed.StrategySequence = 1, 2
	malformed.Create.Protections = []ledger.PositionProtection{{Kind: "invalid"}}
	if _, err = h.client.ApplyPendingCommand(ctx, h.key, malformed); err == nil || !strings.Contains(err.Error(), "hub operation failed") {
		t.Fatalf("malformed command must stay generic: %v", err)
	}
	// A stale writer sequence is never a droppable rejection.
	fresh := pendingCreate("fresh", "a")
	fresh.StrategyEpoch, fresh.StrategySequence = 1, 5
	if _, err = h.client.ApplyPendingCommand(ctx, h.key, fresh); err != nil {
		t.Fatal(err)
	}
	old := pendingCreate("old", "a")
	old.Lot = "lot-old"
	old.StrategyEpoch, old.StrategySequence = 1, 3
	if _, err = h.client.ApplyPendingCommand(ctx, h.key, old); err == nil {
		t.Fatal("stale sequence accepted")
	} else if _, typed := account.RejectionCode(err); typed {
		t.Fatalf("stale sequence became typed: %v", err)
	}
}
