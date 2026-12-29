package venue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/account"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// portHub serves one account through BOTH transports of the same Hub.
type portHub struct {
	socket   *hubpkg.HubClient
	local    *hubpkg.LocalHubPort
	recorder *hubErrorRecorder
	key      ledger.AccountKey
	hub      *hubpkg.Hub
	path     string // the Hub socket
}

func newPortHub(t testing.TB, mutate func(*ledger.Instrument)) *portHub {
	t.Helper()
	return newPortHubOn(t, true, mutate)
}

func newPortHubOn(t testing.TB, memory bool, mutate func(*ledger.Instrument)) *portHub {
	t.Helper()
	b, _ := strategyService(t, memory)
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
	socket := hubpkg.NewHubClient(path)
	t.Cleanup(socket.Close)
	local := hubpkg.NewLocalHubPort(hub)
	t.Cleanup(local.Close)
	recorder := &hubErrorRecorder{}
	local.SetErrorObserver(recorder.Observe)
	key := b.Service().AccountKey()
	ctx := context.Background()
	if err := local.Register(ctx, hubpkg.HubAccountRegistration{Account: key, Env: "dry_run", Configuration: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := local.ClaimStrategyWriter(ctx, key, account.StrategyWriterClaim{Strategy: "a", WriterID: "session-a"}); err != nil {
		t.Fatal(err)
	}
	return &portHub{socket: socket, local: local, recorder: recorder, key: key, hub: hub, path: path}
}

func (h *portHub) ports() map[string]hubpkg.HubPort {
	return map[string]hubpkg.HubPort{"socket": h.socket, "local": h.local}
}

// classifyPortError reduces an error to what robot code may branch on.
func classifyPortError(err error) string {
	switch {
	case err == nil:
		return "nil"
	case errors.Is(err, ledger.ErrVenueMinimum):
		return "venue_minimum"
	case errors.Is(err, account.ErrStaleStrategyWriter):
		return "stale_strategy_writer"
	case errors.Is(err, store.ErrPolicyCancellationRecoveryRequired):
		return "cancellation_recovery"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, account.ErrHubAccountNotRegistered):
		// robot code branches on it (it registers again); the text stays fixed
		return "not_registered:" + err.Error()
	}
	if code, ok := account.RejectionCode(err); ok {
		return "rejected:" + code
	}
	var typed *ledger.RejectedError
	if errors.As(err, &typed) {
		return "rejected-unlisted"
	}
	return "other:" + err.Error()
}

const genericHubFailure = "other:execution: hub operation failed; inspect account recovery state before retrying"

// The same scenario against the socket client and the in-process port must end
// in the same classification, and unclassified failures must be the fixed
// generic text (never the owner's raw message).
func TestLocalHubPortMatchesSocketClassification(t *testing.T) {
	create := func(h *portHub, p hubpkg.HubPort, mutate func(*account.PendingCommand)) error {
		command := pendingCreate("create-"+t.Name(), "a")
		command.StrategyEpoch, command.StrategySequence = 1, 1
		command.Create.Conditions.Limit = intentPrice("110")
		mutate(&command)
		_, err := p.ApplyPendingCommand(context.Background(), h.key, command)
		return err
	}
	scenarios := []struct {
		name   string
		mutate func(*ledger.Instrument)
		run    func(h *portHub, p hubpkg.HubPort) error
		want   string
	}{
		{"venue minimum on create", func(i *ledger.Instrument) { i.MinSteps = 1000 }, func(h *portHub, p hubpkg.HubPort) error {
			return create(h, p, func(*account.PendingCommand) {})
		}, "venue_minimum"},
		{"off tick on create", nil, func(h *portHub, p hubpkg.HubPort) error {
			return create(h, p, func(c *account.PendingCommand) { c.Create.Conditions.Limit = intentPrice("110.005") })
		}, "rejected:" + ledger.RejectLimitOffTick},
		{"risk limit on create", nil, func(h *portHub, p hubpkg.HubPort) error {
			return create(h, p, func(c *account.PendingCommand) {
				c.Create.QuantitySteps = 1000000000
				c.Create.Conditions.Limit = intentPrice("100")
			})
		}, "rejected:" + ledger.RejectRiskLimit},
		{"spot short on create", func(i *ledger.Instrument) { i.Valuation = ledger.ValuationSpot }, func(h *portHub, p hubpkg.HubPort) error {
			return create(h, p, func(c *account.PendingCommand) {
				c.Create.Side = ledger.Sell
				c.Create.Conditions.Limit = intentPrice("90")
			})
		}, "rejected:" + ledger.RejectSpotShort},
		{"allowlisted refusal on an edit stays generic", nil, func(h *portHub, p hubpkg.HubPort) error {
			ctx := context.Background()
			first := pendingCreate("edit-base", "a")
			first.StrategyEpoch, first.StrategySequence = 1, 1
			if _, err := h.socket.ApplyPendingCommand(ctx, h.key, first); err != nil {
				return fmt.Errorf("setup: %w", err)
			}
			edit := account.PendingCommand{ID: "edit-off-tick", Strategy: "a", Lot: first.Lot, ExpectedRevision: 1, Action: account.PendingEditLimit, Limit: intentPrice("90.005"), StrategyEpoch: 1, StrategySequence: 2}
			_, err := p.ApplyPendingCommand(ctx, h.key, edit)
			return err
		}, genericHubFailure},
		{"stale pending command", nil, func(h *portHub, p hubpkg.HubPort) error {
			_, err := p.ApplyPendingCommand(context.Background(), h.key, account.PendingCommand{ID: "stale", Strategy: "a", Lot: "missing", Action: account.PendingCancelEntry, StrategyEpoch: 1, StrategySequence: 1})
			return err
		}, genericHubFailure},
		{"time-series exit refusal", nil, func(h *portHub, p hubpkg.HubPort) error {
			_, err := p.ApplyTimeSeriesExit(context.Background(), h.key, account.TimeSeriesExitCommand{ID: "x", Strategy: "a"})
			return err
		}, genericHubFailure},
		{"fenced time-series exit", nil, func(h *portHub, p hubpkg.HubPort) error {
			ctx := context.Background()
			if _, err := p.ClaimStrategyWriter(ctx, h.key, account.StrategyWriterClaim{Strategy: "a", WriterID: "replacement", ExpectedEpoch: 1}); err != nil {
				return fmt.Errorf("setup: %w", err)
			}
			_, err := p.ApplyTimeSeriesExit(ctx, h.key, account.TimeSeriesExitCommand{ID: "fenced-exit", Strategy: "a", StrategyEpoch: 1, StrategySequence: 1})
			return err
		}, "stale_strategy_writer"},
		{"unregistered account", nil, func(h *portHub, p hubpkg.HubPort) error {
			other := h.key
			other.Account = other.Account + "-unknown"
			_, err := p.Snapshot(context.Background(), other)
			return err
		}, "not_registered:execution: hub operation failed; inspect account recovery state before retrying (cause: execution: hub account is not registered)"},
		{"canceled context", nil, func(h *portHub, p hubpkg.HubPort) error {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, err := p.Snapshot(ctx, h.key)
			return err
		}, "canceled"},
		{"success", nil, func(h *portHub, p hubpkg.HubPort) error {
			_, err := p.Snapshot(context.Background(), h.key)
			return err
		}, "nil"},
	}
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			got := map[string]string{}
			for _, name := range []string{"socket", "local"} {
				h := newPortHub(t, sc.mutate) // fresh account per transport
				got[name] = classifyPortError(sc.run(h, h.ports()[name]))
			}
			if got["socket"] != sc.want || got["local"] != sc.want {
				t.Fatalf("want %q on both, got %+v", sc.want, got)
			}
		})
	}
}

// Classes that need an owner failure the test Hub cannot produce are checked
// through a route whose handler fails as told, over the shared failure encoding
// (JSON-encoded like the socket) and client decoding.
func TestHubReplyMappingClasses(t *testing.T) {
	risk := ledger.Rejected(ledger.RejectRiskLimit, "secret detail")
	type outcome struct {
		resp account.PolicyReceipt
		err  error
	}
	run := func(entry bool, o outcome) (error, error) {
		route := hubpkg.NewHubRoute("probe", func(context.Context, *hubpkg.Hub, hubpkg.HubNone) (account.PolicyReceipt, error) {
			return o.resp, o.err
		})
		if entry {
			route = route.WithEntryRejections(func(hubpkg.HubNone) bool { return true })
		}
		var observed error
		core := &hubpkg.HubCore{}
		observe := func(_ string, err error) { observed = err }
		core.SetErrorObserver(observe)
		reply, ok := route.Execute(context.Background(), core, hubpkg.HubNone{})
		if !ok {
			return errors.New("execution: hub operation failed; inspect account recovery state before retrying"), observed
		}
		body, err := json.Marshal(reply)
		if err != nil {
			t.Fatal(err)
		}
		var decoded hubpkg.HubReply[account.PolicyReceipt]
		if err = json.Unmarshal(body, &decoded); err != nil {
			t.Fatal(err)
		}
		_, err = route.Decode(decoded)
		return err, observed
	}
	cases := []struct {
		name  string
		entry bool
		out   outcome
		want  string
	}{
		{"venue minimum on exit", false, outcome{err: &ledger.VenueMinimumError{Instrument: "BTC"}}, "venue_minimum"},
		{"venue minimum on edit", false, outcome{err: ledger.ErrVenueMinimum}, "venue_minimum"},
		{"rejection on create", true, outcome{err: risk}, "rejected:" + ledger.RejectRiskLimit},
		{"rejection on exit kind", false, outcome{err: risk}, genericHubFailure},
		{"wrapped rejection on exit kind", false, outcome{err: errors.Join(errors.New("x"), risk)}, genericHubFailure},
		{"policy cancellation recovery", false, outcome{err: fmt.Errorf("wrap: %w", store.ErrPolicyCancellationRecoveryRequired)}, "cancellation_recovery"},
		{"policy evidence changed", false, outcome{err: account.ErrPolicyEvidenceChanged}, "other:" + account.ErrPolicyEvidenceChanged.Error()},
		{"accepted send failed", false, outcome{resp: account.PolicyReceipt{Accepted: true}, err: errors.New("send failed: secret")}, "other:" + hubpkg.ErrHubSendFailed.Error()},
		{"arbitrary raw error", false, outcome{err: errors.New("secret token abc")}, genericHubFailure},
		{"context canceled in owner", false, outcome{err: context.Canceled}, genericHubFailure},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err, observed := run(tc.entry, tc.out)
			if got := classifyPortError(err); got != tc.want {
				t.Fatalf("want %q, got %q", tc.want, got)
			}
			if err != nil && strings.Contains(err.Error(), "secret") {
				t.Fatalf("raw text leaked: %v", err)
			}
			if tc.out.err != nil && tc.name == "arbitrary raw error" && observed == nil {
				t.Fatal("observer did not get the raw error")
			}
		})
	}
}

// The in-process port feeds the host observer the raw error, like the server.
func TestLocalHubPortObserverReceivesRawError(t *testing.T) {
	h := newPortHub(t, nil)
	_, err := h.local.ApplyPendingCommand(context.Background(), h.key, account.PendingCommand{ID: "stale", Strategy: "a", Lot: "missing", Action: account.PendingCancelEntry, StrategyEpoch: 1, StrategySequence: 1})
	if classifyPortError(err) != genericHubFailure {
		t.Fatal(err)
	}
	seen := h.recorder.snapshot()
	if len(seen) != 1 || seen[0].path != "/v1/pending-command" || seen[0].err == nil || seen[0].err.Error() == err.Error() {
		t.Fatalf("observer must get the raw error, not the client one: %+v", seen)
	}
	h.local.SetErrorObserver(nil)
	_, _ = h.local.ApplyPendingCommand(context.Background(), h.key, account.PendingCommand{ID: "stale2", Strategy: "a", Lot: "missing", Action: account.PendingCancelEntry, StrategyEpoch: 1, StrategySequence: 2})
	if len(h.recorder.snapshot()) != 1 {
		t.Fatal("observer called after removal")
	}
}

// Mutating anything the port returned must not change the owner's later
// answers (the in-process path must not share memory with the owner).
func TestLocalHubPortResponsesAreIsolatedFromOwner(t *testing.T) {
	h := newPortHub(t, nil)
	ctx := context.Background()
	command := pendingCreate("alias", "a")
	command.StrategyEpoch, command.StrategySequence = 1, 1
	command.Create.Protections = []ledger.PositionProtection{{Kind: ledger.StopLossProtection, Level: intentPrice("80")}}
	if _, err := h.local.ApplyPendingCommand(ctx, h.key, command); err != nil {
		t.Fatal(err)
	}
	// The request is isolated too: reshaping it after the call changes nothing.
	command.Create.Protections[0].Level = intentPrice("1")
	command.Create.Instrument = "ZZZ"

	wantPending, err := h.socket.PendingOrders(ctx, h.key)
	if err != nil || len(wantPending) != 1 {
		t.Fatal(wantPending, err)
	}
	wantSnap, err := h.socket.Snapshot(ctx, h.key)
	if err != nil {
		t.Fatal(err)
	}
	pending, err := h.local.PendingOrders(ctx, h.key)
	if err != nil || !reflect.DeepEqual(pending, wantPending) {
		t.Fatalf("local view differs from socket view: %v\n%+v\n%+v", err, pending, wantPending)
	}
	snap, err := h.local.Snapshot(ctx, h.key)
	if err != nil {
		t.Fatal(err)
	}
	// Vandalise every returned value.
	pending[0].Instrument.ID = "mutated"
	if len(pending[0].Specs) == 0 {
		t.Fatal("test needs a protection spec")
	}
	pending[0].Specs[0].Level = intentPrice("1")
	pending[0].Specs = append(pending[0].Specs, ledger.PositionProtection{Kind: ledger.TakeProfitProtection})
	pending = append(pending[:0], ledger.PendingDefinition{})
	for k := range snap.SyntheticStrategyCash {
		snap.SyntheticStrategyCash[k] = intentPrice("-1")
	}
	snap.SyntheticStrategyCash["ghost"] = intentPrice("5")
	for i := range snap.Orders {
		snap.Orders[i] = ledger.StoredOrder{}
	}
	snap.Lots = append(snap.Lots, ledger.VirtualLot{})
	_ = pending

	gotPending, err := h.local.PendingOrders(ctx, h.key)
	if err != nil || !reflect.DeepEqual(gotPending, wantPending) {
		t.Fatalf("pending answer changed after the caller mutated its copy: %v\n%+v\n%+v", err, gotPending, wantPending)
	}
	gotSnap, err := h.local.Snapshot(ctx, h.key)
	if err != nil || !reflect.DeepEqual(gotSnap, wantSnap) {
		t.Fatalf("snapshot answer changed after the caller mutated its copy: %v", err)
	}
	if again, err := h.socket.PendingOrders(ctx, h.key); err != nil || !reflect.DeepEqual(again, wantPending) {
		t.Fatalf("owner state changed: %v", err)
	}
}

func TestNewLocalHubPortNilHub(t *testing.T) {
	if hubpkg.NewLocalHubPort(nil) != nil {
		t.Fatal("nil hub must give a nil port")
	}
}
