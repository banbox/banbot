package venue

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"

	"github.com/banbox/banbot/execution/account"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// routeCase is one command run through a transport of the same account setup.
type routeCase struct {
	route string
	call  func(ctx context.Context, c *hubpkg.HubClient, key ledger.AccountKey) (any, error)
}

func routeCases() []routeCase {
	pending := func(id string, seq uint64, mutate func(*account.PendingCommand)) account.PendingCommand {
		c := pendingCreate(id, "a")
		c.StrategyEpoch, c.StrategySequence = 1, seq
		c.Create.Conditions.Limit = intentPrice("110")
		if mutate != nil {
			mutate(&c)
		}
		return c
	}
	return []routeCase{
		{"snapshot", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.Snapshot(ctx, k)
		}},
		{"writer-lease", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.WriterLease(ctx, k, "a")
		}},
		{"claim-writer", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.ClaimStrategyWriter(ctx, k, account.StrategyWriterClaim{Strategy: "a", WriterID: "session-a", ExpectedEpoch: 1})
		}},
		{"register", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return nil, c.Register(ctx, hubpkg.HubAccountRegistration{Account: k, Env: "dry_run", Configuration: json.RawMessage(`{}`)})
		}},
		{"money-scales", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.MoneyScales(ctx, k)
		}},
		{"register-contributor", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return nil, c.RegisterContributor(ctx, k, account.HubContributorRegistration{Strategy: "b", Capital: intentPrice("10"), Instruments: []string{"BTC"}})
		}},
		{"recovery_status", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.RecoveryStatuses(ctx)
		}},
		{"dashboard-status", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.DashboardStatus(ctx, k, 0)
		}},
		{"dashboard-targets", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.DashboardTargets(ctx, k)
		}},
		{"lifecycle", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.LifecycleReader(k)(ctx), nil
		}},
		{"set-loss-stop", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return nil, c.SetLossStopPolicy(ctx, k, store.LossStopPolicy{})
		}},
		{"loss-stop", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.LossStopStatus(ctx, k)
		}},
		{"set-admission", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return nil, c.SetAdmissionPolicy(ctx, k, "robot", store.AdmissionPolicy{MaxOpenOrders: 5})
		}},
		{"admission", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.AdmissionStatus(ctx, k)
		}},
		{"order-halt", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.OrderHaltStatus(ctx, k)
		}},
		{"reset-order-halt", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return nil, c.ResetOrderHalt(ctx, k, "operator")
		}},
		{"unfreeze-risk", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return nil, c.UnfreezeRisk(ctx, k, "operator")
		}},
		{"align-exchange", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.AlignExchange(ctx, k, false, "", "operator")
		}},
		{"exchange-data", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.ReadExchangeData(ctx, k, core.ExchangeDataRequest{Kind: core.ExchangeDataProbe})
		}},
		{"entry-gate", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.EntryGateStatus(ctx, k)
		}},
		{"set-entry-gate", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.SetEntryGate(ctx, k, false, "operator", "")
		}},
		{"bind-lease", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return nil, c.BindStrategyLeases(ctx, k, []ledger.StrategyID{"nobody"}, "/nonexistent/lease.json", 1, false)
		}},
		{"unbind-lease", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return nil, c.BindLease(ctx, k, []ledger.StrategyID{"nobody"}) // a test process has no lease
		}},
		{"order-reopen", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.ReopenRejectedOrder(ctx, k, store.OrderReopen{ID: "reopen-x", OrderID: "none", ClientID: "none", By: "op", Reason: "r", Evidence: "e"})
		}},
		{"account-risk", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.AccountRisk(ctx, k)
		}},
		{"strategy-totals", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.StrategyTotals(ctx, k, "a")
		}},
		{"visible-quote", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.VisibleQuote(ctx, k, "BTC")
		}},
		{"default-limit-price", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.DefaultLimitPrice(ctx, k, "BTC", ledger.Buy, 0)
		}},
		{"instrument-settled", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.InstrumentSettled(ctx, k, ledger.Instrument{ID: "BTC"}, false)
		}},
		{"settle-state", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.SettleState(ctx, k)
		}},
		{"settle-status", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.SettleStatus(ctx, k)
		}},
		{"settle-market", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return nil, c.SetMarketState(ctx, k, "BTC", ledger.MarketState{LimitUp: 11, LimitDown: 9})
		}},
		{"settle-event", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.ApplySettleEvent(ctx, k, "sender", ledger.BookEvent{ID: "roll:X:1", Kind: ledger.EventRollDay, Calendar: "X", TradingDay: 1, AtMS: 1})
		}},
		{"rebalance", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return nil, c.RebalanceStrategy(ctx, k, account.StrategyRebalance{Strategy: "a", PlanID: "p"}, 0)
		}},
		{"target-resume", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.ResumeStrategyTarget(ctx, k, hubpkg.HubTargetResume{Strategy: "a", ID: "p"})
		}},
		{"events", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.ProjectionEvents(ctx, k, "projection", 10)
		}},
		{"advance", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return nil, c.AdvanceProjection(ctx, k, "projection", 1)
		}},
		{"feed", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.ObservePendingFeed(ctx, k, account.PendingFeedObservation{EndMS: 1})
		}},
		{"pending-command", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.ApplyPendingCommand(ctx, k, pending("route-create", 1, nil))
		}},
		{"pending-command", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.ApplyPendingCommand(ctx, k, pending("route-off-tick", 2, func(p *account.PendingCommand) { p.Create.Conditions.Limit = intentPrice("110.005") }))
		}},
		{"pending-orders", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.PendingOrders(ctx, k)
		}},
		{"ts-projection", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.TimeSeriesProjection(ctx, k, account.TimeSeriesProjectionRequest{Name: "p", Limit: 5})
		}},
		{"ts-takeover-bind", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return nil, c.BindTimeSeriesTakeover(ctx, k, account.TimeSeriesTakeoverBinding{})
		}},
		{"ts-exit", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.ApplyTimeSeriesExit(ctx, k, account.TimeSeriesExitCommand{ID: "x", Strategy: "a", StrategyEpoch: 1, StrategySequence: 9})
		}},
		{"policy-accept", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.AcceptPolicyBatch(ctx, k, account.PolicyAcceptance{})
		}},
		{"policy-evidence", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return c.PolicyEvidence(ctx, k, "a")
		}},
		{"policy-cancel-entries", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			return nil, c.CancelPolicyEntries(ctx, k, store.HubPolicyEntriesCancel{})
		}},
		{"policy-resume", func(ctx context.Context, c *hubpkg.HubClient, k ledger.AccountKey) (any, error) {
			receipt, found, err := c.ResumePolicy(ctx, k, hubpkg.HubPolicyResume{Strategy: "a", ID: "none"})
			return []any{receipt, found}, err
		}},
	}
}

// zeroClockFields makes two runs comparable: wall-clock stamps (*MS) differ between runs.
func zeroClockFields(v any) any {
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			if strings.HasSuffix(k, "MS") {
				x[k] = float64(0)
			} else {
				x[k] = zeroClockFields(e)
			}
		}
	case []any:
		for i := range x {
			x[i] = zeroClockFields(x[i])
		}
	}
	return v
}

func canonicalResult(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var tree any
	if err := json.Unmarshal(raw, &tree); err != nil {
		t.Fatal(err)
	}
	out, _ := json.Marshal(zeroClockFields(tree))
	return string(out)
}

// The contract of the two Hub paths: every route, run in the same order against two identical accounts, one
// through the Unix socket and one through the in-process port (direct call on deep copies), ends in the same
// result and the same error class. This replaces "every local call is a JSON round trip" as the guarantee.
func TestHubRoutesSocketAndLocalAgree(t *testing.T) {
	cases := routeCases()
	covered := map[string]bool{}
	for _, c := range cases {
		covered[c.route] = true
	}
	var want []string
	for name := range hubpkg.HubRouteTable() {
		want = append(want, name)
	}
	sort.Strings(want)
	for _, name := range want {
		if !covered[name] {
			t.Errorf("route %q has no contract case", name)
		}
	}
	if len(covered) != len(want) {
		t.Fatalf("contract cases name routes the table lacks: %d cases vs %d routes", len(covered), len(want))
	}
	socketHub, localHub := newPortHub(t, nil), newPortHub(t, nil)
	ctx := context.Background()
	for i, c := range cases {
		gotSocket, errSocket := c.call(ctx, socketHub.socket, socketHub.key)
		gotLocal, errLocal := c.call(ctx, localHub.local.HubClient, localHub.key)
		if classifyPortError(errSocket) != classifyPortError(errLocal) {
			t.Errorf("#%d %s: error class socket %q, local %q", i, c.route, classifyPortError(errSocket), classifyPortError(errLocal))
		}
		if a, b := canonicalResult(t, gotSocket), canonicalResult(t, gotLocal); a != b {
			t.Errorf("#%d %s: results differ\nsocket %s\nlocal  %s", i, c.route, a, b)
		}
	}
	// the cases are not all failures: the shared setup must serve real answers on both paths
	if _, err := socketHub.socket.Snapshot(ctx, socketHub.key); err != nil {
		t.Fatal(err)
	}
	if orders, err := localHub.local.PendingOrders(ctx, localHub.key); err != nil || len(orders) != 1 {
		t.Fatalf("the create case did not land: %v %v", orders, err)
	}
}

// The deep copy matches the JSON view of a wire value (what a socket delivers) and shares no memory with it.
func TestHubClonerMatchesJSONViewAndDetaches(t *testing.T) {
	cmd := pendingCreate("clone", "a")
	cmd.Create.Protections = []ledger.PositionProtection{{Kind: ledger.StopLossProtection, Level: intentPrice("80")}}
	receipt := account.PolicyReceipt{Accepted: true, PlanID: "p", Versions: map[ledger.StrategyID]uint64{"a": 3}, SendError: errors.New("not on the wire")}
	raw := hubpkg.HubAccountCmd[json.RawMessage]{Account: ledger.AccountKey{VenueSessionIdentity: "s", Account: "a", SettlementDomain: "USDT"}, Command: json.RawMessage(`{"k":1}`)}

	cloneCmd := hubpkg.HubCloner[account.PendingCommand]()(cmd)
	if !reflect.DeepEqual(cloneCmd, cmd) {
		t.Fatalf("clone differs: %+v vs %+v", cloneCmd, cmd)
	}
	cloneCmd.Create.Protections[0].Level = intentPrice("1")
	cloneCmd.Create.Instrument = "ZZZ"
	if cmd.Create.Protections[0].Level.String() != "80" || cmd.Create.Instrument == "ZZZ" {
		t.Fatal("clone shares memory with the original")
	}

	cloned := hubpkg.HubCloner[account.PolicyReceipt]()(receipt)
	if cloned.SendError != nil || cloned.PlanID != "p" || cloned.Versions["a"] != 3 {
		t.Fatalf("unexported/json:- field survived or data lost: %+v", cloned)
	}
	cloned.Versions["a"] = 9
	if receipt.Versions["a"] != 3 {
		t.Fatal("map shared")
	}

	cloneRaw := hubpkg.HubCloner[hubpkg.HubAccountCmd[json.RawMessage]]()(raw)
	cloneRaw.Command[2] = '9'
	if string(raw.Command) != `{"k":1}` {
		t.Fatal("raw message shared")
	}

	type withAny struct {
		Values map[string]any
		List   []any `json:",omitempty"`
		At     time.Time
	}
	in := withAny{Values: map[string]any{"i": int64(7), "nested": map[string]any{"x": []int{1, 2}}}, At: time.Unix(5, 0)}
	out := hubpkg.HubCloner[withAny]()(in)
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("any values not preserved: %+v vs %+v", out, in)
	}
	out.Values["nested"].(map[string]any)["x"].([]int)[0] = 99
	if in.Values["nested"].(map[string]any)["x"].([]int)[0] != 1 {
		t.Fatal("interface payload shared")
	}
}

// Wire discipline of the socket: POST only, known routes only, 4 MiB cap, no unknown fields, no trailing data.
func TestHubServerRejectsMalformedRequests(t *testing.T) {
	hub, err := hubpkg.NewHub(func(context.Context, hubpkg.HubAccountRegistration) (hubpkg.HubAccountBinding, error) {
		t.Fatal("malformed request must not initialize an account")
		return hubpkg.HubAccountBinding{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	path := hubTestSocket(t)
	server, err := hubpkg.ListenHubUnix(path, hub)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", path)
	}}}
	do := func(method, route string, body []byte) int {
		req, _ := http.NewRequest(method, "http://hub/v1/"+route, bytes.NewReader(body))
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}
	for _, tc := range []struct {
		name, method, route, body string
		want                      int
	}{
		{"get", http.MethodGet, "snapshot", `{}`, http.StatusMethodNotAllowed},
		{"unknown route", http.MethodPost, "nope", `{}`, http.StatusNotFound},
		{"unknown field", http.MethodPost, "snapshot", `{"Account":{},"Extra":1}`, http.StatusBadRequest},
		{"trailing data", http.MethodPost, "snapshot", `{} {}`, http.StatusBadRequest},
		{"empty body", http.MethodPost, "snapshot", ``, http.StatusBadRequest},
		{"oversize", http.MethodPost, "snapshot", `{"Account":{"Session":"` + strings.Repeat("a", hubpkg.HubMaxRequestBytes) + `"}}`, http.StatusBadRequest},
		{"unregistered account is generic", http.MethodPost, "snapshot", `{}`, http.StatusConflict},
	} {
		if got := do(tc.method, tc.route, []byte(tc.body)); got != tc.want {
			t.Errorf("%s: status %d, want %d", tc.name, got, tc.want)
		}
	}
}

// A client that cancels its request (a restarting robot cancels its in-flight reads) is not an owner failure:
// the error observer is not told, so "owner refusals" cannot be inflated by a departure. A real failure still is.
func TestErrorObserverIgnoresCallerCancellation(t *testing.T) {
	core := &hubpkg.HubCore{}
	var seen []string
	core.SetErrorObserver(func(path string, err error) { seen = append(seen, path+": "+err.Error()) })
	// a read that is cancelled while in flight returns the cancellation of the request's own context
	slow := hubpkg.NewHubRoute("slow-read", func(ctx context.Context, _ *hubpkg.Hub, _ hubpkg.HubNone) (hubpkg.HubNone, error) {
		<-ctx.Done()
		return hubpkg.HubNone{}, fmt.Errorf("read: %w", ctx.Err())
	})
	ctx, cancel := context.WithCancel(context.Background())
	go cancel()
	if _, ok := slow.Execute(ctx, core, hubpkg.HubNone{}); ok {
		t.Fatal("a cancelled request succeeded")
	}
	if len(seen) != 0 {
		t.Fatalf("a caller's cancellation was reported as an owner failure: %v", seen)
	}
	failing := hubpkg.NewHubRoute("failing", func(context.Context, *hubpkg.Hub, hubpkg.HubNone) (hubpkg.HubNone, error) {
		return hubpkg.HubNone{}, errors.New("boom")
	})
	if _, ok := failing.Execute(context.Background(), core, hubpkg.HubNone{}); ok || len(seen) != 1 {
		t.Fatalf("a real failure must still be observed: %v", seen)
	}
	// a deadline of the owner's own work under a live request context is a failure, not a departure
	timeout := hubpkg.NewHubRoute("timeout", func(context.Context, *hubpkg.Hub, hubpkg.HubNone) (hubpkg.HubNone, error) {
		return hubpkg.HubNone{}, context.DeadlineExceeded
	})
	if timeout.Execute(context.Background(), core, hubpkg.HubNone{}); len(seen) != 2 {
		t.Fatalf("an owner-side deadline must be observed: %v", seen)
	}
}
