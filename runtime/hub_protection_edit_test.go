package runtime

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	ords "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// editOwner is the robot's view of the Hub with controllable edit delivery and projection.
type editOwner struct {
	exacct.HubPort
	mu      sync.Mutex
	gate    chan struct{} // non-nil: an edit waits here before it reaches the owner
	creates chan struct{} // non-nil: an entry waits here
	fail    error         // non-nil: every edit fails with it

	refuse          func(exacct.PendingCommand) error // non-nil: the owner refuses what it returns an error for
	sent            atomic.Int64                      // edits offered
	holdDefinitions atomic.Bool
}

func (o *editOwner) set(gate chan struct{}, fail error) {
	o.mu.Lock()
	o.gate, o.fail = gate, fail
	o.mu.Unlock()
}

func (o *editOwner) ApplyPendingCommand(ctx context.Context, key ledger.AccountKey, c exacct.PendingCommand) (int64, error) {
	if c.Action == exacct.PendingCreate {
		o.mu.Lock()
		creates := o.creates
		o.mu.Unlock()
		if creates != nil {
			select {
			case <-creates:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		return o.HubPort.ApplyPendingCommand(ctx, key, c)
	}
	o.sent.Add(1)
	o.mu.Lock()
	gate := o.gate
	o.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	o.mu.Lock()
	fail := o.fail
	o.mu.Unlock()
	if fail != nil {
		return 0, fail
	}
	o.mu.Lock()
	refuse := o.refuse
	o.mu.Unlock()
	if refuse != nil {
		if err := refuse(c); err != nil {
			return 0, err
		}
	}
	return o.HubPort.ApplyPendingCommand(ctx, key, c)
}

// ApplyTimeSeriesExit waits at the same gate as edits.
func (o *editOwner) ApplyTimeSeriesExit(ctx context.Context, key ledger.AccountKey, c exacct.TimeSeriesExitCommand) ([]exacct.TimeSeriesExitResult, error) {
	o.mu.Lock()
	gate := o.gate
	o.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return o.HubPort.ApplyTimeSeriesExit(ctx, key, c)
}

// hold keeps everything sent from now on away from the owner until the returned release is called, so that all of
// it is built on the same revision of the lot.
func (o *editOwner) hold() (release func()) {
	gate := make(chan struct{})
	o.set(gate, nil)
	return func() {
		o.set(nil, nil)
		close(gate)
	}
}

func (o *editOwner) PendingOrders(ctx context.Context, key ledger.AccountKey) ([]ledger.PendingDefinition, error) {
	if o.holdDefinitions.Load() {
		return nil, exacct.ErrHubRequestFailed
	}
	return o.HubPort.PendingOrders(ctx, key)
}

type editRig struct {
	f       *hubTSFixture
	owner   *editOwner
	logs    *observer.ObservedLogs
	id      int64
	rejects struct {
		sync.Mutex
		codes []string
		stops []float64 // the stop the strategy sees when it is told
	}
}

// newEditRig holds one long order of 2 with a stop at 90 and a take-profit at 120, on a Hub reached over a socket.
func newEditRig(t *testing.T, sync bool, req *strat.EnterReq) *editRig {
	t.Helper()
	r := &editRig{}
	zc, logs := observer.New(zap.WarnLevel)
	r.logs = logs
	r.f = newHubTSFixtureFull(t, nil, zap.New(zc), func(b *biz.HubOrderBridgeConfig) {
		b.SyncSend = sync
		r.owner = &editOwner{HubPort: b.Client}
		b.Client = r.owner
	})
	r.f.rt.Orders.SetSoftwareEditListener(r.f.manager.EditOrder)
	r.f.rt.BizDeps().Strategies.AddRejectObserver(func(_ string, od *ormo.InOutOrder, code string, _ bool) {
		r.rejects.Lock()
		defer r.rejects.Unlock()
		r.rejects.codes = append(r.rejects.codes, code)
		if sl := od.GetStopLoss(); sl != nil {
			r.rejects.stops = append(r.rejects.stops, sl.Price)
		}
	})
	if req == nil {
		req = &strat.EnterReq{Amount: 2, StopLoss: 90, TakeProfit: 120}
	}
	req.CommandID, req.Tag = "open", "r"
	od, err := r.f.manager.EnterOrder(&orm.Instrument{ID: 1, Symbol: "BTC"}, "ws", req)
	if err != nil || od == nil {
		t.Fatal(od, err)
	}
	r.id = od.ID
	r.flush(t)
	return r
}

func (r *editRig) flush(t *testing.T) {
	t.Helper()
	if !r.f.manager.FlushSends(30 * time.Second) {
		t.Fatal("commands stay unsent")
	}
}

// order is the view a strategy holds after everything sent was answered.
func (r *editRig) order(t *testing.T) *ormo.InOutOrder {
	t.Helper()
	r.flush(t)
	if err := r.f.manager.Poll(false); err != nil {
		t.Fatal(err)
	}
	rows, lock := r.f.rt.Orders.GetOpenODs("default")
	lock.Lock()
	defer lock.Unlock()
	if rows[r.id] == nil {
		t.Fatal("the order is gone")
	}
	return rows[r.id]
}

// check asserts the levels at the account and in the strategy's view.
func (r *editRig) check(t *testing.T, stop, profit float64) {
	t.Helper()
	od := r.order(t)
	d := hubPendingOf(t, r.f, od)
	for _, c := range []struct {
		kind ledger.ProtectionKind
		view *ormo.TriggerState
		want float64
	}{{ledger.StopLossProtection, od.GetStopLoss(), stop}, {ledger.TakeProfitProtection, od.GetTakeProfit(), profit}} {
		if got := hubSpec(d, c.kind).Level; !got.Equal(dnum.NewFromFloat(c.want)) {
			t.Errorf("account %s = %s, want %v", c.kind, got, c.want)
		}
		if c.view == nil || c.view.ExitTrigger == nil || c.view.Price != c.want {
			t.Errorf("view %s = %+v, want %v", c.kind, c.view, c.want)
		}
	}
	if err := r.f.manager.LastError(); err != nil {
		t.Error(err)
	}
}

func (r *editRig) rejected() []string {
	r.rejects.Lock()
	defer r.rejects.Unlock()
	return append([]string(nil), r.rejects.codes...)
}

func setStop(t *testing.T, od *ormo.InOutOrder, price float64) {
	t.Helper()
	if err := od.SetStopLoss(&ormo.ExitTrigger{Price: price}); err != nil {
		t.Fatal(err)
	}
}

func setProfit(t *testing.T, od *ormo.InOutOrder, price float64) {
	t.Helper()
	if err := od.SetTakeProfit(&ormo.ExitTrigger{Price: price}); err != nil {
		t.Fatal(err)
	}
}

// Two protection edits of one order on one bar both reach the account, in either order.
func TestHubTwoProtectionEditsOnOneBar(t *testing.T) {
	for _, stopFirst := range []bool{true, false} {
		for _, sync := range []bool{false, true} {
			r := newEditRig(t, sync, nil)
			od := r.order(t)
			release := func() {}
			if !sync {
				release = r.owner.hold()
			}
			if stopFirst {
				setStop(t, od, 95)
				setProfit(t, od, 110)
			} else {
				setProfit(t, od, 110)
				setStop(t, od, 95)
			}
			release()
			r.check(t, 95, 110)
			if got := r.rejected(); len(got) != 0 {
				t.Fatal("rejections", stopFirst, sync, got)
			}
		}
	}
}

// Three and more edits of one bar, the last value of each field winning, on several bars.
func TestHubManyProtectionEditsPerBar(t *testing.T) {
	r := newEditRig(t, false, nil)
	for bar := range 10 {
		od := r.order(t)
		setStop(t, od, 91+float64(bar)/10)
		setProfit(t, od, 119-float64(bar))
		setStop(t, od, 92+float64(bar)/10)
		if bar == 9 {
			if err := od.SetTrailingStop(1, 0); err != nil {
				t.Fatal(err)
			}
		}
	}
	r.check(t, 92.9, 110)
	d := hubPendingOf(t, r.f, r.order(t))
	if got := hubSpec(d, ledger.TrailingProtection).TrailingPercent; !got.Equal(dnum.NewFromInt(1)) {
		t.Fatal("trailing", got)
	}
	if got := r.rejected(); len(got) != 0 {
		t.Fatal(got)
	}
}

// An edit made while the previous one is still on its way to a slow Hub keeps the previous change.
func TestHubProtectionEditWhilePreviousInFlight(t *testing.T) {
	r := newEditRig(t, false, nil)
	od := r.order(t)
	gate := make(chan struct{})
	r.owner.set(gate, nil)
	before := r.owner.sent.Load()
	setStop(t, od, 95)
	waitFor(t, "the first edit on the wire", 30*time.Second, func() bool { return r.owner.sent.Load() > before })
	setProfit(t, od, 110)
	setStop(t, od, 96)
	r.owner.set(nil, nil)
	close(gate)
	r.check(t, 96, 110)
	if got := r.rejected(); len(got) != 0 {
		t.Fatal(got)
	}
}

// Edits made from an order callback run before the running projection folded the first of them: the second must not
// revert it.
func TestHubProtectionEditBeforeProjection(t *testing.T) {
	done := false
	var f *hubTSFixture
	f = newHubTSFixtureWithLogger(t, func(od *ormo.InOutOrder, isEnter bool) {
		if isEnter && !done {
			done = true
			od.BindState(f.rt.Orders)
			setStop(t, od, 95)
			setProfit(t, od, 110)
		}
	}, nil)
	f.rt.Orders.SetSoftwareEditListener(f.manager.EditOrder)
	od, err := f.manager.EnterOrder(&orm.Instrument{ID: 1, Symbol: "BTC"}, "ws", &strat.EnterReq{CommandID: "open", Amount: 1, OrderType: core.OrderTypeLimit, Limit: 90, StopLoss: 80, TakeProfit: 120})
	if err != nil || od == nil {
		t.Fatal(od, err)
	}
	hubTSObserve(t, f, 89)
	got := hubTSOrder(t, f, od.ID)
	if !done {
		t.Fatal("the fill callback did not run")
	}
	d := hubPendingOf(t, f, got)
	if !hubSpec(d, ledger.StopLossProtection).Level.Equal(dnum.NewFromInt(95)) || !hubSpec(d, ledger.TakeProfitProtection).Level.Equal(dnum.NewFromInt(110)) {
		t.Fatal(d.Specs)
	}
}

// An edit of an order whose entry is still on its way to the Hub follows the entry.
func TestHubProtectionEditWhileEntryInFlight(t *testing.T) {
	r := newEditRig(t, false, nil)
	gate := make(chan struct{})
	r.owner.mu.Lock()
	r.owner.creates = gate
	r.owner.mu.Unlock()
	od, err := r.f.manager.EnterOrder(&orm.Instrument{ID: 1, Symbol: "BTC"}, "ws", &strat.EnterReq{CommandID: "second", Tag: "r", Amount: 1, OrderType: core.OrderTypeLimit, Limit: 90, StopLoss: 80, TakeProfit: 130})
	if err != nil || od == nil {
		t.Fatal(od, err)
	}
	od.BindState(r.f.rt.Orders)
	setStop(t, od, 85)
	setProfit(t, od, 110)
	close(gate)
	r.id = od.ID
	r.check(t, 85, 110)
	if got := r.rejected(); len(got) != 0 {
		t.Fatal(got)
	}
}

// A partial exit moves the lot's revision: a stop edit of the same bar is rebuilt on it.
func TestHubProtectionEditAfterPartialExit(t *testing.T) {
	r := newEditRig(t, false, nil)
	od := r.order(t)
	release := r.owner.hold()
	if _, err := r.f.manager.ExitOrder(od, &strat.ExitReq{CommandID: "cut", Tag: "cut", ExitRate: 0.5}); err != nil {
		t.Fatal(err)
	}
	setStop(t, od, 95)
	release()
	r.check(t, 95, 120)
	if got := r.rejected(); len(got) != 0 {
		t.Fatal(got)
	}
}

// An entry price amendment and a protection edit of one bar share the lot's revision: both apply.
func TestHubLimitAndProtectionEditOnOneBar(t *testing.T) {
	r := newEditRig(t, false, &strat.EnterReq{Amount: 1, OrderType: core.OrderTypeLimit, Limit: 90, StopLoss: 80})
	od := r.order(t)
	release := r.owner.hold()
	if err := od.SetEnterLimit(95); err != nil {
		t.Fatal(err)
	}
	setStop(t, od, 85)
	release()
	od = r.order(t)
	d := hubPendingOf(t, r.f, od)
	if !d.Order.Entry.Conditions.Limit.Equal(dnum.NewFromInt(95)) || !hubSpec(d, ledger.StopLossProtection).Level.Equal(dnum.NewFromInt(85)) {
		t.Fatal(d.Order.Entry.Conditions.Limit, d.Specs)
	}
	if od.Enter.Price != 95 || od.GetStopLoss().Price != 85 {
		t.Fatal("view", od.Enter.Price, od.GetStopLoss())
	}
}

// A change the Hub never takes is reported once, logged as an error, and the strategy's view shows the old level.
func TestHubProtectionEditFailureIsReported(t *testing.T) {
	for name, c := range map[string]struct {
		fail        error
		definitions bool
	}{
		"typed refusal":   {fail: ledger.Rejected(ledger.RejectLimitOffTick, "refused")},
		"generic failure": {fail: exacct.ErrHubOperationFailed},
		"unreachable":     {fail: exacct.ErrHubRequestFailed, definitions: true},
	} {
		t.Run(name, func(t *testing.T) {
			r := newEditRig(t, false, nil)
			od := r.order(t)
			r.owner.set(nil, c.fail)
			r.owner.holdDefinitions.Store(c.definitions)
			setStop(t, od, 95)
			waitFor(t, "the rejection", 60*time.Second, func() bool { r.order(t); return len(r.rejected()) > 0 })
			r.owner.holdDefinitions.Store(false)
			r.check(t, 90, 120)
			if got := r.rejected(); len(got) != 1 || got[0] != exacct.RejectProtectionNotApplied {
				t.Fatal(got)
			}
			if r.rejects.stops[0] != 90 {
				t.Fatal("the strategy was told before its view was rolled back", r.rejects.stops)
			}
			entries := r.logs.FilterMessage("hub: an order edit was NOT applied; the change is not in force at the account").All()
			if len(entries) != 1 || entries[0].Level != zap.ErrorLevel {
				t.Fatal(entries)
			}
			if m := entries[0].ContextMap(); m["order_id"] != r.id || m["not_in_force"] != "stop_loss=95" {
				t.Fatal(m)
			}
		})
	}
}

// Edits frozen in the journal and not yet taken survive a restart, with the latest value of every field.
func TestHubPendingProtectionEditsSurviveRestart(t *testing.T) {
	r := newEditRig(t, false, nil)
	od := r.order(t)
	gate := make(chan struct{})
	r.owner.set(gate, nil)
	setStop(t, od, 95)
	waitFor(t, "the first edit on the wire", 30*time.Second, func() bool { return r.owner.sent.Load() > 0 })
	setProfit(t, od, 110)
	if err := r.f.manager.CleanUp(); err != nil {
		t.Fatal(err)
	}
	r.owner.set(nil, nil)
	manager, err := ords.NewTSOrderMgr(r.f.rt.BizDeps(), r.f.bridge, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { manager.CleanUp() })
	r.f.manager = manager
	r.f.rt.Trading.SetOrderManager("default", manager)
	r.check(t, 95, 110)
}

// Edits from a strategy goroutine while the sender and the poller run: nothing is lost (run with -race).
func TestHubProtectionEditsConcurrentWithSender(t *testing.T) {
	r := newEditRig(t, false, nil)
	od := r.order(t)
	for i := range 40 {
		setStop(t, od, 90+float64(i)/10)
		setProfit(t, od, 130-float64(i)/10)
		if i%4 == 0 {
			od = r.order(t)
		}
	}
	r.check(t, 93.9, 126.1)
	if got := r.rejected(); len(got) != 0 {
		t.Fatal(got)
	}
}

// A later edit that cannot be applied leaves the earlier unsent stop to be applied, and only it is reported.
func TestHubBadLaterEditKeepsEarlierStop(t *testing.T) {
	refusal := ledger.Rejected(ledger.RejectLimitOffTick, "refused by the test")
	cases := map[string]struct {
		rate   float64
		refuse error
		want   string
	}{
		"fails the protection check": {rate: 1.5, want: "take_profit=111"},
		"hub refuses, typed":         {refuse: refusal, want: "take_profit=111"},
		"hub refuses, generic":       {refuse: exacct.ErrHubRequestFailed, want: "take_profit=111"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			r := newEditRig(t, false, nil)
			other, err := r.f.manager.EnterOrder(&orm.Instrument{ID: 1, Symbol: "BTC"}, "ws", &strat.EnterReq{CommandID: "b", Tag: "r", Amount: 1, OrderType: core.OrderTypeLimit, Limit: 90, StopLoss: 80})
			if err != nil {
				t.Fatal(err)
			}
			r.flush(t)
			od := r.order(t)
			other.BindState(r.f.rt.Orders)
			if c.refuse != nil {
				r.owner.mu.Lock()
				r.owner.refuse = func(cmd exacct.PendingCommand) error {
					for _, s := range cmd.Protections {
						if s.Kind == ledger.TakeProfitProtection && s.Level.InexactFloat64() == 111 {
							return c.refuse
						}
					}
					return nil
				}
				r.owner.mu.Unlock()
			}
			release := r.owner.hold()
			sent := r.owner.sent.Load()
			setStop(t, other, 81) // keeps the sender busy, so the stop below stays unsent
			waitFor(t, "the other edit on the wire", 30*time.Second, func() bool { return r.owner.sent.Load() > sent })
			setStop(t, od, 95)
			if err := od.SetTakeProfit(&ormo.ExitTrigger{Price: 111, Rate: c.rate}); err != nil {
				t.Fatal(err)
			}
			release()
			waitFor(t, "everything settled", 60*time.Second, func() bool {
				r.order(t)
				return len(r.rejected()) > 0 && r.f.manager.FlushSends(time.Millisecond)
			})
			d := hubPendingOf(t, r.f, r.order(t))
			if stop := hubSpec(d, ledger.StopLossProtection).Level.InexactFloat64(); stop != 95 {
				t.Fatalf("account stop_loss = %g, want 95", stop)
			}
			if tp := hubSpec(d, ledger.TakeProfitProtection).Level.InexactFloat64(); tp == 111 {
				t.Fatal("the refused take-profit is in force")
			}
			if got := r.rejected(); len(got) != 1 || got[0] != exacct.RejectProtectionNotApplied {
				t.Fatalf("rejections = %v", got)
			}
			logs := r.logs.FilterField(zap.String("not_in_force", c.want)).Len()
			if logs != 1 {
				t.Fatalf("not_in_force %q logged %d times: %v", c.want, logs, r.logs.FilterMessageSnippet("NOT applied").All())
			}
		})
	}
}
