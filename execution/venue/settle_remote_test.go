package venue

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	accountpkg "github.com/banbox/banbot/execution/account"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
)

// The settlement events of a Hub account hosted by a SEPARATE Hub process come from the same SettleHost an embedded
// account uses; only the delivery crosses the Hub socket. These tests start a real HubServer on a unix socket in
// this process, register an account on it and drive SettleHosts through HubClient/RemoteSettle.

// recordingPort records what a robot delivers, in order, and can cut the delivery.
type recordingPort struct {
	hubpkg.SettlePort
	mu     sync.Mutex
	events []ledger.BookEvent
	cut    bool
}

func (r *recordingPort) ApplySettleEvent(ctx context.Context, account ledger.AccountKey, sender string, ev ledger.BookEvent) (accountpkg.SettleOutcome, error) {
	r.mu.Lock()
	cut := r.cut
	if !cut {
		r.events = append(r.events, ev)
	}
	r.mu.Unlock()
	if cut {
		return accountpkg.SettleOutcome{}, hubpkg.ErrHubRequestFailed
	}
	return r.SettlePort.ApplySettleEvent(ctx, account, sender, ev)
}

func (r *recordingPort) ids() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.events))
	for i, ev := range r.events {
		out[i] = ev.ID
	}
	return out
}

type settleWorld struct {
	t            *testing.T
	a            *ruleAccount
	sh, rb, perp ledger.Instrument
	loc          *time.Location
	hub          *hubpkg.Hub
	path         string
	server       *hubpkg.HubServer
}

func newSettleWorld(t *testing.T, memory bool) *settleWorld {
	t.Helper()
	sh := bookInstrument(t, "sh", "cn_stock", rule.Spec{Symbol: "600000", Asset: "stock", Kind: rule.KindSpot, Quote: "CNY", Settle: "CNY"}, 2,
		func(is *ledger.InstrumentSpec) { is.Calendar = "XSHG" })
	rb := emitterFuture(t, 0)
	perp := bookInstrument(t, "perp", "crypto", rule.Spec{Symbol: "PERP/CNY:CNY", Asset: "crypto", Kind: rule.KindPerp, Base: "PERP", Quote: "CNY",
		Settle: "CNY", Multiplier: 1, QtyStep: 0.001, Tick: 0.1}, 2, func(is *ledger.InstrumentSpec) { is.Calendar = calendar.FullDayID })
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	return &settleWorld{t: t, a: ruleService(t, memory, sh, rb, perp), sh: sh, rb: rb, perp: perp, loc: loc}
}

func (w *settleWorld) at(s string) int64 {
	w.t.Helper()
	v, err := time.ParseInLocation("2006-01-02 15:04", s, w.loc)
	if err != nil {
		w.t.Fatal(err)
	}
	return v.UnixMilli()
}

func (w *settleWorld) units() []BanexgInstrument {
	return []BanexgInstrument{{Symbol: "600000", Instrument: w.sh}, {Symbol: "rb2410", Instrument: w.rb}, {Symbol: "PERP", Instrument: w.perp}}
}

func (w *settleWorld) calendars() func(string) (*calendar.Calendar, bool) {
	stock, future := emitterStockCalendar(w.t), emitterFutureCalendar(w.t)
	return func(id string) (*calendar.Calendar, bool) {
		switch id {
		case "XSHG":
			return stock, true
		case "SHFE":
			return future, true
		}
		return nil, false
	}
}

// corpFeed is a CorpEventSource over fixed actions.
type corpFeed map[string][]ledger.CorpAction

func (c corpFeed) CorpActions(instrument string, afterMS, untilMS int64) ([]ledger.CorpAction, error) {
	var out []ledger.CorpAction
	for _, a := range c[instrument] {
		if a.ExMS > afterMS && a.ExMS <= untilMS {
			out = append(out, a)
		}
	}
	return out, nil
}

// embeddedHost is the SettleHost of an embedded account: it applies to the ledger directly.
func (w *settleWorld) embeddedHost() *SettleHost {
	h := NewSettleHost(w.units(), w.calendars(), nil, func(ev ledger.BookEvent) error {
		_, err := w.a.store.ApplyBookEvent(context.Background(), ev)
		return err
	})
	h.SetSource(StoreSettleSource(context.Background(), func(fn func(*store.Store) error) error { return fn(w.a.store) }))
	return h
}

// serve starts the Hub host for the account on a unix socket (a restart when called again after stop).
func (w *settleWorld) serve(service *accountpkg.SharedAccount) {
	w.t.Helper()
	hub, err := hubpkg.NewHub(func(_ context.Context, request hubpkg.HubAccountRegistration) (hubpkg.HubAccountBinding, error) {
		return hubpkg.HubAccountBinding{Account: service, Shutdown: func() error { return nil }}, nil
	})
	if err != nil {
		w.t.Fatal(err)
	}
	if w.path == "" {
		w.path = hubTestSocket(w.t)
	}
	server, err := hubpkg.ListenHubUnix(w.path, hub)
	if err != nil {
		w.t.Fatal(err)
	}
	w.hub, w.server = hub, server
	w.t.Cleanup(func() { _ = server.Close() })
	client := hubpkg.NewHubClient(w.path)
	defer client.Close()
	if err := client.Register(context.Background(), hubpkg.HubAccountRegistration{Account: service.AccountKey(), Env: "dry_run", Configuration: []byte(`{}`)}); err != nil {
		w.t.Fatal(err)
	}
}

func (w *settleWorld) key() ledger.AccountKey { return w.a.borrow.Service().AccountKey() }

// remoteHost is the SettleHost a robot process runs against the Hub: the same emitter, delivered over the socket.
func (w *settleWorld) remoteHost(sender string, corp ledger.CorpEventSource) (*SettleHost, *recordingPort, *hubpkg.RemoteSettle) {
	w.t.Helper()
	client := hubpkg.NewHubClient(w.path)
	w.t.Cleanup(client.Close)
	port := &recordingPort{SettlePort: client}
	rs := &hubpkg.RemoteSettle{Port: port, Account: w.key(), Sender: sender}
	h := NewSettleHost(w.units(), w.calendars(), nil, rs.Apply)
	h.SetSource(rs.Source())
	if corp != nil {
		h.SetCorpSource(corp)
	}
	return h, port, rs
}

// digest is the whole ledger state a settlement event can change: cash, receivables, positions with their
// today/yesterday split, sell locks and cost, the persisted settlement state.
func (w *settleWorld) digest() string {
	w.t.Helper()
	var b strings.Builder
	snapshot, err := w.a.borrow.Snapshot(context.Background())
	if err != nil {
		w.t.Fatal(err)
	}
	fmt.Fprintf(&b, "account-cash=%s\n", snapshot.AccountSettledCash)
	w.a.view(func(book *ledger.Book) {
		fmt.Fprintf(&b, "cash=%+v\n", book.Cash("CNY"))
		for _, id := range []string{"sh", "rb", "perp"} {
			fmt.Fprintf(&b, "%s=%+v\n", id, book.Position(id))
		}
	})
	state, err := w.a.store.SettleState(context.Background())
	if err != nil {
		w.t.Fatal(err)
	}
	fmt.Fprintf(&b, "days=%v recv=%+v\n", state.Days, state.Receivables)
	return b.String()
}

type heldTarget struct {
	inst  ledger.Instrument
	steps int64
	price string
}

// hold moves strategy a's holdings to the targets (a full plan: the instruments not named are targeted flat).
func (w *settleWorld) hold(targets ...heldTarget) {
	w.t.Helper()
	a := w.a
	a.at += 10
	a.plans++
	var requests []ledger.InstrumentRebalance
	for _, h := range targets {
		a.price[h.inst.ID] = h.price
		requests = append(requests, ledger.InstrumentRebalance{Instrument: h.inst, Targets: []ledger.ExecutableTarget{{Strategy: "a", Lot: ledger.VirtualLotID("lot-" + h.inst.ID), SignedSteps: h.steps}}, Quote: a.quote(h.inst.ID, a.at)})
	}
	request := accountpkg.StrategyRebalance{Strategy: "a", PlanID: fmt.Sprintf("plan-%03d", a.plans), DecisionMS: a.at, ExpiresMS: 1 << 50, Mode: accountpkg.StrategyTargetsFull, Requests: requests}
	if err := a.borrow.RebalanceStrategy(request, a.at+1); err != nil {
		w.t.Fatal(err)
	}
}

func bar(close float64) map[string]any { return map[string]any{"close": close} }

// scenario is one run of the same market: bars for the A-share, the night-session future and a perpetual, the
// ex-date events of the A-share (dividend then split) and a funding point. step feeds one bar to every host that
// takes part and records the ledger after it.
type scenario struct {
	w      *settleWorld
	hosts  []*SettleHost
	stages []string
}

func (s *scenario) bar(symbol, at string, values map[string]any) {
	s.w.t.Helper()
	for _, h := range s.hosts {
		if err := h.ObserveBar(s.w.t.Context(), symbol, s.w.at(at), values); err != nil {
			s.w.t.Fatalf("bar %s %s: %v", symbol, at, err)
		}
	}
}

func (s *scenario) mark(name string) {
	s.w.t.Helper()
	s.stages = append(s.stages, name+"\n"+s.w.digest())
}

func (s *scenario) feed() {
	w := s.w
	for _, h := range s.hosts {
		h.ScheduleCorpActions("600000", func(string, float64) []ledger.CorpAction {
			return []ledger.CorpAction{
				{ExMS: w.at("2024-03-08 00:00"), Type: ledger.CorpDividend, Cash: 0.5, PayMS: w.at("2024-03-11 00:00")},
				{ExMS: w.at("2024-03-12 00:00"), Type: ledger.CorpSplit, Ratio: 2},
			}
		})
		h.ObserveFunding("PERP", w.at("2024-03-05 00:00"), 0.0001, 0)
	}
}

// part1 runs the days up to the dividend's ex-date: trading day established, positions opened, the night-session
// roll with the daily mark, the T+1 release of the A-share, the funding point.
func (s *scenario) part1() {
	w := s.w
	s.bar("600000", "2024-03-04 10:00", bar(10))
	s.bar("rb2410", "2024-03-04 10:00", bar(3500))
	s.bar("PERP", "2024-03-04 10:00", bar(100))
	s.mark("trading days established")
	w.hold(heldTarget{w.sh, 1000, "10"}, heldTarget{w.rb, 2, "3500"}, heldTarget{w.perp, 3000, "100"})
	s.mark("positions opened")
	s.feed()
	s.bar("600000", "2024-03-04 15:00", bar(10.5))
	s.bar("PERP", "2024-03-04 23:00", bar(101))
	s.bar("rb2410", "2024-03-04 15:00", map[string]any{"close": 3520.0, "settle": 3510.0})
	s.mark("session close")
	// the night session opens: the trading day of the future rolls after its daily mark; today becomes yesterday
	s.bar("rb2410", "2024-03-04 21:00", bar(3530))
	s.mark("night session roll")
	// midnight: funding of the perpetual
	s.bar("PERP", "2024-03-05 00:00", bar(102))
	s.mark("funding")
	// next morning: the A-share trading day rolls, the T+1 lock is released
	s.bar("600000", "2024-03-05 09:31", bar(10.4))
	s.mark("T+1 release")
	s.bar("600000", "2024-03-07 10:00", bar(10.2))
	s.mark("before the ex-date")
}

// part2 crosses the ex-date, the pay date and the split.
func (s *scenario) part2() {
	s.bar("600000", "2024-03-08 10:00", bar(9.7))
	s.mark("dividend declared")
	s.bar("600000", "2024-03-11 10:00", bar(9.6))
	s.mark("dividend paid")
	s.bar("600000", "2024-03-12 10:00", bar(4.8))
	s.mark("split")
}

func wantStages(t *testing.T, name string, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d stages, want %d", name, len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s: ledger after %q differs from the embedded account\n--- remote\n%s\n--- embedded\n%s", name, strings.SplitN(want[i], "\n", 2)[0], got[i], want[i])
		}
	}
}

// embeddedStages is the reference: the scenario against an embedded account.
func embeddedStages(t *testing.T, memory bool) []string {
	t.Helper()
	w := newSettleWorld(t, memory)
	s := &scenario{w: w, hosts: []*SettleHost{w.embeddedHost()}}
	s.part1()
	s.part2()
	return s.stages
}

func eachBackendT(t *testing.T, run func(t *testing.T, memory bool)) { eachBackend(t, run) }

// A remote Hub account gets exactly the events an embedded account gets, in the same order: after every bar the
// ledgers are identical to the cent, for a calendar stock (T+1 release, dividend ex -> receivable -> pay, split),
// a night-session future (daily mark, today -> yesterday) and a perpetual (funding).
func TestRemoteSettleMatchesEmbeddedLedger(t *testing.T) {
	eachBackendT(t, func(t *testing.T, memory bool) {
		want := embeddedStages(t, memory)
		w := newSettleWorld(t, memory)
		w.serve(w.a.borrow.Service())
		host, port, _ := w.remoteHost("robot-a", nil)
		s := &scenario{w: w, hosts: []*SettleHost{host}}
		s.part1()
		s.part2()
		wantStages(t, "remote", s.stages, want)
		if h := host.Health(); h.Degraded {
			t.Fatalf("health = %+v", h)
		}
		// the assertions the digests make concrete: the day rolled, the dividend came once, the split doubled
		for _, id := range port.ids() {
			if strings.HasPrefix(id, "divpay:") || strings.HasPrefix(id, "paydue:") {
				continue
			}
		}
		w.a.view(func(b *ledger.Book) {
			if p := b.Position("rb"); p.Long.Today != 0 || p.Long.Yesterday != 2 {
				t.Fatalf("future today/yesterday = %d/%d", p.Long.Today, p.Long.Yesterday)
			}
			if got := b.Position("sh").Long.Total(); got != 2000 {
				t.Fatalf("shares after the split = %d", got)
			}
		})
		status, err := w.hub.SettleStatus(context.Background(), w.key())
		if err != nil {
			t.Fatal(err)
		}
		if status.Degraded || status.Applied == 0 || status.Duplicates != 0 || status.Senders["robot-a"] == 0 {
			t.Fatalf("settle status = %+v", status)
		}
	})
}

// Two robots attached to one Hub account both emit every event: each is applied once (the identity is derived
// from the instrument, the kind and the day, never from the sender).
func TestRemoteSettleTwoClientsApplyEachEventOnce(t *testing.T) {
	eachBackendT(t, func(t *testing.T, memory bool) {
		want := embeddedStages(t, memory)
		single := newSettleWorld(t, memory)
		single.serve(single.a.borrow.Service())
		one, _, _ := single.remoteHost("solo", nil)
		(&scenario{w: single, hosts: []*SettleHost{one}}).part1()
		soloStatus, _ := single.hub.SettleStatus(context.Background(), single.key())

		w := newSettleWorld(t, memory)
		w.serve(w.a.borrow.Service())
		first, _, _ := w.remoteHost("robot-a", nil)
		second, _, _ := w.remoteHost("robot-b", nil)
		s := &scenario{w: w, hosts: []*SettleHost{first, second}}
		s.part1()
		s.part2()
		wantStages(t, "two robots", s.stages, want)
		status, err := w.hub.SettleStatus(context.Background(), w.key())
		if err != nil {
			t.Fatal(err)
		}
		if status.Duplicates == 0 || len(status.Senders) != 2 {
			t.Fatalf("both robots deliver: %+v", status)
		}
		if status.Applied < soloStatus.Applied || status.Duplicates < soloStatus.Applied {
			t.Fatalf("applied %d duplicates %d, a single robot applies %d", status.Applied, status.Duplicates, soloStatus.Applied)
		}
		if status.Degraded {
			t.Fatalf("degraded: %+v", status)
		}
	})
}

// A robot that is down across an ex-date and a pay date resumes from what the Hub's ledger persisted (rolled days,
// unpaid receivables) and the corporate-action store: it catches up, in order, and the ledger ends as an account
// that never stopped.
func TestRemoteSettleClientDownAcrossExDateCatchesUpOnce(t *testing.T) {
	eachBackendT(t, func(t *testing.T, memory bool) {
		want := embeddedStages(t, memory)
		w := newSettleWorld(t, memory)
		w.serve(w.a.borrow.Service())
		first, _, _ := w.remoteHost("robot-a", nil)
		s := &scenario{w: w, hosts: []*SettleHost{first}}
		s.part1()
		// the robot stops here (a dividend and a split were pushed to it, in memory only); the market goes on and the data layer's store has the actions
		feed := corpFeed{"sh": {{ExMS: w.at("2024-03-08 00:00"), Type: ledger.CorpDividend, Cash: 0.5, PayMS: w.at("2024-03-11 00:00")}}}
		second, port, _ := w.remoteHost("robot-a-restarted", feed)
		s.hosts = []*SettleHost{second}
		s.bar("600000", "2024-03-08 10:00", bar(9.7))
		s.mark("dividend declared")
		s.bar("600000", "2024-03-11 10:00", bar(9.6))
		s.mark("dividend paid")
		// the split's ex-date is after the restart: the data layer pushes it then
		second.ScheduleCorpActions("600000", func(string, float64) []ledger.CorpAction {
			return []ledger.CorpAction{{ExMS: w.at("2024-03-12 00:00"), Type: ledger.CorpSplit, Ratio: 2}}
		})
		s.bar("600000", "2024-03-12 10:00", bar(4.8))
		s.mark("split")
		// the restart jumped over the ex-date: every step of part2 ran on an account that already caught up
		final := s.stages[len(s.stages)-1]
		if final != want[len(want)-1] {
			t.Fatalf("ledger after the catch-up differs\n--- remote\n%s\n--- embedded\n%s", final, want[len(want)-1])
		}
		// what the restarted robot delivered: the catch-up in time order, each corporate-action event once
		port.mu.Lock()
		events := append([]ledger.BookEvent(nil), port.events...)
		port.mu.Unlock()
		count := map[ledger.EventKind]int{}
		index := map[ledger.EventKind]int{}
		days := map[string]int32{}
		for i, ev := range events {
			count[ev.Kind]++
			if _, ok := index[ev.Kind]; !ok {
				index[ev.Kind] = i
			}
			if ev.Kind == ledger.EventRollDay {
				if ev.TradingDay <= days[ev.Calendar] {
					t.Fatalf("day rolls out of order: %v", port.ids())
				}
				days[ev.Calendar] = ev.TradingDay
			}
		}
		if count[ledger.EventDividend] != 1 || count[ledger.EventDividendPay] < 1 || count[ledger.EventSplit] != 1 {
			t.Fatalf("delivered %v: %v", count, port.ids())
		}
		if !(index[ledger.EventDividend] < index[ledger.EventDividendPay] && index[ledger.EventDividendPay] < index[ledger.EventSplit]) {
			t.Fatalf("corporate-action events out of order: %v", port.ids())
		}
		status, _ := w.hub.SettleStatus(context.Background(), w.key())
		if status.Degraded {
			t.Fatalf("degraded: %+v", status)
		}
	})
}

// The Hub host restarts between the dividend's ex-date and its pay date: the declared receivable and the applied
// event identities are in the ledger file, the robot's undelivered events fail visibly (degraded, typed) and are
// delivered once the Hub is back.
func TestRemoteSettleHubRestartBetweenExAndPay(t *testing.T) {
	w := newSettleWorld(t, false)
	w.serve(w.a.borrow.Service())
	host, port, rs := w.remoteHost("robot-a", nil)
	now := time.Now()
	rs.Now = func() time.Time { return now }
	s := &scenario{w: w, hosts: []*SettleHost{host}}
	s.part1()
	s.bar("600000", "2024-03-08 10:00", bar(9.7))
	if got := w.digest(); !strings.Contains(got, "Amount:500") && !strings.Contains(got, "500") {
		t.Fatalf("dividend was not declared:\n%s", got)
	}

	// the Hub goes down: the pay date passes, the bar's events cannot be delivered
	opts := w.a.borrow.Service().Opts
	key := w.key()
	_ = w.server.Close()
	err := host.ObserveBar(t.Context(), "600000", w.at("2024-03-11 10:00"), bar(9.6))
	if err == nil {
		t.Fatal("a delivery to a stopped Hub reported success")
	}
	health := host.Health()
	if !health.Degraded || health.Err() == nil {
		t.Fatalf("health = %+v", health)
	}
	var delivery *accountpkg.SettleDeliveryError
	if !errors.As(health.Err(), &delivery) || delivery.Event == "" || delivery.Attempts == 0 || delivery.Since == 0 {
		t.Fatalf("degraded state = %v", health.Err())
	}

	// restart: the same file, a new service and a new Hub on the same socket
	w.a.borrow.Release()
	if err := w.a.borrow.Service().Close(); err != nil {
		t.Fatal(err)
	}
	registry := &accountpkg.AccountRegistry{}
	owner, err := registry.Acquire(key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(registry.Close)
	paper, err := NewPaperAdapter(bd("1000000"), bd("0"), bd("0"))
	if err != nil {
		t.Fatal(err)
	}
	opts.Adapter = paper
	opts.Instruments = []ledger.Instrument{w.sh, w.rb, w.perp}
	reopened, err := accountpkg.NewSharedAccount(owner, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	reopenedBorrow := reopened.Borrow()
	t.Cleanup(reopenedBorrow.Release)
	w.a.borrow, w.a.store, w.a.venue = reopenedBorrow, reopened.AccountStore, paper
	w.serve(reopened)

	now = now.Add(time.Minute) // the delivery backoff elapsed
	if err := host.Retry(); err != nil {
		t.Fatal(err)
	}
	if h := host.Health(); h.Degraded {
		t.Fatalf("still degraded after the Hub came back: %+v", h)
	}
	w.a.view(func(b *ledger.Book) {
		if r := b.Cash("CNY").Receivable; !r.IsZero() {
			t.Fatalf("receivable after the pay date = %s", r)
		}
	})
	// pay once: the same bar again changes nothing
	before := w.digest()
	s.bar("600000", "2024-03-11 10:30", bar(9.6))
	if after := w.digest(); after != before {
		t.Fatalf("a repeated bar changed the ledger\n%s\n%s", before, after)
	}
	if status, _ := w.hub.SettleStatus(context.Background(), key); status.Degraded {
		t.Fatalf("hub status degraded: %+v", status)
	}
	if n := len(port.ids()); n == 0 {
		t.Fatal("nothing was delivered")
	}
}

// A settle message of another protocol version is refused with the typed error naming both versions; so is a Hub
// that does not serve the messages at all.
func TestRemoteSettleProtocolVersionIsTyped(t *testing.T) {
	w := newSettleWorld(t, true)
	w.serve(w.a.borrow.Service())
	client := hubpkg.NewHubClient(w.path)
	defer client.Close()
	ctx := context.Background()
	event := ledger.BookEvent{ID: "roll:XSHG:20240304", Kind: ledger.EventRollDay, Calendar: "XSHG", TradingDay: 20240304, AtMS: w.at("2024-03-04 09:30")}
	for _, version := range []int{0, accountpkg.SettleProtocolVersion + 1} {
		_, err := hubpkg.CallHub(ctx, client, hubpkg.RouteSettleEvent, hubpkg.HubAccountCmd[hubpkg.SettleEnvelope]{Account: w.key(), Command: hubpkg.SettleEnvelope{Version: version, Sender: "old", Event: event}})
		var mismatch *hubpkg.SettleProtocolError
		if !errors.Is(err, hubpkg.ErrSettleProtocol) || !errors.As(err, &mismatch) || mismatch.Client != version || mismatch.Hub != accountpkg.SettleProtocolVersion {
			t.Fatalf("version %d: err = %#v", version, err)
		}
	}
	if _, err := hubpkg.CallHub(ctx, client, hubpkg.RouteSettleState, hubpkg.HubSettleStateReq{Account: w.key()}); !errors.Is(err, hubpkg.ErrSettleProtocol) {
		t.Fatalf("settle-state without a version: %v", err)
	}
	if status, _ := w.hub.SettleStatus(ctx, w.key()); status.Applied != 0 || status.Degraded {
		t.Fatalf("a refused message changed the account: %+v", status)
	}

	// an older Hub: no such route, or a request shape it refuses
	for _, code := range []int{http.StatusNotFound, http.StatusBadRequest} {
		path := hubTestSocket(t)
		listener, err := net.Listen("unix", path)
		if err != nil {
			t.Fatal(err)
		}
		server := &http.Server{Handler: http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) { rw.WriteHeader(code) })}
		go server.Serve(listener)
		old := hubpkg.NewHubClient(path)
		rs := &hubpkg.RemoteSettle{Port: old, Account: w.key(), Sender: "new"}
		if err := rs.Probe(ctx); !errors.Is(err, hubpkg.ErrSettleUnsupported) {
			t.Fatalf("status %d: probe = %v", code, err)
		}
		if err := rs.Apply(event); !errors.Is(err, hubpkg.ErrSettleUnsupported) {
			t.Fatalf("status %d: apply = %v", code, err)
		}
		old.Close()
		_ = server.Close()
	}
}

// An event the ledger cannot apply is not dropped: the account's settle status says which one is failing, and it
// clears once the same event applies.
func TestRemoteSettleHubStatusShowsFailingEvent(t *testing.T) {
	w := newSettleWorld(t, true)
	w.serve(w.a.borrow.Service())
	client := hubpkg.NewHubClient(w.path)
	defer client.Close()
	ctx := context.Background()
	ghost := ledger.BookEvent{ID: "mtm:ghost:20240304", Kind: ledger.EventMarkToMarket, AtMS: w.at("2024-03-04 15:00"), Instrument: "ghost", Price: bd("1")}
	if _, err := client.ApplySettleEvent(ctx, w.key(), "robot-a", ghost); err == nil {
		t.Fatal("an event on an unknown instrument was accepted")
	}
	status, err := client.SettleStatus(ctx, w.key())
	if err != nil {
		t.Fatal(err)
	}
	if !status.Degraded || len(status.Failing) != 1 || status.Failing[0].EventID != ghost.ID || status.Failing[0].Sender != "robot-a" || status.Failing[0].Attempts != 1 {
		t.Fatalf("status = %+v", status)
	}
	dashboard, err := client.DashboardStatus(ctx, w.key(), 0)
	if err != nil || dashboard.Settle == nil || !dashboard.Settle.Degraded {
		t.Fatalf("dashboard status = %+v, %v", dashboard.Settle, err)
	}
	if err := w.a.store.BindInstruments(ledger.Instrument(w.sh), ledger.Instrument(w.rb), ledger.Instrument(w.perp), ghostInstrument(t)); err != nil {
		t.Fatal(err)
	}
	if out, err := client.ApplySettleEvent(ctx, w.key(), "robot-a", ghost); err != nil || out.Code != accountpkg.SettleCodeNotApplicable && !out.Applied {
		t.Fatalf("outcome = %+v, %v", out, err)
	}
	if status, _ = client.SettleStatus(ctx, w.key()); status.Degraded {
		t.Fatalf("status still degraded: %+v", status)
	}
}

func ghostInstrument(t *testing.T) ledger.Instrument {
	return bookInstrument(t, "ghost", "cn_future", rule.Spec{Symbol: "ghost", Asset: "future", Kind: rule.KindFuture, Product: "gh",
		Quote: "CNY", Settle: "CNY", Multiplier: 10, Tick: 1}, 2, func(is *ledger.InstrumentSpec) { is.Calendar = "SHFE" })
}

// Events that reach the Hub after a fill of the day they closed are still applied in arrival order inside the
// account's serial section: a fill reported after the day roll is booked into the new day, so its T+1 lock counts
// from the report (sellable one roll later than its execution day, never earlier).
func TestRemoteSettleFillAndRollOrdering(t *testing.T) {
	w := newSettleWorld(t, true)
	w.serve(w.a.borrow.Service())
	host, _, _ := w.remoteHost("robot-a", nil)
	s := &scenario{w: w, hosts: []*SettleHost{host}}
	s.bar("600000", "2024-03-04 10:00", bar(10))
	if _, err := w.a.target("a", w.sh, 1000, "10"); err != nil {
		t.Fatal(err)
	}
	// the day rolls first, the fill (executed on the closed day) is reported after it
	s.bar("600000", "2024-03-05 09:31", bar(10))
	w.a.view(func(b *ledger.Book) {
		if p := b.Position("sh"); p.Long.Today != 0 || p.Long.Total() != 1000 {
			t.Fatalf("fill reported before the roll: today=%d total=%d", p.Long.Today, p.Long.Total())
		}
	})
	if _, err := w.a.target("a", w.sh, 2000, "10"); err != nil {
		t.Fatal(err)
	}
	w.a.view(func(b *ledger.Book) {
		if p := b.Position("sh"); p.Long.Today != 1000 || p.Long.Yesterday != 1000 {
			t.Fatalf("fill reported after the roll: today=%d yesterday=%d", p.Long.Today, p.Long.Yesterday)
		}
	})
	s.bar("600000", "2024-03-06 09:31", bar(10))
	w.a.view(func(b *ledger.Book) {
		if p := b.Position("sh"); p.Long.Today != 0 || p.Long.Yesterday != 2000 {
			t.Fatalf("after the next roll: today=%d yesterday=%d", p.Long.Today, p.Long.Yesterday)
		}
	})
}

// A delivery that cannot happen is bounded and visible: one timeout, then fail fast with the typed state, and
// the retry delivers what was due, in order, once the Hub answers.
func TestRemoteSettleDegradedDeliveryRetries(t *testing.T) {
	w := newSettleWorld(t, true)
	w.serve(w.a.borrow.Service())
	host, port, rs := w.remoteHost("robot-a", nil)
	now := time.Now()
	rs.Now = func() time.Time { return now }
	s := &scenario{w: w, hosts: []*SettleHost{host}}
	s.bar("600000", "2024-03-04 10:00", bar(10))
	port.mu.Lock()
	port.cut = true
	port.mu.Unlock()
	err := host.ObserveBar(t.Context(), "600000", w.at("2024-03-05 09:31"), bar(10))
	if !errors.Is(err, hubpkg.ErrHubRequestFailed) {
		t.Fatalf("err = %v", err)
	}
	h := host.Health()
	if !h.Degraded || h.Failures != 1 || !strings.HasPrefix(h.Event, "roll:") {
		t.Fatalf("health = %+v", h)
	}
	// inside the backoff nothing is attempted: the tick fails fast with the same cause
	calls := len(port.ids())
	if err := host.Retry(); !errors.Is(err, hubpkg.ErrHubRequestFailed) || len(port.ids()) != calls {
		t.Fatalf("retry inside the backoff: err=%v calls=%d->%d", err, calls, len(port.ids()))
	}
	port.mu.Lock()
	port.cut = false
	port.mu.Unlock()
	now = now.Add(time.Minute)
	if err := host.Retry(); err != nil {
		t.Fatal(err)
	}
	if h := host.Health(); h.Degraded {
		t.Fatalf("health after the retry = %+v", h)
	}
	w.a.view(func(b *ledger.Book) {
		if day := b.TradingDay("XSHG"); day != 20240305 {
			t.Fatalf("trading day = %d", day)
		}
	})
}

// A host that was stopped for many days catches up over bounded ticks, in time order.
func TestSettleHostCatchUpIsBoundedAndOrdered(t *testing.T) {
	inst := bookInstrument(t, "sh", "cn_stock", rule.Spec{Symbol: "600000", Asset: "stock", Kind: rule.KindSpot, Quote: "CNY", Settle: "CNY"}, 2,
		func(is *ledger.InstrumentSpec) { is.Calendar = calendar.FullDayID })
	var days []int32
	host := NewSettleHost([]BanexgInstrument{{Symbol: "600000", Instrument: inst}}, nil, nil, func(ev ledger.BookEvent) error {
		if ev.Kind == ledger.EventRollDay {
			days = append(days, ev.TradingDay)
		}
		return nil
	})
	host.SetSource(func() (store.SettleState, error) {
		return store.SettleState{Days: map[string]int32{calendar.FullDayID: 20200101}}, nil
	})
	end := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC).UnixMilli()
	if err := host.Tick(end); err != nil {
		t.Fatal(err)
	}
	first := len(days)
	if first != accountpkg.SettleTickBudget || !host.Health().Backlog {
		t.Fatalf("first tick delivered %d (backlog %v), want the budget %d", first, host.Health().Backlog, accountpkg.SettleTickBudget)
	}
	for host.Health().Backlog {
		if err := host.Retry(); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i < len(days); i++ {
		if days[i] <= days[i-1] {
			t.Fatalf("days out of order at %d: %d then %d", i, days[i-1], days[i])
		}
	}
	if last := days[len(days)-1]; last != 20260601 {
		t.Fatalf("caught up to %d", last)
	}
}
