package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

const answerLongOnly = `{"action":"long_only","allow_long":true,"allow_short":false,"ratio":1,"stop_price":null,"confidence":0.5,"reason":"up"}`

// service builds another service on the runtime and data directory of x, as a later process would.
func (x *adviceRun) service(t *testing.T, cfg *config.Config, setup adviceSetup) *adviceSupervisor {
	t.Helper()
	if setup.backend == nil {
		setup.backend = x.model
	}
	s, err := newAdviceSupervisor(x.rt, cfg, setup)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.join)
	s.snapshots.bars = fakeBars
	return s
}

func (s *adviceSupervisor) round1(t *testing.T) {
	t.Helper()
	s.trigger()
	waitFor(t, "the end of a round", 10*time.Second, func() bool { return !s.Status().Running && len(s.gate.notes) == 0 })
}

func pushSource(a *config.AIAdviceConfig) { a.Posture.Source, a.Model = config.PosturePush, "" }

// Two bots with one data directory and account name: neither enforces, sees or counts what the other decided, and only
// the budget is one.
func TestAdviceOfAnotherBotIsNotRestored(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, nil)
	x.model.set(says(answerNoNew))
	x.bind(t)
	x.tick(t)
	other := func(name, model string) *adviceSupervisor {
		cfg := adviceTestConfig(config.AdvicePaper, nil)
		cfg.Name = name
		if model != "" {
			cfg.LLMModels[model] = &config.LLMModelConfig{Name: "x", APIKey: "k"}
			cfg.AIAdvice.Model = model
		}
		return x.service(t, cfg, adviceSetup{clock: func() int64 { return adviceT0 + 1000 }})
	}
	b := other("bot b", "")
	if st := b.Status(); st.Postures[0].State != "none" || st.Usage.Calls != 0 || st.SharedUsage.Calls != 1 || b.Identity() == x.s.Identity() {
		t.Fatalf("another bot: %+v", st)
	}
	if st := other("", "m2").Status(); st.Postures[0].State != "none" {
		t.Fatalf("another model: %+v", st)
	}
	if st := other("", "").Status(); st.Postures[0].State != "active" || st.Usage.Calls != 1 {
		t.Fatalf("the same bot: %+v", st)
	}
	// an account of the same bot is told apart, too; delimiters in names do not make two bots one
	if adviceIdentity(&config.Config{Name: "a"}, `b","c`) == adviceIdentity(&config.Config{Name: `a","b`}, "c") || adviceIdentity(&config.Config{Name: "a"}, "b") == adviceIdentity(&config.Config{Name: "a"}, "c") {
		t.Fatal("identities collide")
	}
}

// foreignStore answers a list with records nobody asked for and keeps the query.
type foreignStore struct {
	advice.Store
	query advice.Query
	recs  []advice.Record
}

func (s *foreignStore) List(_ context.Context, q advice.Query) ([]advice.Record, error) {
	s.query = q
	return s.recs, nil
}

// What is restored is asked for by run, account and status, and checked again on what comes back.
func TestAdviceRestoreIsChecked(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, nil)
	x.bind(t)
	good := advice.Record{ID: "good", Point: advice.Point{Kind: advice.KindPosture, Policy: "legacy", Account: "default", Instrument: adviceLabel}, Identity: x.s.identity,
		Mode: advice.ModePaper, PromptID: "posture", ModelEntry: "m", Status: advice.StatusOK, AskedMS: adviceT0 - 1000, VisibleAtMS: adviceT0 - 1000, ExpiresAtMS: adviceT0 + 3600_000,
		ResponseText: answerHalf, Verdict: advice.Verdict{Kind: advice.KindPosture, Allow: true, Ratio: 0.5, AllowLong: true, AllowShort: true}}
	for name, change := range map[string]func(*advice.Record){
		"good":        func(*advice.Record) {},
		"no identity": func(r *advice.Record) { r.Identity = "" },
		"other bot":   func(r *advice.Record) { r.Identity = `["b","default"]` },
		"account":     func(r *advice.Record) { r.Account = "other" },
		"model":       func(r *advice.Record) { r.ModelEntry = "m2" },
		"mode":        func(r *advice.Record) { r.Mode = advice.ModeShadow },
		"source":      func(r *advice.Record) { r.PromptID = "" },
		"lifetime":    func(r *advice.Record) { r.ExpiresAtMS += 3 * 3600_000 },
		"future":      func(r *advice.Record) { r.VisibleAtMS, r.ExpiresAtMS = r.VisibleAtMS+3600_000, r.ExpiresAtMS+3600_000 },
	} {
		rec := good
		change(&rec)
		spy := &foreignStore{Store: x.s.store, recs: []advice.Record{rec}}
		s := &adviceSupervisor{ctx: t.Context(), account: x.s.account, identity: x.s.identity, model: x.s.model, source: x.s.source, ttl: x.s.ttl,
			clock: x.s.clock, store: spy, gate: newAdviceGate(x.s.gate.cfg, false)}
		if err := s.restore(); err != nil {
			t.Fatal(err)
		}
		if q := spy.query; q.Kind != advice.KindPosture || q.Account != "default" || q.Identity != s.identity || q.Status != advice.StatusOK || q.FromMS <= 0 {
			t.Fatalf("query %+v", q)
		}
		// a posture that is taken shows up as a subject of its own
		if taken := len(s.gate.postures(x.s.policies, x.now)) == 2; taken != (name == "good") {
			t.Errorf("%s: restored %v", name, taken)
		}
	}
}

// Records stored under a clock that ran ahead neither hold up a run nor hide what it is told now.
func TestAdviceClockLead(t *testing.T) {
	for _, lead := range []int64{48, 12} {
		x := newAdviceRun(t, config.AdvicePaper, nil)
		x.model.set(says(answerNoNew))
		ahead := x.service(t, adviceTestConfig(config.AdvicePaper, nil), adviceSetup{clock: func() int64 { return adviceT0 + lead*3600_000 }})
		ahead.round1(t)
		ahead.join()
		x.model.set(says(answerHalf))
		x.bind(t)
		if st := x.s.Status(); st.Postures[0].State != "none" || st.ClockLeadMS != lead*3600_000 {
			t.Fatalf("%d h: %+v", lead, st)
		}
		if _, reason := x.try(t, "none", false); reason != strat.RejectAdviceStale {
			t.Fatalf("without a posture: %q", reason)
		}
		x.tick(t)
		if size, reason := x.try(t, "half", false); size != 0.5 {
			t.Fatalf("%d h: %v %q %+v", lead, size, reason, x.s.Status())
		}
	}
}

// Mode shadow must not get in the way of trading, whatever keeps its service from starting. Mode paper refuses to start.
func TestAdviceShadowCannotStopARun(t *testing.T) {
	broken := t.TempDir()
	if err := os.WriteFile(filepath.Join(broken, "advice"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	p := NewProcess()
	defer p.Close()
	gone := func(a *config.AIAdviceConfig) { a.Model = "gone" }
	for name, tc := range map[string]struct {
		change func(*config.AIAdviceConfig)
		dir    string
	}{"store": {nil, broken}, "model": {gone, t.TempDir()}} {
		opts := Options{Mode: core.RunModeLive, Env: core.RunEnvDryRun, Config: adviceTestConfig(config.AdviceShadow, tc.change), DataDir: tc.dir}
		rt, err := p.NewRuntime(opts)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		service := rt.Advice()
		if service == nil {
			t.Fatalf("%s: nothing tells that the service failed", name)
		}
		st := service.Status()
		if _, err := service.PushPosture(advice.PushedPosture{}); err == nil || !strings.Contains(st.Failed, "ai_advice") || st.Mode != config.AdviceShadow || st.Account == "" || service.Store() != nil || service.Identity() == "" {
			t.Errorf("%s: %+v", name, st)
		}
		startAdvice(&noScheduler{}, rt.BizDeps())
		job := &strat.StratJob{Account: "default", Ins: &orm.Instrument{ID: 1, Symbol: "BTC"}, TimeFrame: "1h", Strat: &strat.TradeStrat{Spec: strat.Spec{Name: "legacy"}}}
		if gate := rt.Strategies.GateEntry(job, &strat.EnterReq{}, strat.AdviceEntry{}); gate.Act != strat.AdvicePass || gate.Ratio != 1 {
			t.Errorf("%s: %+v", name, gate)
		}
		rt.Close()
		rt.Join()
		opts.Config = adviceTestConfig(config.AdvicePaper, tc.change)
		if _, err := p.NewRuntime(opts); err == nil {
			t.Errorf("%s: mode paper started", name)
		}
	}
	// a gate that is bound already: the service that lost leaves nothing running
	x := newAdviceRun(t, config.AdviceShadow, nil)
	if err := x.rt.Strategies.BindAdvice(config.AdviceShadow, newAdviceGate(&config.AIAdviceConfig{}, true)); err != nil {
		t.Fatal(err)
	}
	base := adviceGoroutines()
	if err := bindAdviceService(x.rt, adviceSetup{backend: x.model}); err != nil || x.rt.Advice().Status().Failed == "" {
		t.Fatal(err)
	}
	waitFor(t, "the goroutines to end", 5*time.Second, func() bool { return adviceGoroutines() <= base })
	if size, reason := x.try(t, "a", false); size != 1 || reason != "" {
		t.Fatalf("%v %q", size, reason)
	}
}

// A question charged to a day that is over by the time it is refused stops nothing on the new day.
func TestAdviceBreakerBelongsToTheDayOfTheQuestion(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, nil)
	x.bind(t)
	x.at(t, adviceT0+adviceDayMS+5, 100)
	if x.s.trip(advice.Record{AskedMS: adviceT0 + adviceDayMS - 1, Error: "used up"}) || x.s.Status().Breaker != "" {
		t.Fatalf("%+v", x.s.Status())
	}
	x.tick(t)
	if size, _ := x.try(t, "a", false); size != 1 {
		t.Fatal("no question on the new day")
	}
	if !x.s.trip(advice.Record{AskedMS: x.now, Error: "used up"}) || x.s.Status().BreakerUntilMS != adviceT0+2*adviceDayMS {
		t.Fatalf("%+v", x.s.Status())
	}
}

// A refusal is recorded against the posture that refuses, and the status shows its reason.
func TestAdviceRefusalNamesItsPosture(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, pushSource)
	x.bind(t)
	push := func(instrument, answer string) advice.Pushed {
		rec, err := x.s.PushPosture(advice.PushedPosture{Policy: "legacy", Instrument: instrument, Answer: json.RawMessage(answer), TTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		return rec
	}
	all := push("*", answerNoNew)
	x.at(t, x.now+1000, 100)
	one := push(adviceLabel, answerNormal)
	if one.ReplacedID != "" { // another instrument is another subject
		t.Fatalf("%+v", one)
	}
	if _, reason := x.try(t, "a", false); reason != strat.RejectAdviceDirection {
		t.Fatal(reason)
	}
	if o := x.outcomes(t, 1)[0]; o.RecordID != all.ID {
		t.Fatalf("recorded against %s", o.RecordID)
	}
	postures := x.s.Status().Postures
	i := slices.IndexFunc(postures, func(p AdvicePosture) bool { return p.Instrument == adviceLabel })
	if p := postures[i]; p.RecordID != all.ID || p.Reason != "storm" || p.Confidence != 0.8 || p.AllowLong {
		t.Fatalf("%+v", p)
	}
	// each side has the posture that limits it: the one for all leaves less in total, but only the other refuses shorts
	x.at(t, x.now+1000, 100)
	push("*", strings.Replace(answerHalf, "0.5", "0.25", 1))
	one = push(adviceLabel, answerLongOnly)
	if _, reason := x.try(t, "s", true); reason != strat.RejectAdviceDirection {
		t.Fatal(reason)
	}
	if o := x.outcomes(t, 2)[0]; o.RecordID != one.ID || o.Side != advice.SideShort {
		t.Fatalf("a refused short is recorded against %s", o.RecordID)
	}
}

// The newest push is the view of its source, also when it allows more; what it replaced is told, and a strategy never
// gets more than it asked for.
func TestAdvicePushReplacesItsOwn(t *testing.T) {
	for _, mode := range []string{config.AdvicePaper, config.AdviceShadow} {
		x := newAdviceRun(t, mode, pushSource)
		x.bind(t)
		var last string
		for i, tc := range []struct {
			answer      string
			looser      bool
			long, short float64
		}{{answerNoNew, false, 0, 0}, {answerHalf, true, 0.5, 0.5}, {answerLongOnly, true, 1, 0}, {answerNormal, true, 1, 1}, {answerNormal, false, 1, 1}, {answerNoNew, false, 0, 0}} {
			x.at(t, x.now+1000, 100)
			rec, err := x.s.PushPosture(advice.PushedPosture{Policy: "legacy", Instrument: "*", Answer: json.RawMessage(tc.answer), TTL: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			if rec.ReplacedID != last || rec.Looser != tc.looser {
				t.Errorf("%s push %d: replaced %q, looser %v", mode, i, rec.ReplacedID, rec.Looser)
			}
			last = rec.ID
			if mode == config.AdviceShadow {
				waitFor(t, "the posture", 5*time.Second, func() bool { return x.s.Status().Postures[0].RecordID == rec.ID })
				continue
			}
			long, _ := x.try(t, "l", false)
			short, _ := x.try(t, "s", true)
			if long != tc.long || short != tc.short {
				t.Errorf("push %d: %v %v", i, long, short)
			}
		}
		x.at(t, x.now+2*3600_000, 100)
		if rec, err := x.s.PushPosture(advice.PushedPosture{Policy: "legacy", Instrument: "*", Answer: json.RawMessage(answerNormal), TTL: time.Hour}); err != nil || rec.ReplacedID != "" || rec.Looser {
			t.Errorf("after the last ran out: %+v %v", rec, err)
		}
	}
}

// Policies the section does not name pass as without advice; shadow shows a strategy nothing. Asked on the gate itself,
// because the engine has checks of its own.
func TestAdviceGateByItself(t *testing.T) {
	cfg := &config.AIAdviceConfig{Policies: []string{"covered"}}
	for _, shadow := range []bool{false, true} {
		g := newAdviceGate(cfg, shadow)
		mode := advice.ModePaper
		if shadow {
			mode = advice.ModeShadow
		}
		for _, policy := range []string{"covered", "other"} {
			g.put(advice.Record{ID: policy, Point: advice.Point{Kind: advice.KindPosture, Policy: policy, Instrument: "*"}, Mode: mode, PromptID: "p", Status: advice.StatusOK, AskedMS: 1,
				VisibleAtMS: 1, ExpiresAtMS: 100, ResponseText: answerNoNew, Verdict: advice.Verdict{Kind: advice.KindPosture}})
			sub := engine.AdviceSubject{Policy: policy, Instrument: adviceLabel, NowMS: 50}
			gate := g.GateEntry(engine.AdviceAsk{AdviceSubject: sub}, nil)
			if blocked := gate.Act == strat.AdviceBlock; blocked != (policy == "covered" && !shadow) || (gate.EntryID == "") != (policy == "other") {
				t.Errorf("shadow %v, %s: %+v", shadow, policy, gate)
			}
			if _, ok := g.View(sub); ok != (policy == "covered" && !shadow) {
				t.Errorf("shadow %v, %s: view %v", shadow, policy, ok)
			}
		}
	}
}

// One failed question does not refuse entries until the next round of a long interval.
func TestAdviceAsksAgainSoon(t *testing.T) {
	soon := []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	down := func(context.Context) (advice.Reply, error) { return advice.Reply{}, errors.New("down") }
	slow := func(a *config.AIAdviceConfig) { a.Posture.Every, a.Posture.TTL = "12h", "12h" }
	x := newAdviceRun(t, config.AdvicePaper, slow)
	x.model.set(down)
	s := x.service(t, adviceTestConfig(config.AdvicePaper, slow), adviceSetup{retries: soon})
	s.start(&noScheduler{})
	waitFor(t, "the retries", 10*time.Second, func() bool { st := s.Status(); return st.Ticks == 4 && !st.Running })
	time.Sleep(50 * time.Millisecond)
	if st := s.Status(); x.model.calls() != 4 || st.Ticks != 4 || st.Postures[0].State != "none" {
		t.Fatalf("%d calls, %+v", x.model.calls(), st)
	}
	n := 0
	x.model.set(func(ctx context.Context) (advice.Reply, error) {
		if n++; n == 1 {
			return down(ctx)
		}
		return says(answerNormal)(ctx)
	})
	s.trigger()
	waitFor(t, "a posture", 10*time.Second, func() bool { return s.Status().Postures[0].State == "active" })
	time.Sleep(50 * time.Millisecond)
	if x.model.calls() != 6 {
		t.Fatalf("%d calls", x.model.calls())
	}
	// so does a failure while a posture is in force; its end is after the next round, which asks anyway
	x.model.set(down)
	s.trigger()
	waitFor(t, "the retries of the third round", 10*time.Second, func() bool { return x.model.calls() >= 10 && !s.Status().Running })
	time.Sleep(50 * time.Millisecond)
	if x.model.calls() != 10 {
		t.Fatalf("%d calls", x.model.calls())
	}
	s.join()
	// neither the budget nor an interval as short as the wait is overrun, and a stop ends the wait
	x.now += 13 * 3600_000
	x.rt.Clock.SetTimeMS(x.now)
	for name, change := range map[string]func(*config.AIAdviceConfig){
		"budget":   func(a *config.AIAdviceConfig) { slow(a); a.Budget.CallsPerDay = x.model.calls() + 1 },
		"interval": func(a *config.AIAdviceConfig) { a.Posture.Every = "5m" },
	} {
		wait := soon
		if name == "interval" {
			wait = []time.Duration{5 * time.Minute}
		}
		s := x.service(t, adviceTestConfig(config.AdvicePaper, change), adviceSetup{retries: wait})
		before := x.model.calls()
		s.round1(t)
		time.Sleep(50 * time.Millisecond)
		if calls := x.model.calls() - before; calls != map[string]int{"budget": 1, "interval": 1}[name] {
			t.Errorf("%s: %d calls", name, calls)
		}
		s.join()
	}
	s = x.service(t, adviceTestConfig(config.AdvicePaper, slow), adviceSetup{})
	s.round1(t)
	done := make(chan struct{})
	go func() { s.join(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the stop waits for a retry")
	}
}

// An instrument without prices neither rises nor falls: it is left out of the breadth.
func TestAdviceBreadthCountsPricesOnly(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, nil)
	x.bind(t)
	target := func(id int32, name string) adviceTarget {
		return adviceTarget{label: name, ins: &orm.Instrument{ID: id, Symbol: name}, timeframe: "1h"}
	}
	x.s.snapshots.bars = func(_ context.Context, ins *orm.Instrument, _ string, endMS int64, _ int) ([]*orm.DataSeries, error) {
		var out []*orm.DataSeries
		for i := range int64(12) {
			at := endMS - (12-i)*3600_000
			values := map[string]any{"rate": float64(i)}
			if ins.ID == 1 {
				values = map[string]any{"close": 100 + float64(i)}
			}
			out = append(out, &orm.DataSeries{TimeMS: at, EndMS: at + 3600_000, Closed: true, Values: values})
		}
		return out, nil
	}
	breadth := func(targets ...adviceTarget) map[string]any {
		return x.s.snapshots.market(context.Background(), targets, adviceT0)["breadth"].(map[string]any)
	}
	if b := breadth(target(1, "up"), target(2, "r1"), target(3, "r2")); b["rising_share"] != 1.0 || b["median_return"] != 0.11 || b["priced"] != 1 || b["read"] != 3 {
		t.Errorf("%v", b)
	}
	if b := breadth(target(2, "r1")); b["priced"] != 0 || b["rising_share"] != nil || b["median_return"] != nil {
		t.Errorf("%v", b)
	}
}

// An entry its owner refuses never was an order: its outcome stays without a link.
func TestAdviceRefusedEntryIsNotLinked(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, nil)
	x.bind(t)
	x.tick(t)
	cfg := adviceTestConfig(config.AdvicePaper, nil)
	cfg.MaxOpenOrders = 2
	r := newHubAdmissionRig(t, cfg)
	r.f.rt.Strategies.Config = config.NewSpec(cfg)
	if err := r.f.rt.Strategies.BindAdvice(config.AdvicePaper, x.s.gate); err != nil {
		t.Fatal(err)
	}
	enter := func(id string) *ormo.InOutOrder {
		x.at(t, x.now+1000, 100)
		if err := engine.Of(x.job).SubmitEnter(&strat.EnterReq{Tag: id, Amount: 1}); err != nil {
			t.Fatal(err)
		}
		reqs := engine.Of(x.job).Eng().DropEntryRequests()
		if len(reqs) != 1 || reqs[0].AdviceEntryID() == "" {
			t.Fatalf("%+v", reqs)
		}
		reqs[0].CommandID = id
		od, err := r.manager.EnterOrder(r.symbol, "ws", reqs[0])
		if err != nil {
			t.Fatal(err)
		}
		return od
	}
	// another robot holds the second of two orders, which only the owner knows
	if err := r.peerEnter(t, "p1", "ws", time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	od := enter("accepted")
	before := r.refusals()
	if od == nil || enter("refused") != nil || r.refusals() != before+1 {
		t.Fatalf("accepted %v, %d refusals", od, r.refusals()-before)
	}
	r.peerCancel(t, "p1")
	if enter("later") == nil { // the notes are stored in order: with this link the earlier ones are there
		t.Fatal("the slot was not freed")
	}
	waitFor(t, "the last link", 5*time.Second, func() bool { rows := x.outcomes(t, 3); return rows[0].HistoryKey != "" })
	rows := x.outcomes(t, 3) // newest first
	if rows[1].OrderRef != (advice.OrderRef{}) {
		t.Fatalf("a refused entry has an order: %+v", rows[1])
	}
	// the score takes an order for open by this ID
	open, lock := r.f.rt.Orders.GetOpenODs("default")
	lock.Lock()
	defer lock.Unlock()
	if id, err := strconv.ParseInt(rows[2].OrderRef.ID, 10, 64); err != nil || open[id] == nil || id != od.ID {
		t.Fatalf("order %+v is not among the open ones", rows[2].OrderRef)
	}
}

// A clock that ran ahead and is corrected without a restart: the next question or push brings a posture that counts.
func TestAdviceClockIsCorrectedWhileRunning(t *testing.T) {
	for _, tc := range []struct {
		lead   int64 // minutes
		mode   string
		pushed bool
	}{{10, config.AdvicePaper, false}, {12 * 60, config.AdvicePaper, false}, {48 * 60, config.AdvicePaper, false}, {12 * 60, config.AdviceShadow, false}, {12 * 60, config.AdvicePaper, true}} {
		var change func(*config.AIAdviceConfig)
		if tc.pushed {
			change = pushSource
		}
		x := newAdviceRun(t, tc.mode, change)
		x.bind(t)
		posture := func(answer string) {
			t.Helper()
			if !tc.pushed {
				x.model.set(says(answer))
				x.tick(t)
			} else if _, err := x.s.PushPosture(advice.PushedPosture{Policy: "legacy", Instrument: "*", Answer: json.RawMessage(answer), TTL: time.Hour}); err != nil {
				t.Fatal(err)
			}
		}
		lead := tc.lead * 60_000
		x.rt.Clock.SetTimeMS(adviceT0 + lead)
		posture(answerNoNew)
		if st := x.s.Status(); st.Postures[0].State != "active" {
			t.Fatalf("%+v: %+v", tc, st)
		}
		if lead > adviceDayMS && !x.s.trip(advice.Record{AskedMS: adviceT0 + lead, Error: "used up"}) { // the budget of a day that is yet to come
			t.Fatal("no breaker")
		}
		x.rt.Clock.SetTimeMS(adviceT0)
		if st := x.s.Status(); st.Postures[0].State == "active" || st.Breaker != "" {
			t.Fatalf("%+v: %+v", tc, st)
		}
		if _, reason := x.try(t, "before", false); tc.mode == config.AdvicePaper && reason != strat.RejectAdviceStale {
			t.Fatalf("%+v: %q", tc, reason)
		}
		posture(answerHalf)
		st := x.s.Status()
		if p := st.Postures[0]; p.State != "active" || p.Ratio != 0.5 || p.VisibleMS != adviceT0 || st.ClockLeadMS != lead {
			t.Fatalf("%+v: %+v", tc, st)
		}
		if size, reason := x.try(t, "after", false); tc.mode == config.AdvicePaper && size != 0.5 {
			t.Fatalf("%+v: %v %q", tc, size, reason)
		}
	}
	// also when the next question fails: what was said under the wrong clock never comes into force
	x := newAdviceRun(t, config.AdvicePaper, nil)
	x.bind(t)
	x.rt.Clock.SetTimeMS(adviceT0 + 12*3600_000)
	x.tick(t)
	x.rt.Clock.SetTimeMS(adviceT0)
	x.model.set(func(context.Context) (advice.Reply, error) { return advice.Reply{}, errors.New("down") })
	x.tick(t)
	x.rt.Clock.SetTimeMS(adviceT0 + 12*3600_000)
	if st := x.s.Status(); st.Postures[0].State != "none" {
		t.Fatalf("%+v", st)
	}
}

// An early retry asks about the policies without a posture only, and a round that started in the meantime takes its place.
func TestAdviceRetriesOnlyWhatIsMissing(t *testing.T) {
	if len(adviceRetries) != config.AdviceRetries {
		t.Fatalf("%d early retries, the check of the budget counts %d", len(adviceRetries), config.AdviceRetries)
	}
	x := newAdviceRun(t, config.AdvicePaper, nil)
	other := &strat.StratJob{Account: "default", Ins: x.job.Ins, TimeFrame: "1h", Env: x.job.Env, Strat: &strat.TradeStrat{Spec: strat.Spec{Name: "other"}}}
	x.rt.Strategies.SetJobMap("default", strat.Key(x.job.Ins, "1h"), map[string]*strat.StratJob{"legacy": x.job, "other": other})
	run := func(retries ...time.Duration) *adviceSupervisor {
		cfg := adviceTestConfig(config.AdvicePaper, nil)
		cfg.Policies = append(cfg.Policies, &config.RunPolicyConfig{Name: "other"})
		cfg.Name = fmt.Sprint(len(retries), x.model.calls()) // starts without a posture
		return x.service(t, cfg, adviceSetup{retries: retries})
	}
	var n atomic.Int32
	x.model.set(func(context.Context) (advice.Reply, error) {
		if n.Add(1) == 1 {
			return advice.Reply{}, errors.New("down")
		}
		return says(answerNormal)(context.Background())
	})
	s := run(time.Millisecond, time.Millisecond, time.Millisecond)
	s.trigger()
	waitFor(t, "the retry", 10*time.Second, func() bool {
		st := s.Status()
		return !st.Running && st.Postures[0].State == "active" && st.Postures[1].State == "active"
	})
	if st := s.Status(); st.Ticks != 2 || x.model.calls() != 3 {
		t.Fatalf("%d rounds, %d calls for two policies of which one failed once", st.Ticks, x.model.calls())
	}

	x.model.set(func(context.Context) (advice.Reply, error) { return advice.Reply{}, errors.New("down") })
	const wait = 400 * time.Millisecond
	s = run(wait)
	s.round1(t)
	time.Sleep(wait / 4)
	s.round1(t)
	waitFor(t, "the retry of the second round", 10*time.Second, func() bool { st := s.Status(); return st.Ticks >= 3 && !st.Running })
	time.Sleep(2 * wait)
	if st := s.Status(); st.Ticks != 3 {
		t.Fatalf("%d rounds: the retry of a round that was over took place as well", st.Ticks)
	}
}

// fakeTimers are the waits of a supervisor on the clock of the test.
type fakeTimers struct {
	mu  sync.Mutex
	now int64
	due map[chan time.Time]int64
}

func (f *fakeTimers) clock() int64 { f.mu.Lock(); defer f.mu.Unlock(); return f.now }

func (f *fakeTimers) after(d time.Duration) <-chan time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch := make(chan time.Time, 1)
	f.due[ch] = f.now + d.Milliseconds()
	return ch
}

// next moves the clock to the next wait that ends by untilMS, or to untilMS, and reports whether one ended.
func (f *fakeTimers) next(untilMS int64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	var first chan time.Time
	for ch, at := range f.due {
		if at <= untilMS && (first == nil || at < f.due[first]) {
			first = ch
		}
	}
	if first == nil {
		f.now = untilMS
		return false
	}
	f.now = max(f.now, f.due[first])
	delete(f.due, first)
	first <- time.UnixMilli(f.now)
	return true
}

// The times of a real run: the provider went away while a posture was still valid for 12 minutes, which used to end in
// 21 minutes of refused entries because nothing was asked until the next round.
func TestAdviceFailureWhileCoveredIsAskedAgain(t *testing.T) {
	at := func(clock string) int64 {
		d, err := time.Parse(time.TimeOnly, clock)
		if err != nil {
			t.Fatal(err)
		}
		return adviceT0 + int64(d.Hour()*3600+d.Minute()*60+d.Second())*1000
	}
	for _, tc := range []struct {
		fail string // the first failed question
		back string // the provider answers from here on
		want string // questions after the first
		gap  bool   // the posture ran out before there was another
	}{
		{"07:59:37", "23:00:00", "08:00:07 08:02:07 08:10:07 08:11:30 08:12:00 08:14:00 08:22:00", true},
		{"07:59:37", "08:01:00", "08:00:07 08:02:07", false},
		{"07:59:37", "08:11:00", "08:00:07 08:02:07 08:10:07 08:11:30", false},
		{"07:59:37", "08:15:00", "08:00:07 08:02:07 08:10:07 08:11:30 08:12:00 08:14:00 08:22:00", true},
		{"08:09:37", "08:11:30", "08:10:07 08:11:30", false},                   // no wait goes past the end of the posture
		{"07:45:00", "08:09:00", "07:45:30 07:47:30 07:55:30 08:09:30", false}, // in time for an answer before its end
	} {
		slow := func(a *config.AIAdviceConfig) {
			a.Posture.Every, a.Posture.TTL, a.Budget.CallsPerDay = "33m", "33m", 60
		}
		x := newAdviceRun(t, config.AdvicePaper, slow)
		f := &fakeTimers{now: at("07:38:30"), due: map[chan time.Time]int64{}}
		s := x.service(t, adviceTestConfig(config.AdvicePaper, slow), adviceSetup{clock: f.clock, after: f.after})
		s.round1(t)
		if p := s.Status().Postures[0]; p.ExpiresMS != at("08:11:30") {
			t.Fatalf("%+v", p)
		}
		var asked []string
		var mu sync.Mutex
		x.model.set(func(ctx context.Context) (advice.Reply, error) {
			mu.Lock()
			asked = append(asked, time.UnixMilli(f.clock()).UTC().Format(time.TimeOnly))
			mu.Unlock()
			if f.clock() < at(tc.back) {
				return advice.Reply{}, errors.New("connection refused")
			}
			return says(answerNormal)(ctx)
		})
		f.next(at(tc.fail))
		s.round1(t)
		gap := false
		for {
			time.Sleep(20 * time.Millisecond) // the wait after a round is set when the round is over
			ticks := s.Status().Ticks
			if !f.next(at("08:32:36")) {
				break
			}
			waitFor(t, "the round of a retry", 10*time.Second, func() bool { st := s.Status(); return st.Ticks == ticks+1 && !st.Running })
			gap = gap || s.Status().Postures[0].State != "active"
		}
		mu.Lock()
		if got := strings.Join(asked, " "); got != tc.fail+" "+tc.want || gap != tc.gap {
			t.Errorf("back at %s: gap %v, asked %s", tc.back, gap, got)
		}
		mu.Unlock()
		s.join()
	}
}

// An early retry never takes a call a regular question of the day needs.
func TestAdviceRetriesLeaveTheRegularQuestionsTheirCalls(t *testing.T) {
	for limit, want := range map[int]int{25: 1, 26: 2, 200: 4} { // 24 rounds are left of the day
		budget := func(a *config.AIAdviceConfig) { a.Budget.CallsPerDay = limit }
		x := newAdviceRun(t, config.AdvicePaper, budget)
		x.model.set(func(context.Context) (advice.Reply, error) { return advice.Reply{}, errors.New("down") })
		s := x.service(t, adviceTestConfig(config.AdvicePaper, budget), adviceSetup{retries: slices.Repeat([]time.Duration{time.Millisecond}, 3)})
		s.trigger()
		waitFor(t, "the retries", 10*time.Second, func() bool { return x.model.calls() >= want && !s.Status().Running })
		time.Sleep(50 * time.Millisecond)
		if n := x.model.calls(); n != want {
			t.Errorf("limit %d: %d calls", limit, n)
		}
	}
}

// The status says what went wrong and names the model entry, not the key or the endpoint. A request that was turned down or
// never left costs nothing.
func TestAdviceStatusExplainsAFailedCall(t *testing.T) {
	status := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"error":{"message":"key sk-very-secret-key: Model Not Exist, see https://private.example/x"}}`))
	}))
	defer server.Close()
	x := newAdviceRun(t, config.AdvicePaper, nil)
	base := server.URL
	for _, tc := range []struct {
		status int
		want   string
		calls  int
	}{{401, "unauthorized: llm_models entry m: openai API status 401: the api_key was rejected", 0}, {404, "model_not_found: ", 0}, {429, "rate_limited: ", 0},
		{0, "unreachable: ", 0}, {503, "provider_error: ", 1}} {
		if status, base = tc.status, server.URL; status == 0 {
			base = "http://127.0.0.1:1"
		}
		cfg := adviceTestConfig(config.AdvicePaper, nil)
		cfg.LLMModels["m"].BaseURL = base
		s, err := newAdviceSupervisor(x.rt, cfg, adviceSetup{retries: []time.Duration{time.Hour}})
		if err != nil {
			t.Fatal(err)
		}
		s.snapshots.bars = fakeBars
		s.round1(t)
		st := s.Status()
		if !strings.HasPrefix(st.LastError, tc.want) || st.Usage.Calls != tc.calls {
			t.Errorf("%d: %q, %+v", tc.status, st.LastError, st.Usage)
		}
		for _, leak := range []string{"very-secret", "127.0.0.1", "://", "private.example"} {
			if strings.Contains(st.LastError, leak) {
				t.Errorf("%d: %q in %q", tc.status, leak, st.LastError)
			}
		}
		s.join()
	}
}

// A run that has just begun to collect asks with the bars there are and says how many.
func TestAdviceStatusCountsBars(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, nil)
	x.bind(t)
	if p := x.s.Status().Postures[0]; p.Bars != 0 || p.BarsWanted != adviceBars {
		t.Fatalf("%+v", p)
	}
	x.s.snapshots.bars = func(ctx context.Context, ins *orm.Instrument, tf string, end int64, limit int) ([]*orm.DataSeries, error) {
		all, err := fakeBars(ctx, ins, tf, end, limit)
		return all[len(all)-9:], err
	}
	x.tick(t)
	p := x.s.Status().Postures[0]
	if text, err := json.Marshal(p); err != nil || p.State != "active" || !strings.Contains(string(text), `"bars":8,"bars_wanted":48`) {
		t.Fatalf("%s %v", text, err)
	}
}
