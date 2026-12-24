package engine

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// passBridge is an AccountBridge that accepts every entry without recording it.
type passBridge struct{ strat.AccountBridge }

func (passBridge) ProbeEntry(strat.EntryProbe) strat.EntryVerdict { return strat.EntryVerdict{} }

func (passBridge) UnitValue(_ string, _ int32, price, _ float64) (float64, bool) { return price, true }

func submitEntry(tb testing.TB, job *strat.StratJob) {
	req := strat.EnterReq{Tag: "t", LegalCost: 500, StopLoss: 1900}
	if err := Of(job).SubmitEnter(&req); err != nil {
		tb.Fatal(err)
	}
	if len(Of(job).Eng().DropEntryRequests()) != 1 {
		tb.Fatal("the entry was not queued")
	}
}

// TestEntryWithoutAdviceAllocatesNothingMore pins the allocations of one accepted entry to those of an entry path
// that has no advice gate.
func TestEntryWithoutAdviceAllocatesNothingMore(t *testing.T) {
	job, _ := sizingJob(t, banexg.MarketLinear)
	jobStateOf(job).BindAccountBridge(passBridge{})
	const before = 2
	if got := testing.AllocsPerRun(1000, func() { submitEntry(t, job) }); got > before {
		t.Fatalf("%v allocations per entry, %v without an advice gate", got, before)
	}
}

func BenchmarkOpenOrder(b *testing.B) {
	t := new(testing.T)
	job, _ := sizingJob(t, banexg.MarketLinear)
	jobStateOf(job).BindAccountBridge(passBridge{})
	b.ReportAllocs()
	for b.Loop() {
		submitEntry(b, job)
	}
}

// fixedAdvice answers every entry alike and keeps what it was asked.
type fixedAdvice struct {
	gate  strat.AdviceGate
	view  strat.AdviceView
	reqs  []*strat.EnterReq
	at    []strat.AdviceEntry
	asks  []AdviceAsk
	panic bool
	spoil bool // write to the request
}

func (f *fixedAdvice) GateEntry(ask AdviceAsk, req *strat.EnterReq) strat.AdviceGate {
	if f.panic {
		panic("port")
	}
	f.reqs, f.at, f.asks = append(f.reqs, req), append(f.at, ask.AdviceEntry), append(f.asks, ask)
	if f.spoil {
		req.LegalCost, req.StopLoss, req.Leverage, req.Limit = 1e9, 1, 100, 1
	}
	return f.gate
}

func (f *fixedAdvice) View(AdviceSubject) (strat.AdviceView, bool) {
	if f.panic {
		panic("port")
	}
	return f.view, true
}

func advisedJob(t *testing.T, port AdvicePort) (*strat.StratJob, *fakeBridge, *[]*strat.Event) {
	t.Helper()
	job, events := sizingJob(t, banexg.MarketLinear)
	bridge := &fakeBridge{}
	jobStateOf(job).BindAccountBridge(bridge)
	state := jobStateOf(job)
	state.Core.SetEnv(core.EnvDryRun)
	if port != nil {
		state.Core.SetMode(core.ModeBacktest)
		state.ConfigView().AIAdvice = &config.AIAdviceConfig{Mode: config.AdviceReplay}
		if err := state.BindAdvice(config.AdviceReplay, port); err != nil {
			t.Fatal(err)
		}
	}
	return job, bridge, events
}

func TestAdviceGateActs(t *testing.T) {
	block := strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceStale, RecordID: "r1"}
	for _, tc := range []struct {
		name   string
		gate   strat.AdviceGate
		size   float64 // factor on the size, 0 = refused
		reason string
	}{
		{"pass", strat.AdviceGate{Act: strat.AdvicePass, Ratio: 1}, 1, ""},
		{"scale 1", strat.AdviceGate{Act: strat.AdviceScale, Ratio: 1}, 1, ""},
		{"scale half", strat.AdviceGate{Act: strat.AdviceScale, Ratio: 0.5}, 0.5, ""},
		{"scale zero", strat.AdviceGate{Act: strat.AdviceScale}, 0, strat.RejectAdviceScaleZero},
		{"block", block, 0, strat.RejectAdviceStale},
		{"never larger", strat.AdviceGate{Act: strat.AdviceScale, Ratio: 1.5}, 0, strat.RejectAdviceInvalid},
		{"negative", strat.AdviceGate{Act: strat.AdviceScale, Ratio: -0.5}, 0, strat.RejectAdviceInvalid},
		{"nan", strat.AdviceGate{Act: strat.AdviceScale, Ratio: math.NaN()}, 0, strat.RejectAdviceInvalid},
		{"no answer", strat.AdviceGate{}, 0, strat.RejectAdviceInvalid},
		{"pass at a ratio", strat.AdviceGate{Act: strat.AdvicePass, Ratio: 0.3}, 0, strat.RejectAdviceInvalid},
		{"pass without a ratio", strat.AdviceGate{Act: strat.AdvicePass}, 0, strat.RejectAdviceInvalid},
		{"pass at nan", strat.AdviceGate{Act: strat.AdvicePass, Ratio: math.NaN()}, 0, strat.RejectAdviceInvalid},
		{"hold", strat.AdviceGate{Act: strat.AdviceHold}, 0, strat.RejectAdviceInvalid},
		{"block without a reason", strat.AdviceGate{Act: strat.AdviceBlock}, 0, strat.RejectAdviceInvalid},
	} {
		for _, sized := range []strat.EnterReq{{Tag: "t", LegalCost: 500}, {Tag: "t", Amount: 0.2}, {Tag: "t"}, {Tag: "t", Short: true, RiskRate: 0.01, StopLossVal: 80}} {
			plain, _, _ := advisedJob(t, nil)
			want := sized
			if err := Of(plain).SubmitEnter(&want); err != nil {
				t.Fatal(err)
			}
			port := &fixedAdvice{gate: tc.gate}
			job, _, events := advisedJob(t, port)
			req := sized
			if err := Of(job).SubmitEnter(&req); err != nil {
				t.Fatalf("%s: a refusal is no error: %v", tc.name, err)
			}
			Of(job).Eng().FlushEvents()
			if len(port.reqs) != 1 {
				t.Fatalf("%s: asked %d times", tc.name, len(port.reqs))
			}
			if tc.reason != "" {
				if Of(job).PendingEntryCount() != 0 || len(*events) != 1 || (*events)[0].Kind != strat.EvtOrderRejected ||
					(*events)[0].Reject.Reason != tc.reason || jobStateOf(job).RejectCounts()[tc.reason] != 1 {
					t.Fatalf("%s: queued %d, events %+v", tc.name, Of(job).PendingEntryCount(), *events)
				}
				if tc.gate.RecordID != "" && (*events)[0].Reject.Msg != "advice record r1" {
					t.Fatalf("message %q", (*events)[0].Reject.Msg)
				}
				continue
			}
			if Of(job).PendingEntryCount() != 1 || len(*events) != 0 {
				t.Fatalf("%s: queued %d, events %+v", tc.name, Of(job).PendingEntryCount(), *events)
			}
			if req.Amount != want.Amount*tc.size || req.LegalCost != want.LegalCost*tc.size {
				t.Fatalf("%s: size %v/%v of %v/%v", tc.name, req.Amount, req.LegalCost, want.Amount, want.LegalCost)
			}
			if req.StopLoss != want.StopLoss || req.TakeProfit != want.TakeProfit || req.Limit != want.Limit || req.Stop != want.Stop ||
				req.Leverage != want.Leverage || req.Short != want.Short || req.OrderType != want.OrderType {
				t.Fatalf("%s: more than the size changed: %+v", tc.name, req)
			}
		}
	}
}

func TestAdviceScaleRepeatsTheMinimumCheck(t *testing.T) {
	job, bridge, events := advisedJob(t, &fixedAdvice{gate: strat.AdviceGate{Act: strat.AdviceScale, Ratio: 0.1}})
	bridge.probe = func(p strat.EntryProbe) strat.EntryVerdict {
		if p.CostBase < 100 {
			return strat.EntryVerdict{Reason: rule.BelowMinNotional.String()}
		}
		return strat.EntryVerdict{Qty: 1}
	}
	if err := Of(job).SubmitEnter(&strat.EnterReq{Tag: "t", LegalCost: 500}); err != nil {
		t.Fatal(err)
	}
	Of(job).Eng().FlushEvents()
	if len(bridge.probes) != 2 || bridge.probes[1].CostBase != 50 || Of(job).PendingEntryCount() != 0 ||
		len(*events) != 1 || (*events)[0].Reject.Reason != "below_min_notional" || jobStateOf(job).AdviceScaledRefusals()["below_min_notional"] != 1 {
		t.Fatalf("probes %+v, events %+v", bridge.probes, *events)
	}
}

func TestAdviceGateSeesTheStopAndCannotWriteTheRequest(t *testing.T) {
	port := &fixedAdvice{gate: strat.AdviceGate{Act: strat.AdvicePass, Ratio: 1}, spoil: true}
	job, _, _ := advisedJob(t, port)
	for _, req := range []*strat.EnterReq{{Tag: "stop", LegalCost: 500, StopLoss: 1900}, {Tag: "none", LegalCost: 500}, {Tag: "trail", LegalCost: 500, CallbackPct: 1}} {
		stop := req.StopLoss
		if err := Of(job).SubmitEnter(req); err != nil {
			t.Fatal(err)
		}
		if req.LegalCost != 500 || req.StopLoss != stop || req.Limit != 0 || req.Leverage == 100 {
			t.Fatalf("the port changed the request: %+v", req)
		}
	}
	want := []strat.AdviceEntry{{Price: 2000, StopPrice: 1900, HasStop: true}, {Price: 2000}, {Price: 2000}}
	for i, at := range port.at {
		if at != want[i] {
			t.Fatalf("entry %d: %+v", i, at)
		}
	}
}

// Everything that is not a new decision of the strategy goes around a gate that refuses all.
func TestAdviceGateExemptions(t *testing.T) {
	refuse := func() *fixedAdvice {
		return &fixedAdvice{gate: strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceStale}}
	}
	t.Run("warm-up", func(t *testing.T) {
		port := refuse()
		job, _, events := advisedJob(t, port)
		Of(job).Eng().SetWarmUp(true)
		if err := Of(job).SubmitEnter(&strat.EnterReq{Tag: "t", LegalCost: 500}); err != nil {
			t.Fatal(err)
		}
		if _, ok := job.Facts().Advice(); ok || len(port.reqs) != 0 || len(*events) != 0 || len(jobStateOf(job).RejectCounts()) != 0 {
			t.Fatalf("asked %d, events %+v", len(port.reqs), *events)
		}
	})
	t.Run("contract roll", func(t *testing.T) {
		port := refuse()
		job, _, _ := advisedJob(t, port)
		eng := Of(job).Eng()
		eng.HoldRollEntry(strat.RollEntryRequest("test:risk", 7, "t", false, 0.2, 3, 1900, 0, 1))
		if !eng.TakeRollEntries() || Of(job).PendingEntryCount() != 1 || len(port.reqs) != 0 {
			t.Fatalf("queued %d, asked %d", Of(job).PendingEntryCount(), len(port.reqs))
		}
	})
	t.Run("a strategy cannot claim another origin", func(t *testing.T) {
		port := refuse()
		job, _, _ := advisedJob(t, port)
		for _, mode := range []core.Mode{core.ModeBacktest, core.ModeLive} {
			jobStateOf(job).Core.SetMode(mode)
			port.reqs = nil
			for _, req := range []*strat.EnterReq{{Tag: core.EnterTagUserOpen, LegalCost: 500}, {Tag: "t", LegalCost: 500, Rolled: true}} {
				if err := Of(job).SubmitEnter(req); err != nil {
					t.Fatal(err)
				}
			}
			if err := job.Enter(strat.Long, strat.Tag(core.EnterTagUserOpen), strat.Cost(500)); err != nil {
				t.Fatal(err)
			}
			if err := job.Orders().RollEntry(&ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 7, EnterTag: "t"}}, 0.2, 1); err != nil {
				t.Fatal(err)
			}
			if len(port.reqs) != 4 || Of(job).PendingEntryCount() != 0 || Of(job).TakeRollEntries() {
				t.Fatalf("mode %v: asked %d, queued %d", mode, len(port.reqs), Of(job).PendingEntryCount())
			}
		}
	})
	t.Run("a person's entry", func(t *testing.T) {
		port := refuse()
		job, _, _ := advisedJob(t, port)
		if err := Of(job).SubmitManualEnter(&strat.EnterReq{Tag: "any", LegalCost: 500}); err != nil || len(port.reqs) != 0 || Of(job).PendingEntryCount() != 1 {
			t.Fatalf("asked %d, queued %d, %v", len(port.reqs), Of(job).PendingEntryCount(), err)
		}
	})
	t.Run("a roll of the engine holds what RollEntry holds", func(t *testing.T) {
		od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 7, EnterTag: "t", Short: true, Leverage: 3}, Enter: &ormo.ExOrder{}}
		od.SetStopLoss(&ormo.ExitTrigger{Price: 2100})
		od.SetTakeProfit(&ormo.ExitTrigger{Price: 1900})
		plain, _, _ := advisedJob(t, nil)
		_ = plain.Orders().RollEntry(od, 0.2, 1.5)
		port := refuse()
		job, _, _ := advisedJob(t, port)
		Of(job).ContinueRoll(od, 0.2, 1.5)
		a, b := jobExec(plain).RollHeld, jobExec(job).RollHeld
		if len(a) != 1 || len(port.reqs) != 0 || !reflect.DeepEqual(a, b) || a[0].StopLoss != 3150 {
			t.Fatalf("%+v and %+v", a, b)
		}
	})
	t.Run("exits", func(t *testing.T) {
		port := refuse()
		job, _, _ := advisedJob(t, port)
		if err := job.Exit(strat.Tag("x")); err != nil || len(port.reqs) != 0 {
			t.Fatalf("asked %d, %v", len(port.reqs), err)
		}
	})
	t.Run("no port", func(t *testing.T) {
		job, _, _ := advisedJob(t, nil)
		if err := Of(job).SubmitEnter(&strat.EnterReq{Tag: "t", LegalCost: 500}); err != nil || Of(job).PendingEntryCount() != 1 {
			t.Fatal("refused without a port")
		}
		if _, ok := job.Facts().Advice(); ok {
			t.Fatal("a posture without a port")
		}
	})
}

func TestAdviceView(t *testing.T) {
	want := strat.AdviceView{Active: true, AllowLong: true, Scale: 0.5, Confidence: 0.7, VisibleMS: 1, ExpiresMS: 2}
	job, _, _ := advisedJob(t, &fixedAdvice{view: want})
	if v, ok := job.Facts().Advice(); !ok || v != want {
		t.Fatalf("%+v %v", v, ok)
	}
	for _, tc := range []struct {
		view  strat.AdviceView
		short bool
		want  strat.AdviceGate
	}{
		{want, false, strat.AdviceGate{Act: strat.AdviceScale, Ratio: 0.5}},
		{want, true, strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceDirection}},
		{strat.AdviceView{AllowLong: true, Scale: 1}, false, strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceStale}},
		{strat.AdviceView{Active: true, AllowShort: true, Scale: 1}, true, strat.AdviceGate{Act: strat.AdvicePass, Ratio: 1}},
		{strat.AdviceView{Active: true, AllowShort: true}, true, strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceScaleZero}},
	} {
		if got := tc.view.Gate(tc.short); got != tc.want {
			t.Errorf("%+v short %v: %+v", tc.view, tc.short, got)
		}
	}
}

func jobExec(job *strat.StratJob) *strat.ExecState { return Of(job).Eng().Exec() }

func TestAdvicePanicIsContained(t *testing.T) {
	port := &fixedAdvice{panic: true}
	job, _, events := advisedJob(t, port)
	exits := 0
	job.Strat.OnBar = func(s *strat.StratJob) {
		if v, ok := s.Facts().Advice(); !ok || v != (strat.AdviceView{}) {
			t.Errorf("a panicking port shows %+v %v", v, ok)
		}
		if err := s.Enter(strat.Long, strat.Tag("a"), strat.Notional(500)); err != nil {
			t.Error(err)
		}
		_ = s.Exit(strat.Tag("x"))
		exits++
	}
	job.Strat.OnBar(job)
	Of(job).Eng().FlushEvents()
	if exits != 1 || Of(job).PendingEntryCount() != 0 || len(*events) != 1 || (*events)[0].Reject.Reason != strat.RejectAdviceInvalid {
		t.Fatalf("exits %d, queued %d, events %+v", exits, Of(job).PendingEntryCount(), *events)
	}
}

func TestAdviceSubjectIsPlainData(t *testing.T) {
	port := &fixedAdvice{gate: strat.AdviceGate{Act: strat.AdvicePass, Ratio: 1}}
	job, _, _ := advisedJob(t, port)
	if err := Of(job).SubmitEnter(&strat.EnterReq{Tag: "t", LegalCost: 500, Short: true, StopLoss: 2100}); err != nil {
		t.Fatal(err)
	}
	ask := port.asks[0]
	if ask.Policy == "" || !strings.HasSuffix(ask.Instrument, job.Ins.Symbol) || ask.Account != job.Account || ask.TimeFrame != job.TimeFrame ||
		!ask.Short || !ask.HasStop || ask.BarMS != job.Env.TimeStop || ask.NowMS != job.NowMS() {
		t.Fatalf("%+v", ask)
	}
	for _, typ := range []reflect.Type{reflect.TypeFor[AdviceAsk](), reflect.TypeFor[strat.AdviceView]()} {
		for _, f := range reflect.VisibleFields(typ) {
			switch f.Type.Kind() {
			case reflect.Pointer, reflect.Interface, reflect.Func, reflect.Map, reflect.Slice, reflect.Chan:
				t.Errorf("%s.%s is a reference", typ, f.Name)
			}
		}
	}
}

func TestBindAdvice(t *testing.T) {
	block := &fixedAdvice{gate: strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceStale}}
	bind := func(run core.Mode, env core.EnvKind, mode string, port AdvicePort) (*strat.StratJob, error) {
		job, _, _ := advisedJob(t, nil)
		state := jobStateOf(job)
		state.Core.SetMode(run)
		state.Core.SetEnv(env)
		state.ConfigView().AIAdvice = &config.AIAdviceConfig{Mode: mode}
		return job, state.BindAdvice(mode, port)
	}
	entered := func(job *strat.StratJob) bool {
		if err := Of(job).SubmitEnter(&strat.EnterReq{Tag: "t", LegalCost: 500}); err != nil {
			t.Fatal(err)
		}
		return Of(job).PendingEntryCount() == 1
	}
	for _, tc := range []struct {
		run    core.Mode
		env    core.EnvKind
		mode   string
		ok     bool
		passes bool // the port refuses everything, and so does a run whose mode enforces advice but is not bound
	}{
		{core.ModeBacktest, core.EnvDryRun, config.AdviceReplay, true, false},
		{core.ModeBacktest, core.EnvDryRun, config.AdvicePaper, false, true},
		{core.ModeLive, core.EnvDryRun, config.AdvicePaper, true, false},
		{core.ModeLive, core.EnvDryRun, config.AdviceShadow, true, true},
		{core.ModeLive, core.EnvDryRun, config.AdviceReplay, false, false},
		{core.ModeLive, core.EnvProd, config.AdvicePaper, false, false},
		{core.ModeLive, core.EnvProd, config.AdviceShadow, false, true},
		{core.ModeLive, core.EnvTest, config.AdvicePaper, false, false},
		{core.ModeLive, core.EnvDryRun, config.AdviceOff, false, true},
		{core.ModeLive, core.EnvDryRun, "on", false, true},
	} {
		job, err := bind(tc.run, tc.env, tc.mode, block)
		if (err == nil) != tc.ok || entered(job) != tc.passes {
			t.Errorf("%+v: %v, passes %v", tc, err, !tc.passes)
		}
		if tc.ok && jobStateOf(job).BindAdvice(tc.mode, block) == nil {
			t.Errorf("%+v was bound twice", tc)
		}
	}
	// nothing answers: the run is told, and enters nothing new if it goes on
	job, err := bind(core.ModeLive, core.EnvDryRun, config.AdvicePaper, nil)
	if err == nil || entered(job) {
		t.Fatalf("paper without a port: %v", err)
	}
	if v, ok := job.Facts().Advice(); !ok || v.Active {
		t.Fatalf("%+v %v", v, ok)
	}
	if job, err = bind(core.ModeLive, core.EnvDryRun, config.AdviceShadow, &fixedAdvice{panic: true}); err != nil || !entered(job) {
		t.Fatalf("a shadow port that panics stopped an entry: %v", err)
	}
	if _, ok := job.Facts().Advice(); ok {
		t.Fatal("shadow shows a posture")
	}
	// the bound mode is the configured one: a paper run cannot be bound as one that only records
	for _, tc := range []struct {
		configured *config.AIAdviceConfig
		mode       string
		passes     bool
	}{
		{&config.AIAdviceConfig{Mode: config.AdvicePaper}, config.AdviceShadow, false},
		{&config.AIAdviceConfig{Mode: config.AdviceShadow}, config.AdvicePaper, true},
		{&config.AIAdviceConfig{Mode: config.AdviceOff}, config.AdvicePaper, true},
		{nil, config.AdvicePaper, true},
	} {
		job, _, _ = advisedJob(t, nil)
		state := jobStateOf(job)
		state.Core.SetMode(core.ModeLive)
		state.ConfigView().AIAdvice = tc.configured
		if err = state.BindAdvice(tc.mode, block); err == nil || entered(job) != tc.passes {
			t.Errorf("configured %+v, bound %s: %v, passes %v", tc.configured, tc.mode, err, !tc.passes)
		}
	}
	// the configuration says paper and nobody called BindAdvice
	for run, want := range map[core.Mode]bool{core.ModeLive: false, core.ModeBacktest: true} {
		job, _, _ = advisedJob(t, nil)
		jobStateOf(job).Core.SetMode(run)
		jobStateOf(job).ConfigView().AIAdvice = &config.AIAdviceConfig{Mode: config.AdvicePaper}
		if entered(job) != want {
			t.Errorf("mode %v unbound: entered %v", run, !want)
		}
	}
}

// A size rounded to zero must not turn into a request without a size, which means one of the default size.
func TestAdviceScaleUnderflow(t *testing.T) {
	for _, sized := range []strat.EnterReq{{Tag: "t", Amount: 0.2}, {Tag: "t", LegalCost: 0.2}} {
		job, _, _ := advisedJob(t, &fixedAdvice{gate: strat.AdviceGate{Act: strat.AdviceScale, Ratio: 5e-324}})
		if err := Of(job).SubmitEnter(&sized); err != nil {
			t.Fatal(err)
		}
		if Of(job).PendingEntryCount() != 0 {
			t.Fatalf("queued %+v", sized)
		}
	}
}

// orderAdvice names entries and learns the orders they became.
type orderAdvice struct {
	fixedAdvice
	orders map[string]int64
	broken bool
}

func (o *orderAdvice) EntryOrdered(entryID string, orderID int64, _ string) {
	if o.broken {
		panic("observer")
	}
	o.orders[entryID] = orderID
}

// The name of an entry reaches the queued request and nothing a command is made of; a strategy cannot bring one along.
func TestAdviceEntryID(t *testing.T) {
	pass := strat.AdviceGate{Act: strat.AdvicePass, Ratio: 1, RecordID: "r", EntryID: "e-1"}
	half := strat.AdviceGate{Act: strat.AdviceScale, Ratio: 0.5, RecordID: "r", EntryID: "e-2"}
	unnamed := strat.AdviceGate{Act: strat.AdvicePass, Ratio: 1}
	long := pass
	long.EntryID = strings.Repeat("x", adviceEntryMax+1)
	submit := func(job *strat.StratJob, req *strat.EnterReq) *strat.EnterReq {
		t.Helper()
		if err := Of(job).SubmitEnter(req); err != nil {
			t.Fatal(err)
		}
		queued := Of(job).Eng().DropEntryRequests()
		if len(queued) != 1 {
			t.Fatalf("%d entries queued", len(queued))
		}
		return queued[0]
	}
	var used *strat.EnterReq // went through the gate before and carries its name
	for _, tc := range []struct {
		name string
		gate strat.AdviceGate
		want string
	}{{"pass", pass, "e-1"}, {"scale", half, "e-2"}, {"unnamed", unnamed, ""}, {"too long", long, ""}} {
		port := &orderAdvice{fixedAdvice: fixedAdvice{gate: tc.gate}, orders: map[string]int64{}}
		job, _, _ := advisedJob(t, port)
		for _, req := range []*strat.EnterReq{{Tag: "t", LegalCost: 500}, used} {
			if req == nil {
				continue
			}
			got := submit(job, req.Clone()) // a copy keeps the name, too
			if got.AdviceEntryID() != tc.want || got.Clone().AdviceEntryID() != tc.want {
				t.Errorf("%s: entry %q, want %q", tc.name, got.AdviceEntryID(), tc.want)
			}
			if seen := port.reqs[len(port.reqs)-1].AdviceEntryID(); seen != "" {
				t.Errorf("%s: the port was asked about an entry named %q", tc.name, seen)
			}
		}
		if tc.want == "e-1" {
			used = submit(job, &strat.EnterReq{Tag: "t", LegalCost: 500})
		}
	}
	// a run without advice drops the name and builds the same command from the request
	off, _, _ := advisedJob(t, nil)
	named, err := json.Marshal(used)
	if err != nil {
		t.Fatal(err)
	}
	again := submit(off, used)
	plain, _ := json.Marshal(submit(off, &strat.EnterReq{Tag: "t", LegalCost: 500}))
	if again.AdviceEntryID() != "" || string(named) != string(plain) || strings.Contains(string(named), "e-1") {
		t.Errorf("entry %q\nnamed %s\nplain %s", again.AdviceEntryID(), named, plain)
	}
}

func TestNoteAdviceOrder(t *testing.T) {
	port := &orderAdvice{orders: map[string]int64{}}
	job, _, _ := advisedJob(t, port)
	state := jobStateOf(job)
	state.NoteAdviceOrder("e-1", 7, "k")
	state.NoteAdviceOrder("", 8, "k")
	if len(port.orders) != 1 || port.orders["e-1"] != 7 {
		t.Fatalf("%v", port.orders)
	}
	port.broken = true
	state.NoteAdviceOrder("e-2", 9, "k") // a panic stays inside
	for _, other := range []AdvicePort{nil, &fixedAdvice{}} {
		job, _, _ := advisedJob(t, other)
		jobStateOf(job).NoteAdviceOrder("e-1", 7, "k")
	}
}

// Shadow keeps the name and nothing else of the answer.
func TestShadowKeepsOnlyTheEntryID(t *testing.T) {
	job, _, _ := advisedJob(t, nil)
	state := jobStateOf(job)
	state.Core.SetMode(core.ModeLive)
	state.ConfigView().AIAdvice = &config.AIAdviceConfig{Mode: config.AdviceShadow}
	if err := state.BindAdvice(config.AdviceShadow, &fixedAdvice{gate: strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceDirection, RecordID: "r", EntryID: "e-1"}}); err != nil {
		t.Fatal(err)
	}
	got := state.GateEntry(job, &strat.EnterReq{Tag: "t"}, strat.AdviceEntry{})
	if want := (strat.AdviceGate{Act: strat.AdvicePass, Ratio: 1, EntryID: "e-1"}); got != want {
		t.Fatalf("%+v", got)
	}
}
