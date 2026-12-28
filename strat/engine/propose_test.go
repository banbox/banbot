package engine

import (
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// fakeProposer answers every proposal with answer, taken and resolved alike.
type fakeProposer struct {
	fixedAdvice
	refuse    string
	answer    strat.ProposalAnswer
	resolved  *strat.ProposalAnswer // nil repeats answer
	late      bool
	questions []ProposalQuestion
	resolves  []float64
}

func (f *fakeProposer) AskProposal(q ProposalQuestion) (string, string) {
	if f.refuse != "" {
		return "", f.refuse
	}
	f.questions = append(f.questions, q)
	return "t1", ""
}

func (f *fakeProposer) TakeProposal(string) (strat.ProposalAnswer, bool) { return f.answer, !f.late }

func (f *fakeProposer) ResolveProposal(_ string, ref float64) strat.ProposalAnswer {
	f.resolves = append(f.resolves, ref)
	if f.resolved != nil {
		return *f.resolved
	}
	return f.answer
}

var goodAnswer = strat.ProposalAnswer{Side: "long", Ratio: 0.5, Stop: 1960, RecordID: "rec1"}

var goodSpec = strat.ProposeSpec{Tag: "ai", MinStopDist: 0.01, MaxStopDist: 0.05}

type proposalRig struct {
	t      testing.TB
	job    *strat.StratJob
	bridge *fakeBridge
	port   *fakeProposer
	at     int64
	onBar  func(s *strat.StratJob)
	got    []*strat.Proposal
	clock  *btime.ClockState
	prices *marketstate.PriceState
	answer func(s *strat.StratJob, p *strat.Proposal)
}

func newProposalRig(t *testing.T) *proposalRig {
	t.Helper()
	port := &fakeProposer{fixedAdvice: fixedAdvice{gate: strat.AdviceGate{Act: strat.AdvicePass, Ratio: 1}}, answer: goodAnswer}
	job, bridge, _ := advisedJob(t, port)
	cfg := jobStateOf(job).ConfigView()
	cfg.AIAdvice.Propose.Enabled = true
	r := &proposalRig{t: t, job: job, bridge: bridge, port: port, at: job.Env.TimeStop}
	job.Strat.OnBar = func(s *strat.StratJob) {
		if r.onBar != nil {
			r.onBar(s)
		}
	}
	job.Strat.OnProposal = func(s *strat.StratJob, p *strat.Proposal) {
		r.got = append(r.got, p)
		if r.answer != nil {
			r.answer(s, p)
		}
	}
	r.clock, r.prices = btime.NewClockState(true, nil), marketstate.NewPriceState()
	r.clock.SetTimeMS(r.at)
	Of(job).BindRuntimeMarket(r.prices, r.clock)
	for job.Env.BarNum < strat.ProposalBars {
		r.push(2000)
	}
	return r
}

func (r *proposalRig) push(price float64) *orm.DataSeries {
	r.t.Helper()
	env := r.job.Env
	if err := env.OnBar(r.at, price, price*1.001, price*0.999, price, 1000, price*1000, 500, 10); err != nil {
		r.t.Fatal(err)
	}
	bar := &orm.DataSeries{Sid: r.job.Ins.ID, TimeFrame: "1h", TimeMS: r.at, EndMS: r.at + 3600_000, Closed: true}
	r.at += 3600_000
	r.clock.SetTimeMS(r.at)
	r.prices.SetBarPriceAt(r.at, r.job.Ins, price)
	return bar
}

// bar runs one bar of the job the way the trader does.
func (r *proposalRig) bar(price float64, change ...func(*orm.DataSeries)) {
	r.t.Helper()
	bar := r.push(price)
	for _, fn := range change {
		fn(bar)
	}
	eng := Of(r.job).Eng()
	Of(r.job).SetWarmUp(bar.IsWarmUp)
	eng.BeforeBar(bar)
	eng.DeliverMain(nil)
	eng.AfterBar(bar)
}

// ask proposes on a new bar and returns what Propose said.
func (r *proposalRig) ask(spec strat.ProposeSpec) (ok bool, reason string) {
	r.t.Helper()
	r.onBar = func(s *strat.StratJob) { ok, reason = s.Propose(spec); r.onBar = nil }
	r.bar(2000)
	return ok, reason
}

func (r *proposalRig) delivered() *strat.Proposal {
	r.t.Helper()
	if len(r.got) != 1 {
		r.t.Fatalf("%d answers", len(r.got))
	}
	return r.got[0]
}

func TestProposeRefusals(t *testing.T) {
	queue := func(s *strat.StratJob) {
		if err := Of(s).SubmitEnter(&strat.EnterReq{Tag: "x", LegalCost: 500}); err != nil {
			t.Error(err)
		}
	}
	spec := func(change func(*strat.ProposeSpec)) strat.ProposeSpec {
		s := goodSpec
		change(&s)
		return s
	}
	for name, tc := range map[string]struct {
		want  string
		setup func(*proposalRig)
		spec  strat.ProposeSpec
	}{
		"off":        {want: strat.ProposalDisabled, setup: func(r *proposalRig) { jobStateOf(r.job).ConfigView().AIAdvice.Propose.Enabled = false }},
		"no section": {want: strat.ProposalDisabled, setup: func(r *proposalRig) { jobStateOf(r.job).ConfigView().AIAdvice = nil }},
		"real account": {want: strat.ProposalDisabled, setup: func(r *proposalRig) {
			jobStateOf(r.job).Core.SetMode(core.ModeLive)
			jobStateOf(r.job).Core.SetEnv(core.EnvProd)
		}},
		"testnet": {want: strat.ProposalDisabled, setup: func(r *proposalRig) {
			jobStateOf(r.job).Core.SetMode(core.ModeLive)
			jobStateOf(r.job).Core.SetEnv(core.EnvTest)
		}},
		"not covered":   {want: strat.ProposalNotCovered, setup: func(r *proposalRig) { jobStateOf(r.job).ConfigView().AIAdvice.Policies = []string{"other"} }},
		"paused":        {want: strat.ProposalPaused, setup: func(r *proposalRig) { jobStateOf(r.job).Core.SetNoEnterUntil("default", r.at+10*3600_000) }},
		"banned":        {want: strat.ProposalPaused, setup: func(r *proposalRig) { jobStateOf(r.job).Core.SetPairBanUntil(r.job.Ins.ID, r.at+10*3600_000) }},
		"queued entry":  {want: strat.ProposalPositionOpen, setup: func(r *proposalRig) { r.onBar = queue }},
		"too large":     {want: strat.ProposalTooLarge, setup: func(r *proposalRig) { r.port.refuse = strat.ProposalTooLarge }},
		"empty tag":     {want: strat.ProposalBadSpec, spec: spec(func(s *strat.ProposeSpec) { s.Tag = " " })},
		"no stop range": {want: strat.ProposalBadSpec, spec: spec(func(s *strat.ProposeSpec) { s.MinStopDist = 0 })},
		"wide stop":     {want: strat.ProposalBadSpec, spec: spec(func(s *strat.ProposeSpec) { s.MaxStopDist = 1 })},
		"large size":    {want: strat.ProposalBadSpec, spec: spec(func(s *strat.ProposeSpec) { s.SizeRate = 1.1 })},
		"nan size":      {want: strat.ProposalBadSpec, spec: spec(func(s *strat.ProposeSpec) { s.SizeRate = math.NaN() })},
		"long validity": {want: strat.ProposalBadSpec, spec: spec(func(s *strat.ProposeSpec) { s.ValidBars = 4 })},
		"bad fact key":  {want: strat.ProposalBadSpec, spec: spec(func(s *strat.ProposeSpec) { s.Facts = map[string]float64{"a b": 1} })},
		"upper fact":    {want: strat.ProposalBadSpec, spec: spec(func(s *strat.ProposeSpec) { s.Facts = map[string]float64{"Trend": 1} })},
		"nan fact":      {want: strat.ProposalBadSpec, spec: spec(func(s *strat.ProposeSpec) { s.Facts = map[string]float64{"a": math.NaN()} })},
		"bad side":      {want: strat.ProposalBadSpec, spec: spec(func(s *strat.ProposeSpec) { s.Sides = 7 })},
	} {
		t.Run(name, func(t *testing.T) {
			r := newProposalRig(t)
			if tc.spec.Tag == "" && tc.spec.MaxStopDist == 0 {
				tc.spec = goodSpec
			}
			if tc.setup != nil {
				tc.setup(r)
			}
			var ok bool
			var reason string
			prior := r.onBar
			r.onBar = func(s *strat.StratJob) {
				if prior != nil {
					prior(s)
				}
				ok, reason = s.Propose(tc.spec)
			}
			r.bar(2000)
			if ok || reason != tc.want || len(r.port.questions) != 0 {
				t.Fatalf("ok=%v reason %q, %d questions", ok, reason, len(r.port.questions))
			}
		})
	}
}

func TestProposePhases(t *testing.T) {
	r := newProposalRig(t)
	if ok, reason := r.job.Propose(goodSpec); ok || reason != strat.ProposalWrongPhase {
		t.Fatal("outside a callback:", reason)
	}
	r.onBar = func(s *strat.StratJob) {
		Of(s).WithDecisionTF("4h", func() {
			if ok, reason := s.Propose(goodSpec); ok || reason != strat.ProposalWrongPhase {
				t.Error("in a side input callback:", reason)
			}
		})
	}
	r.bar(2000)
	r.onBar = func(s *strat.StratJob) {
		if ok, reason := s.Propose(goodSpec); ok || reason != strat.ProposalWarmup {
			t.Error("warm-up:", reason)
		}
	}
	r.bar(2000, func(b *orm.DataSeries) { b.IsWarmUp = true })
	r.onBar = func(s *strat.StratJob) {
		if ok, reason := s.Propose(goodSpec); !ok {
			t.Error(reason)
		}
		if ok, reason := s.Propose(goodSpec); ok || reason != strat.ProposalInFlight {
			t.Error("one at a time:", reason)
		}
	}
	r.bar(2000)
	r.onBar = nil
	r.answer = func(s *strat.StratJob, _ *strat.Proposal) {
		if ok, reason := s.Propose(goodSpec); ok || reason != strat.ProposalWrongPhase {
			t.Error("in OnProposal:", reason)
		}
	}
	r.bar(2000)
	r.delivered()

	short := newRiskShortSeries(t)
	if ok, reason := short.ask(goodSpec); ok || reason != strat.ProposalNoData {
		t.Fatal(reason)
	}
}

// newRiskShortSeries is a rig whose job has too few bars to ask.
func newRiskShortSeries(t *testing.T) *proposalRig {
	r := newProposalRig(t)
	r.job.Env.BarNum = strat.ProposalBars - 2
	return r
}

func TestProposalQuestion(t *testing.T) {
	r := newProposalRig(t)
	facts := map[string]float64{"a": 1.5}
	spec := goodSpec
	spec.Facts, spec.Sides = facts, strat.Long
	if ok, reason := r.ask(spec); !ok {
		t.Fatal(reason)
	}
	facts["a"] = 9
	q := r.port.questions[0]
	if q.Side != "long" || q.RefPrice != 2000 || len(q.Closes) != strat.ProposalBars || q.Facts["a"] != 1.5 ||
		q.BarMS != r.at || q.Tag != "ai" || q.Policy == "" || !q.EquityKnown || q.Equity != 10000 || !q.MayOpenLong {
		t.Fatalf("%+v", q)
	}
}

func TestProposalDelivery(t *testing.T) {
	for name, tc := range map[string]struct {
		want   string // reason, "" for an entry
		setup  func(*proposalRig)
		change func(*orm.DataSeries)
		gap    int // bars missed before the delivery
	}{
		"answered":       {},
		"not ready":      {want: strat.ProposalTimeout, setup: func(r *proposalRig) { r.port.late = true }},
		"refused answer": {want: "bad_ratio", setup: func(r *proposalRig) { r.port.answer = strat.ProposalAnswer{Reason: "bad_ratio"} }},
		"unusable":       {want: strat.ProposalError, setup: func(r *proposalRig) { r.port.answer.Ratio = 2 }},
		"data gap":       {want: strat.ProposalStaleBar, gap: 1},
		"rescaled":       {want: strat.ProposalRescaled, change: func(b *orm.DataSeries) { b.Values = map[string]any{"factor": 0.5} }},
		"expired bar":    {want: strat.ProposalBarExpired, setup: func(r *proposalRig) { r.onBar = nil }},
	} {
		t.Run(name, func(t *testing.T) {
			r := newProposalRig(t)
			if ok, reason := r.ask(goodSpec); !ok {
				t.Fatal(reason)
			}
			if len(r.got) != 0 {
				t.Fatal("answered on the bar of the question")
			}
			if tc.setup != nil {
				tc.setup(r)
			}
			if name == "expired bar" {
				Of(r.job).Eng().ExpireProposal()
			}
			r.at += int64(tc.gap) * 3600_000
			var order []string
			r.onBar = func(*strat.StratJob) { order = append(order, "bar") }
			r.answer = func(*strat.StratJob, *strat.Proposal) { order = append(order, "proposal") }
			change := tc.change
			if change == nil {
				change = func(*orm.DataSeries) {}
			}
			r.bar(2000, change)
			r.bar(2000, change)
			p := r.delivered()
			if !slices.Equal(order, []string{"proposal", "bar", "bar"}) {
				t.Fatal(order)
			}
			if p.Reason() != tc.want || (p.Action() == "none") != (tc.want != "") || tc.want == "" && (p.Ratio() != 0.5 || p.StopPrice() != 1960) {
				t.Fatalf("%s %q %v %v", p.Action(), p.Reason(), p.Ratio(), p.StopPrice())
			}
		})
	}
}

func TestEnterProposalRequest(t *testing.T) {
	r := newProposalRig(t)
	spec := goodSpec
	spec.SizeRate = 0.8
	r.ask(spec)
	r.answer = func(s *strat.StratJob, p *strat.Proposal) {
		if err := s.EnterProposal(p, strat.ProposalTakeProfit(2100), strat.ProposalExitTag("sl", "tp")); err != nil {
			t.Error(err)
		}
		if err := s.EnterProposal(p); err == nil || !strings.Contains(err.Short(), strat.ProposalUsed) {
			t.Error("entered twice:", err)
		}
	}
	r.bar(2000)
	reqs := Of(r.job).Eng().DropEntryRequests()
	if len(reqs) != 1 {
		t.Fatalf("%d entries", len(reqs))
	}
	req := reqs[0]
	// the job's stake is 100: x SizeRate 0.8 x ratio 0.5
	if req.Tag != "ai" || req.Short || req.LegalCost != 40 || req.Amount != 0 || req.RiskRate != 0 || req.CostRate != 0 || req.Leverage != 0 ||
		req.OrderType != core.OrderTypeLimit || req.Limit != 2000 || req.Stop != 0 || req.StopBars != 1 || req.StopLoss != 1960 ||
		req.TakeProfit != 2100 || req.StopLossTag != "sl" || req.TakeProfitTag != "tp" || req.CommandID != "advice/propose/rec1" {
		t.Fatalf("%+v", req)
	}
	if len(r.port.at) != 1 || r.port.at[0].Proposal != "t1" || !slices.Equal(r.port.resolves, []float64{2000}) {
		t.Fatalf("%+v %v", r.port.at, r.port.resolves)
	}
}

func TestEnterProposalRefusals(t *testing.T) {
	r := newProposalRig(t)
	other := newProposalRig(t)
	r.ask(goodSpec)
	var kept *strat.Proposal
	r.answer = func(_ *strat.StratJob, p *strat.Proposal) { kept = p }
	r.bar(2000)
	refused := func(name, want string, err error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), "proposal: "+want) {
			t.Errorf("%s: %v", name, err)
		}
		if n := Of(r.job).PendingEntryCount() + Of(other.job).PendingEntryCount(); n != 0 {
			t.Fatalf("%s queued %d", name, n)
		}
	}
	check := func(name, want string, job *strat.StratJob, p *strat.Proposal) {
		t.Helper()
		if err := job.EnterProposal(p); err != nil {
			refused(name, want, err)
		} else {
			t.Errorf("%s: entered", name)
		}
	}
	check("nil", strat.ProposalBadSpec, r.job, nil)
	check("zero value", strat.ProposalBadSpec, r.job, &strat.Proposal{})
	check("another job", strat.ProposalBadSpec, other.job, kept)
	check("outside a callback", strat.ProposalWrongPhase, r.job, kept)
	r.onBar = func(s *strat.StratJob) { check("a bar too late", strat.ProposalStaleBar, s, kept) }
	r.bar(2000)

	// a proposal valid for three bars, and the price checks
	spec := goodSpec
	spec.ValidBars = 3
	for name, tc := range map[string]struct {
		price  float64
		answer *strat.ProposalAnswer
		want   string
	}{
		"price below the stop":  {price: 1900, want: strat.ProposalStalePrice},
		"price too far":         {price: 2200, want: strat.ProposalStalePrice},
		"port refuses":          {price: 2000, answer: &strat.ProposalAnswer{Reason: strat.ProposalStalePrice}, want: strat.ProposalStalePrice},
		"other side on resolve": {price: 2000, answer: &strat.ProposalAnswer{Side: "short", Ratio: 1, Stop: 2040}, want: strat.ProposalStalePrice},
		"stop out of range":     {price: 2000, answer: &strat.ProposalAnswer{Side: "long", Ratio: 1, Stop: 1800}, want: strat.ProposalStalePrice},
		"later bar":             {price: 2000},
	} {
		t.Run(name, func(t *testing.T) {
			r := newProposalRig(t)
			r.ask(spec)
			var kept *strat.Proposal
			r.answer = func(_ *strat.StratJob, p *strat.Proposal) { kept = p }
			r.bar(2000)
			r.port.resolved = tc.answer
			r.onBar = func(s *strat.StratJob) {
				err := s.EnterProposal(kept)
				if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Short(), tc.want)) {
					t.Errorf("got %v, want %q", err, tc.want)
				}
			}
			r.bar(tc.price)
			if queued := Of(r.job).PendingEntryCount(); queued != map[bool]int{true: 1}[tc.want == ""] {
				t.Fatal(queued, "queued")
			}
		})
	}
}

// A copy of a proposal, made before or after it is entered, is the same proposal.
func TestProposalCopyIsSingleUse(t *testing.T) {
	r := newProposalRig(t)
	spec := goodSpec
	spec.ValidBars = 3
	r.ask(spec)
	var before, after strat.Proposal
	r.answer = func(s *strat.StratJob, p *strat.Proposal) {
		before = *p
		if err := s.EnterProposal(p); err != nil {
			t.Fatal(err)
		}
		after = *p
	}
	r.bar(2000)
	if n := len(Of(r.job).Eng().DropEntryRequests()); n != 1 {
		t.Fatal(n, "requests")
	}
	r.onBar = func(s *strat.StratJob) {
		for _, cp := range []*strat.Proposal{&before, &after} {
			if err := s.EnterProposal(cp); err == nil || !strings.Contains(err.Short(), strat.ProposalUsed) {
				t.Error("a copy was not refused as used:", err)
			}
		}
	}
	r.bar(2000)
	if n := Of(r.job).PendingEntryCount(); n != 0 {
		t.Fatal(n, "queued through a copy")
	}
}

// Delivering the bar of the question again brings no answer and no entry; the next bar does.
func TestProposalNeedsALaterBar(t *testing.T) {
	r := newProposalRig(t)
	r.answer = func(s *strat.StratJob, p *strat.Proposal) {
		if err := s.EnterProposal(p); err != nil {
			t.Error(err)
		}
	}
	r.onBar = func(s *strat.StratJob) { s.Propose(goodSpec); r.onBar = nil }
	bar := r.push(2000)
	eng := Of(r.job).Eng()
	Of(r.job).SetWarmUp(false)
	for range 3 {
		eng.BeforeBar(bar)
		eng.DeliverMain(nil)
		eng.AfterBar(bar)
	}
	if len(r.got) != 0 || Of(r.job).PendingEntryCount() != 0 {
		t.Fatal(len(r.got), "answers,", Of(r.job).PendingEntryCount(), "queued on the bar of the question")
	}
	r.bar(2000)
	if len(r.got) != 1 || Of(r.job).PendingEntryCount() != 1 {
		t.Fatal(len(r.got), "answers,", Of(r.job).PendingEntryCount(), "queued")
	}
}

// A stop at exactly a distance limit survives float rounding; one beyond it does not.
func TestEnterProposalStopAtTheLimit(t *testing.T) {
	for name, tc := range map[string]struct {
		price, stop float64
		entered     bool
	}{
		"at max":     {2000.3, 2000.3 * (1 - 0.05), true},
		"at min":     {2000.3, 2000.3 * (1 - 0.01), true},
		"beyond max": {2000.3, 2000.3 * (1 - 0.0500001), false},
		"inside min": {2000.3, 2000.3 * (1 - 0.0099999), false},
	} {
		t.Run(name, func(t *testing.T) {
			r := newProposalRig(t)
			r.port.answer.Stop = tc.stop
			r.ask(goodSpec)
			r.answer = func(s *strat.StratJob, p *strat.Proposal) { _ = s.EnterProposal(p) }
			r.bar(tc.price)
			if got := Of(r.job).PendingEntryCount() == 1; got != tc.entered {
				t.Fatal("entered:", got)
			}
		})
	}
}

func TestProposalShadowActsOnNothing(t *testing.T) {
	r := newProposalRig(t)
	state := jobStateOf(r.job)
	state.advice().mode = config.AdviceShadow
	r.ask(goodSpec)
	r.answer = func(s *strat.StratJob, p *strat.Proposal) {
		if err := s.EnterProposal(p); err == nil {
			t.Error("a shadow proposal entered")
		}
	}
	r.bar(2000)
	if p := r.delivered(); p.Action() != "none" || p.Reason() != strat.ProposalShadow || Of(r.job).PendingEntryCount() != 0 {
		t.Fatalf("%s %s", p.Action(), p.Reason())
	}
}

// The bar path of a job that does not use proposals allocates nothing, and neither does one of a strategy with
// OnProposal while no question waits.
func TestBarPathWithoutProposalsAllocatesNothing(t *testing.T) {
	job, _ := sizingJob(t, banexg.MarketLinear)
	job.Strat.OnEvent = nil
	job.Strat.OnBar = func(*strat.StratJob) {}
	bar := &orm.DataSeries{Sid: job.Ins.ID, TimeFrame: "1h", TimeMS: job.Env.TimeStart, EndMS: job.Env.TimeStop, Closed: true}
	run := func() {
		eng := Of(job).Eng()
		eng.BeforeBar(bar)
		eng.DeliverMain(nil)
		eng.AfterBar(bar)
	}
	run()
	if got := testing.AllocsPerRun(1000, run); got != 0 {
		t.Fatalf("%v allocations per bar without proposals", got)
	}
	job.Strat.OnProposal = func(*strat.StratJob, *strat.Proposal) {}
	run()
	if got := testing.AllocsPerRun(1000, run); got != 0 {
		t.Fatalf("%v allocations per bar without a waiting proposal", got)
	}
}

// Whatever is answered, at whatever price, what is queued stays inside the limits of the strategy: a size of at
// most stake x SizeRate and a stop on the losing side within the allowed distance; else nothing is queued.
func FuzzEnterProposal(f *testing.F) {
	f.Add(true, 0.5, 1960.0, 2000.0, 2000.0, 0.8, 0.01, 0.05)
	f.Add(false, 1.0, 2040.0, 2001.0, 1999.0, 1.0, 0.01, 0.05)
	f.Add(true, 1e-300, 1999.999, 2000.0, 100.0, 1e-300, 1e-9, 0.999)
	f.Add(true, 2.0, -1.0, 0.0, math.Inf(1), -1.0, 0.0, 2.0)
	f.Fuzz(func(t *testing.T, long bool, ratio, stop, ref, later, sizeRate, minDist, maxDist float64) {
		if !(ref > 1e-3 && ref < 1e9) || !(later > 1e-3 && later < 1e9) {
			return
		}
		r := newProposalRig(t)
		side := "short"
		if long {
			side = "long"
		}
		r.port.answer = strat.ProposalAnswer{Side: side, Ratio: ratio, Stop: stop, RecordID: "r"}
		spec := strat.ProposeSpec{Tag: "ai", SizeRate: sizeRate, MinStopDist: minDist, MaxStopDist: maxDist}
		var asked bool
		r.onBar = func(s *strat.StratJob) { asked, _ = s.Propose(spec); r.onBar = nil }
		r.bar(2000)
		if !asked {
			return
		}
		r.answer = func(s *strat.StratJob, p *strat.Proposal) {
			// the price moves on after the close
			r.prices.SetBarPriceAt(s.NowMS(), s.Ins, later)
			_ = s.EnterProposal(p)
		}
		r.bar(ref)
		reqs := Of(r.job).Eng().DropEntryRequests()
		if len(reqs) == 0 {
			return
		}
		req := reqs[0]
		rate := sizeRate
		if rate == 0 {
			rate = 1
		}
		dir := 1.0
		if !long {
			dir = -1
		}
		dist := (req.Limit - req.StopLoss) * dir
		if len(reqs) != 1 || req.Short == long || !(req.LegalCost > 0 && req.LegalCost <= 100*rate) || req.Amount != 0 || req.Leverage != 0 ||
			req.RiskRate != 0 || req.Limit != ref || req.StopLoss != stop || !(dist > 0 && dist >= minDist*ref && dist <= maxDist*ref) ||
			!(ratio > 0 && ratio <= 1) || !(rate > 0 && rate <= 1) {
			t.Fatalf("%+v of answer %v %v %v at %v", req, long, ratio, stop, ref)
		}
	})
}
