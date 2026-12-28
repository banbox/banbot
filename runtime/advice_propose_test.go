package runtime

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banbot/strat/examples"
)

const (
	proposeLong = `{"action":"long","ratio":0.5,"stop_price":98,"confidence":0.6,"reason":"trend"}`
	proposeNone = `{"action":"none","confidence":0.5,"reason":"flat"}`
	hourMS      = int64(3600_000)
)

func proposeOn(a *config.AIAdviceConfig) {
	a.Propose.Enabled, a.Posture.Source = true, config.PostureOff
}

// proposing drives the bars of the job of an adviceRun whose strategy asks for an entry when told to.
type proposing struct {
	*adviceRun
	ask      bool
	accepted bool
	refusal  string
	got      []*strat.Proposal
	entries  []*strat.EnterReq
}

// optIn gives the job a history of bars and, with asks, the callbacks of a strategy that asks for entries.
func optIn(t *testing.T, x *adviceRun) *proposing {
	t.Helper()
	p := &proposing{adviceRun: x}
	x.rt.Config.View().StakeAmount = 1000
	x.job.Strat.OnBar = func(s *strat.StratJob) {
		if p.ask {
			p.accepted, p.refusal = s.Propose(strat.ProposeSpec{Tag: "ai", MinStopDist: 0.005, MaxStopDist: 0.05})
		}
	}
	x.job.Strat.OnProposal = func(s *strat.StratJob, answer *strat.Proposal) {
		p.got = append(p.got, answer)
		if answer.Action() != "none" {
			if err := s.EnterProposal(answer); err != nil {
				t.Error(err)
			}
		}
	}
	for i := int64(strat.ProposalBars); i > 0; i-- {
		p.push(t, x.now-i*hourMS)
	}
	return p
}

func (p *proposing) push(t *testing.T, open int64) {
	t.Helper()
	if err := p.job.Env.OnBar(open, 100, 100.1, 99.9, 100, 1000, 100_000, 500, 10); err != nil {
		t.Fatal(err)
	}
}

// bar runs the next closed bar of the job and keeps the entries it queued.
func (p *proposing) bar(t *testing.T, ask bool) {
	t.Helper()
	open := p.now
	p.push(t, open)
	p.now = open + hourMS
	p.rt.Clock.SetTimeMS(p.now)
	p.rt.Market.Prices.SetBarPriceAt(p.now, p.job.Ins, 100)
	bar := &orm.DataSeries{Sid: p.job.Ins.ID, TimeFrame: "1h", TimeMS: open, EndMS: p.now, Closed: true}
	eng := engine.Of(p.job).Eng()
	p.ask = ask
	engine.Of(p.job).SetWarmUp(false)
	eng.BeforeBar(bar)
	eng.DeliverMain(nil)
	eng.AfterBar(bar)
	p.ask = false
	p.entries = append(p.entries, eng.DropEntryRequests()...)
}

// settled waits until every question asked so far has its answer or its refusal.
func (p *proposing) settled(t *testing.T) {
	t.Helper()
	waitFor(t, "the answer of the model", 10*time.Second, func() bool {
		s := p.s.proposer.Status()
		return s.Answered+s.Failed > 0 || len(s.Refused) > 0
	})
}

// Only a paper run of a strategy that opted in, with propose.enabled, gets an entry from a model: over every kind of
// run, mode, setting, account and coverage.
func TestProposalRunKindMatrix(t *testing.T) {
	type kind struct {
		name string
		live bool
		env  core.EnvKind
		cfg  string
	}
	kinds := []kind{
		{"backtest", false, core.EnvDryRun, core.RunEnvDryRun},
		{"dry_run", true, core.EnvDryRun, core.RunEnvDryRun},
		{"testnet", true, core.EnvTest, core.RunEnvTest},
		{"real", true, core.EnvProd, core.RunEnvProd},
		{"real state, dry_run config", true, core.EnvProd, core.RunEnvDryRun},
		{"dry_run state, real config", true, core.EnvDryRun, core.RunEnvProd},
	}
	entered := 0
	for _, k := range kinds {
		for _, mode := range []string{config.AdviceOff, config.AdviceShadow, config.AdvicePaper} {
			for _, enabled := range []bool{false, true} {
				for _, subject := range []string{"covered", "other account", "policy not covered", "no OnProposal"} {
					name := fmt.Sprintf("%s/%s/enabled=%v/%s", k.name, mode, enabled, subject)
					t.Run(name, func(t *testing.T) {
						x := newAdviceRun(t, mode, func(a *config.AIAdviceConfig) {
							a.Propose.Enabled = enabled
							a.Posture.Source = config.PosturePush
							if enabled {
								proposeOn(a)
							}
							if subject == "policy not covered" {
								a.Policies = []string{"another"}
							}
						})
						x.model.set(says(proposeLong))
						x.rt.Config.View().Env = k.cfg
						x.rt.Core.SetEnv(k.env)
						defer x.rt.Core.SetEnv(core.EnvDryRun)
						if !k.live {
							x.rt.Core.SetMode(core.ModeBacktest)
							defer x.rt.Core.SetMode(core.ModeLive)
						}
						if err := bindAdviceService(x.rt, adviceSetup{backend: x.model}); err != nil {
							t.Fatal(err)
						}
						s, bound := x.rt.Advice().(*adviceSupervisor)
						paperRun := k.live && k.env == core.EnvDryRun && k.cfg == core.RunEnvDryRun && mode != config.AdviceOff
						if bound != paperRun || bound && (s.proposer != nil) != enabled {
							t.Fatalf("service %v, proposer %v", bound, bound && s.proposer != nil)
						}
						if bound {
							x.s = s
						}
						p := optIn(t, x)
						if subject == "no OnProposal" {
							x.job.Strat.OnProposal = nil
						}
						if subject == "other account" {
							x.job.Account = "second"
						}
						p.bar(t, true)
						if p.accepted {
							p.settled(t)
						}
						p.bar(t, false)
						can := paperRun && enabled && mode == config.AdvicePaper && subject == "covered"
						if (len(p.entries) == 1) != can {
							t.Fatalf("asked %v %q, %d entries, want one: %v", p.accepted, p.refusal, len(p.entries), can)
						}
						if can {
							entered++
						}
						// a shadow run records the proposal and enters nothing
						if paperRun && enabled && mode == config.AdviceShadow && subject == "covered" {
							if len(p.got) != 1 || p.got[0].Reason() != strat.ProposalShadow || x.model.calls() != 1 {
								t.Fatalf("%d answers, %d calls", len(p.got), x.model.calls())
							}
						}
						wantCalls := 0
						if paperRun && enabled && subject == "covered" {
							wantCalls = 1
						}
						if x.model.calls() != wantCalls {
							t.Fatalf("%d model calls, want %d", x.model.calls(), wantCalls)
						}
						if paperRun && enabled && subject == "other account" && p.refusal != strat.ProposalNotCovered {
							t.Fatalf("other account: %q", p.refusal)
						}
					})
				}
			}
		}
	}
	if entered != 1 {
		t.Fatalf("%d cells entered", entered)
	}
}

// A model that hangs holds up no bar; the next bar brings no answer and no entry, and the late one is not recorded
// as usable.
func TestProposalHangingModelBlocksNoBar(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, proposeOn)
	release := make(chan struct{})
	x.model.set(func(ctx context.Context) (advice.Reply, error) {
		select {
		case <-release:
		case <-ctx.Done():
			return advice.Reply{}, ctx.Err()
		}
		return says(proposeLong)(ctx)
	})
	x.bind(t)
	p := optIn(t, x)
	p.bar(t, true)
	waitFor(t, "the question to reach the model", 10*time.Second, func() bool { return x.model.calls() == 1 })
	start := time.Now()
	for range 40 {
		p.bar(t, true)
	}
	if spent := time.Since(start); spent > 5*time.Second {
		t.Fatalf("40 bars took %v", spent)
	}
	if len(p.entries) != 0 || len(p.got) == 0 {
		t.Fatalf("%d entries, %d answers", len(p.entries), len(p.got))
	}
	for _, answer := range p.got {
		if answer.Reason() != strat.ProposalTimeout && answer.Reason() != "queue_full" {
			t.Fatalf("answer %q", answer.Reason())
		}
	}
	close(release)
	waitFor(t, "the late answers", 10*time.Second, func() bool {
		recs, err := x.s.Store().List(context.Background(), advice.Query{Kind: advice.KindPropose})
		done := 0
		for _, r := range recs {
			if r.Status != advice.StatusOK && r.Status != advice.StatusPending {
				done++
			}
		}
		return err == nil && len(recs) == 41 && done == 41 && x.s.proposer.Status().Asked > 0
	})
}

// The order of an entered proposal is linked to its record and to its outcome.
func TestProposalPaperRecordsOrder(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, proposeOn)
	x.model.set(says(proposeLong))
	x.bind(t)
	p := optIn(t, x)
	p.bar(t, true)
	p.settled(t)
	p.bar(t, false)
	if len(p.entries) != 1 {
		t.Fatalf("%d entries, %v", len(p.entries), p.s.proposer.Status())
	}
	x.rt.Strategies.NoteAdviceOrder(p.entries[0].AdviceEntryID(), 7, "")
	waitFor(t, "the order in the records", 10*time.Second, func() bool {
		recs, err := x.s.Store().List(context.Background(), advice.Query{Kind: advice.KindPropose})
		return err == nil && len(recs) == 1 && recs[0].OrderID == "7" && recs[0].Effect == advice.EffectPassed
	})
	rows := x.outcomes(t, 1)
	if rows[0].OrderRef.ID != "7" || rows[0].Act != advice.EffectPassed || rows[0].Hypothetical || rows[0].Side != advice.SideLong || rows[0].Ratio != 0.5 {
		t.Fatalf("%+v", rows[0])
	}
	if status := x.s.Status().Propose; status == nil || status.Entered != 1 || status.Asked != 1 || status.Answered != 1 {
		t.Fatalf("%+v", status)
	}
}

// The built-in sample asks while it holds nothing and enters within its own bounds.
func TestProposalExampleStrategy(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, proposeOn)
	x.model.set(says(proposeLong))
	x.bind(t)
	p := optIn(t, x)
	sample := examples.AIEntry(&config.RunPolicyConfig{Name: "legacy"})
	x.job.Strat.OnBar, x.job.Strat.OnProposal = sample.OnBar, sample.OnProposal
	// its averages are built bar by bar, as in the warm-up of a run
	for range 60 {
		if p.bar(t, false); x.s.proposer.Status().RunCalls > 0 {
			break
		}
	}
	p.settled(t)
	p.bar(t, false)
	if len(p.entries) != 1 {
		t.Fatalf("%d entries, %+v", len(p.entries), x.s.proposer.Status())
	}
	// half of the stake of 1000, halved again by the model; a limit at the close
	if req := p.entries[0]; req.Tag != "ai" || req.LegalCost != 250 || req.Limit != 100 || req.StopLoss != 98 {
		t.Fatalf("%+v", req)
	}
}

// Without postures the entries are still reviewed.
func TestProposalOnlyRunStillReviews(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, func(a *config.AIAdviceConfig) {
		proposeOn(a)
		a.Review.Entries = true
	})
	x.model.set(says(proposeNone))
	x.bind(t)
	gate := x.s.gate.GateEntry(engine.AdviceAsk{AdviceSubject: engine.AdviceSubject{Policy: "legacy", Instrument: adviceLabel, Account: "default", NowMS: x.now}}, &strat.EnterReq{Tag: "x"})
	if gate.Act != strat.AdvicePass || gate.EntryID == "" {
		t.Fatalf("%+v", gate)
	}
	if view, ok := x.s.gate.View(engine.AdviceSubject{Policy: "legacy", NowMS: x.now}); ok {
		t.Fatalf("%+v", view)
	}
}
