package aientry_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/biz/aientry"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

const (
	t0       = int64(1_700_006_400_000)
	longSays = `{"action":"long","ratio":0.5,"stop_price":98,"confidence":0.6,"reason":"trend"}`
)

type model struct {
	mu    sync.Mutex
	calls int
	reply func(ctx context.Context) (string, error)
}

func (m *model) Call(ctx context.Context, _, _ string, _ json.RawMessage, _ int) (advice.Reply, error) {
	m.mu.Lock()
	m.calls++
	reply := m.reply
	m.mu.Unlock()
	text, err := reply(ctx)
	return advice.Reply{Text: text, Model: "fake", StopReason: "stop", InTokens: 10, OutTokens: 5, UsageKnown: true}, err
}

func say(text string, err error) func(context.Context) (string, error) {
	return func(context.Context) (string, error) { return text, err }
}

type rig struct {
	*aientry.Proposer
	t     *testing.T
	store advice.Store
	model *model
	now   atomic.Int64
	stop  context.CancelFunc
	wg    sync.WaitGroup
	bar   int64
}

func newRig(t *testing.T, change func(*aientry.Options, *advice.Options)) *rig {
	t.Helper()
	r := &rig{t: t, model: &model{reply: say(longSays, nil)}}
	r.now.Store(t0)
	store, err := advice.OpenStore(context.Background(), filepath.Join(t.TempDir(), "advice.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	r.store = store
	t.Cleanup(func() { _ = store.Close() })
	clock := func() int64 { return r.now.Load() }
	eo := advice.Options{Backend: r.model, Store: store, Mode: advice.ModePaper, ModelEntry: "m", PostureTTL: time.Hour, Identity: "bot",
		Budget: advice.Budget{CallsPerDay: 1000, TokensPerDay: 1e9}, Clock: func() time.Time { return time.UnixMilli(clock()) }}
	o := aientry.Options{Store: store, Account: "default", Deadline: 5 * time.Second, Clock: clock,
		Spawn: func(_ string, fn func()) bool {
			r.wg.Add(1)
			go func() { defer r.wg.Done(); fn() }()
			return true
		}}
	o.Prompt, _ = advice.PromptFor(advice.KindPropose)
	if change != nil {
		change(&o, &eo)
	}
	if o.Engine, err = advice.NewEngine(context.Background(), eo); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.stop = cancel
	if r.Proposer, err = aientry.NewProposer(ctx, o); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.close)
	return r
}

func (r *rig) close() {
	r.stop()
	r.Wait()
	r.wg.Wait()
}

func (r *rig) question() engine.ProposalQuestion {
	r.bar += 3600_000
	bars := make([]float64, strat.ProposalBars)
	for i := range bars {
		bars[i] = 100
	}
	r.now.Store(t0 + r.bar)
	return engine.ProposalQuestion{AdviceSubject: engine.AdviceSubject{Policy: "p", Instrument: "linear@BTC", Account: "default", TimeFrame: "1h", BarMS: t0 + r.bar},
		ProposalAsk: strat.ProposalAsk{Tag: "ai", RefPrice: 100, MinStopDist: 0.005, MaxStopDist: 0.05, Closes: bars, Highs: bars, Lows: bars, Volumes: bars},
		MayOpenLong: true, MayOpenShort: true}
}

func (r *rig) wait(what string, cond func() bool) {
	r.t.Helper()
	for start := time.Now(); !cond(); time.Sleep(time.Millisecond) {
		if time.Since(start) > 10*time.Second {
			r.t.Fatal("no ", what)
		}
	}
}

// answered asks once and returns the ticket once the question is done.
func (r *rig) answered() string {
	r.t.Helper()
	before := r.Status()
	ticket, reason := r.AskProposal(r.question())
	if ticket == "" {
		r.t.Fatal(reason)
	}
	r.wait("answer", func() bool {
		s := r.Status()
		n := s.Answered + s.Failed
		for _, c := range s.Refused {
			n += c
		}
		m := before.Answered + before.Failed
		for _, c := range before.Refused {
			m += c
		}
		return n > m
	})
	return ticket
}

func (r *rig) take(ticket string) strat.ProposalAnswer {
	r.t.Helper()
	answer, ready := r.TakeProposal(ticket)
	if !ready {
		r.t.Fatal("no answer for ", ticket)
	}
	return answer
}

func (r *rig) records(n int) []advice.Record {
	r.t.Helper()
	var recs []advice.Record
	r.wait("records", func() bool {
		var err error
		if recs, err = r.store.List(context.Background(), advice.Query{Kind: advice.KindPropose}); err != nil {
			r.t.Fatal(err)
		}
		return len(recs) >= n
	})
	return recs
}

func TestProposerFailuresOpenNothing(t *testing.T) {
	hang := func(ctx context.Context) (string, error) { <-ctx.Done(); return "", ctx.Err() }
	for _, tc := range []struct {
		name   string
		reply  func(context.Context) (string, error)
		status advice.Status
	}{
		{"model error", say("", errors.New("boom")), advice.StatusError},
		{"not JSON", say("sure, go long", nil), advice.StatusInvalid},
		{"stop on the wrong side", say(`{"action":"long","ratio":1,"stop_price":105,"confidence":0.5,"reason":"x"}`, nil), advice.StatusInvalid},
		{"timeout", hang, advice.StatusTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, func(o *aientry.Options, _ *advice.Options) { o.Deadline = 100 * time.Millisecond })
			r.model.reply = tc.reply
			answer := r.take(r.answered())
			recs := r.records(1)
			if answer.Side != "" || answer.Reason == "" || recs[0].Status != tc.status || answer.Reason != advice.ReasonCode(recs[0]) {
				t.Fatalf("answer %+v, record %s %q", answer, recs[0].Status, recs[0].Error)
			}
			if s := r.Status(); s.Failed != 1 || s.Refused[answer.Reason] != 1 || s.LastRefusal != answer.Reason {
				t.Fatalf("%+v", s)
			}
		})
	}
}

func TestProposerBreaker(t *testing.T) {
	r := newRig(t, nil)
	r.model.reply = say("", errors.New("boom"))
	for range 5 {
		r.take(r.answered())
	}
	if s := r.Status(); s.Breaker == "" || s.BreakerUntilMS <= r.now.Load() {
		t.Fatalf("%+v", s)
	}
	until := r.Status().BreakerUntilMS
	q := r.question()
	r.now.Store(until - 1)
	ticket, _ := r.AskProposal(q)
	if answer := r.take(ticket); answer.Reason != aientry.CodeBreaker || r.model.calls != 5 {
		t.Fatalf("%+v after %d calls", answer, r.model.calls)
	}
	if recs := r.records(6); advice.ReasonCode(recs[len(recs)-1]) != aientry.CodeBreaker && advice.ReasonCode(recs[0]) != aientry.CodeBreaker {
		t.Fatal("the breaker left no record")
	}
	r.now.Store(until + 1)
	if s := r.Status(); s.Breaker != "" {
		t.Fatalf("%+v", s)
	}
}

func TestProposerCaps(t *testing.T) {
	cost := 1.0
	for _, tc := range []struct {
		name   string
		change func(*aientry.Options, *advice.Options)
		free   int
	}{
		{"calls per run", func(o *aientry.Options, _ *advice.Options) { o.CallsPerRun = 2 }, 2},
		{"cost per run", func(o *aientry.Options, eo *advice.Options) {
			o.USDPerRun, eo.PriceInUSD, eo.PriceOutUSD = cost, 1e6, 1e6 // one call costs 15 USD
		}, 1},
		{"calls per day", func(_ *aientry.Options, eo *advice.Options) { eo.Budget.CallsPerDay = 2 }, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, tc.change)
			for range tc.free {
				if answer := r.take(r.answered()); answer.Reason != "" {
					t.Fatalf("%+v", answer)
				}
			}
			if answer := r.take(r.answered()); answer.Side != "" || answer.Reason != aientry.CodeRunBudget || r.model.calls != tc.free {
				t.Fatalf("%+v after %d calls", answer, r.model.calls)
			}
		})
	}
}

// A model that hangs fills the queue; asking stays immediate and what does not fit is declined and recorded.
func TestProposerQueueFull(t *testing.T) {
	r := newRig(t, nil)
	r.model.reply = func(ctx context.Context) (string, error) { <-ctx.Done(); return "", ctx.Err() }
	start := time.Now()
	for range 40 {
		if ticket, _ := r.AskProposal(r.question()); ticket == "" {
			t.Fatal("refused without a ticket")
		}
	}
	if spent := time.Since(start); spent > 2*time.Second {
		t.Fatalf("asking took %v", spent)
	}
	if s := r.Status(); s.Refused[aientry.CodeQueueFull] < 20 {
		t.Fatalf("%+v", s)
	}
}

func TestProposerAccount(t *testing.T) {
	r := newRig(t, nil)
	q := r.question()
	q.Account = "second"
	if ticket, reason := r.AskProposal(q); ticket != "" || reason != strat.ProposalNotCovered {
		t.Fatal(ticket, reason)
	}
	r.close()
	if recs, err := r.store.List(context.Background(), advice.Query{}); err != nil || len(recs) != 0 || r.model.calls != 0 {
		t.Fatal(len(recs), r.model.calls, err)
	}
}

// What the run could not use for reasons of its own is stored as expired, so that a replay opens nothing either; what
// a replay refuses by itself stays as answered.
func TestProposerUnusedAnswers(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		status       advice.Status
	}{
		{"bar expired", strat.ProposalBarExpired, advice.StatusExpired},
		{"stale bar", strat.ProposalStaleBar, advice.StatusExpired},
		{"rescaled", strat.ProposalRescaled, advice.StatusOK},
		{"stale price", strat.ProposalStalePrice, advice.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, nil)
			ticket := r.answered()
			r.take(ticket)
			r.DropProposal(ticket, tc.reason)
			r.close()
			recs := r.records(1)
			rows, err := r.store.Outcomes(context.Background(), advice.Query{}, 0)
			if err != nil || len(rows) != 1 || rows[0].Act != advice.EffectBlocked || rows[0].Reason != tc.reason || rows[0].Hypothetical {
				t.Fatal(rows, err)
			}
			if recs[0].Status != tc.status || tc.status == advice.StatusExpired && advice.ReasonCode(recs[0]) != tc.reason {
				t.Fatalf("%s %q", recs[0].Status, recs[0].Error)
			}
		})
	}
	t.Run("late", func(t *testing.T) {
		r := newRig(t, nil)
		release := make(chan struct{})
		r.model.reply = func(context.Context) (string, error) { <-release; return longSays, nil }
		ticket, _ := r.AskProposal(r.question())
		r.wait("call", func() bool { r.model.mu.Lock(); defer r.model.mu.Unlock(); return r.model.calls == 1 })
		if _, ready := r.TakeProposal(ticket); ready {
			t.Fatal("answered")
		}
		close(release)
		r.wait("expiry", func() bool { return r.records(1)[0].Status == advice.StatusExpired })
		if got := r.records(1)[0]; advice.ReasonCode(got) != strat.ProposalTimeout || r.Status().Refused[strat.ProposalTimeout] != 1 {
			t.Fatalf("%q %+v", got.Error, r.Status())
		}
	})
	t.Run("the run ends first", func(t *testing.T) {
		r := newRig(t, nil)
		r.answered()
		r.close()
		if got := r.records(1)[0]; got.Status != advice.StatusExpired {
			t.Fatalf("%s %q", got.Status, got.Error)
		}
	})
	t.Run("never entered", func(t *testing.T) {
		r := newRig(t, nil)
		r.take(r.answered())
		r.close()
		if got := r.records(1)[0]; got.Status != advice.StatusOK || got.Effect != advice.EffectDropped {
			t.Fatalf("%s %s", got.Status, got.Effect)
		}
	})
	t.Run("shadow", func(t *testing.T) {
		r := newRig(t, func(o *aientry.Options, eo *advice.Options) { o.Shadow, eo.Mode = true, advice.ModeShadow })
		ticket := r.answered()
		r.take(ticket)
		r.DropProposal(ticket, strat.ProposalShadow)
		r.close()
		rows, err := r.store.Outcomes(context.Background(), advice.Query{}, 0)
		if err != nil || len(rows) != 1 || !rows[0].Hypothetical || rows[0].Act != advice.EffectPassed {
			t.Fatal(rows, err)
		}
		if s := r.Status(); !s.Shadow || s.Entered != 0 {
			t.Fatalf("%+v", s)
		}
	})
}
