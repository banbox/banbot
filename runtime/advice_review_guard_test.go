package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

var errQuota = errors.New("llm: openai API status 429 (rate_limit_error): slow down")

// quota is a provider account that answers only so many calls per window, whoever makes them.
type quota struct{ used, refused atomic.Int64 }

func (q *quota) limit(n int64, text string) func(context.Context) (advice.Reply, error) {
	return func(ctx context.Context) (advice.Reply, error) {
		if q.used.Add(1) > n {
			q.refused.Add(1)
			return advice.Reply{}, errQuota
		}
		return says(text)(ctx)
	}
}

// reviewSettled waits until the reviewer has dealt with n entries or positions, one way or the other.
func (x *adviceRun) reviewSettled(t *testing.T, n int64) AdviceReviewStatus {
	t.Helper()
	var st AdviceReviewStatus
	waitFor(t, fmt.Sprintf("%d reviews to end", n), 10*time.Second, func() bool {
		st = x.reviewStatus(t)
		done := st.OK + st.Failed
		for _, c := range st.Skipped {
			done += c
		}
		if done < n {
			return false
		}
		// an answered review has also stored what it would have done: the worker no longer reads the fixture's quotes
		rows, err := x.s.Store().Outcomes(context.Background(), advice.Query{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		return int64(len(slices.DeleteFunc(rows, func(o advice.Outcome) bool { return o.Trigger == "" }))) >= st.OK
	})
	return st
}

// enter submits an entry one bar after the last one and returns once its review has ended.
func (x *adviceRun) reviewedEntry(t *testing.T, n int64, short bool) AdviceReviewStatus {
	t.Helper()
	x.at(t, x.now+61*60_000, 100)
	x.entry(t, &strat.EnterReq{Tag: "q", Amount: 0.1, Short: short})
	return x.reviewSettled(t, n)
}

// A provider that limits the rate of the account cannot be made to refuse a paper account its entries by reviews: they
// stop at the first refusal and while a posture is failing, and the next posture is asked for in time.
func TestAdviceReviewLeavesTheProviderToPostures(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, reviewing(func(a *config.AIAdviceConfig) { a.Review.ExitsEvery, a.Posture.TTL = "", "5h" }))
	review := x.bindReview(t)
	var provider quota
	x.model.set(provider.limit(3, answerNormal))
	review.set(provider.limit(3, reviewSkipAll))
	x.tick(t)
	x.reviewedEntry(t, 1, false)
	x.reviewedEntry(t, 2, true)
	st := x.reviewedEntry(t, 3, false) // the reviews are refused first
	if st.Failed != 1 || provider.refused.Load() != 1 {
		t.Fatalf("%+v", st)
	}
	x.at(t, x.now+5*60_000, 100) // within the cool-down
	x.entry(t, &strat.EnterReq{Tag: "q", Amount: 0.1, Short: true})
	st = x.reviewSettled(t, 4)
	if st.Skipped[reviewStandQuota] != 1 || review.calls() != 3 {
		t.Fatalf("%d calls %+v", review.calls(), st)
	}
	provider.used.Store(0) // the next window of the provider
	x.tick(t)
	if size, why := x.try(t, "after", false); size != 1 || why != "" {
		t.Fatalf("paper trading changed: %v %q %+v", size, why, x.s.Status())
	}
}

func TestAdviceReviewStandsDown(t *testing.T) {
	x := newAdviceRun(t, config.AdviceShadow, reviewing(func(a *config.AIAdviceConfig) { a.Review.ExitsEvery = "" }))
	review := x.bindReview(t)
	x.reviewedEntry(t, 1, false) // no posture yet
	if st := x.reviewStatus(t); st.Skipped[reviewStandMissing] != 1 || review.calls() != 0 {
		t.Fatalf("%+v", st)
	}
	x.tick(t)
	x.model.set(func(context.Context) (advice.Reply, error) { return advice.Reply{}, errors.New("down") })
	x.tick(t) // the posture stays in force, but its question has to be asked again
	if st := x.reviewedEntry(t, 2, true); st.Skipped[reviewStandFailing] != 1 || review.calls() != 0 {
		t.Fatalf("%+v", st)
	}
	// a refusal of the postures for their rate keeps reviews quiet after the postures are well again
	x.model.set(func(context.Context) (advice.Reply, error) { return advice.Reply{}, errQuota })
	x.tick(t)
	x.model.set(says(answerNormal))
	x.tick(t)
	x.at(t, x.now+60_000, 100)
	x.entry(t, &strat.EnterReq{Tag: "q", Amount: 0.1})
	if st := x.reviewSettled(t, 3); st.Skipped[reviewStandQuota] == 0 && st.Skipped[reviewSkipRate] == 0 || review.calls() != 0 {
		t.Fatalf("%d calls %+v", review.calls(), st)
	}
	x.now += reviewQuotaCooldown.Milliseconds()
	if st := x.reviewedEntry(t, 4, true); st.OK != 1 || review.calls() != 1 {
		t.Fatalf("%d calls %+v", review.calls(), st)
	}
}

// A review waits for a round of postures to end, and one under way is cancelled when the postures get into trouble.
func TestAdviceReviewGivesWayToPostures(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, reviewing(func(a *config.AIAdviceConfig) { a.Review.ExitsEvery, a.Review.Deadline = "", "60s" }))
	review := x.bindReview(t)
	x.tick(t)
	release := make(chan struct{})
	x.model.set(func(ctx context.Context) (advice.Reply, error) { <-release; return says(answerNormal)(ctx) })
	x.s.trigger()
	x.entry(t, &strat.EnterReq{Tag: "a", Amount: 1})
	time.Sleep(100 * time.Millisecond)
	if review.calls() != 0 {
		t.Fatal("asked while a round was running")
	}
	close(release)
	if st := x.reviewSettled(t, 1); st.OK != 1 || review.calls() != 1 {
		t.Fatalf("%+v", st)
	}
	cancelled := make(chan struct{})
	review.set(func(ctx context.Context) (advice.Reply, error) {
		<-ctx.Done()
		close(cancelled)
		return advice.Reply{}, ctx.Err()
	})
	x.at(t, x.now+61*60_000, 100)
	x.entry(t, &strat.EnterReq{Tag: "b", Amount: 1, Short: true})
	waitFor(t, "the second review", 5*time.Second, func() bool { return review.calls() == 2 })
	x.model.set(func(context.Context) (advice.Reply, error) { return advice.Reply{}, errors.New("down") })
	x.tick(t)
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("the review under way was not cancelled")
	}
	st := x.reviewSettled(t, 2)
	if st.Skipped[reviewStandFailing]+st.Skipped[reviewStandRound] != 1 || st.Failed != 0 || st.Breaker != "" {
		t.Fatalf("%+v", st)
	}
}

func entryOf(t *testing.T, user string) map[string]any {
	t.Helper()
	var msg struct {
		Data struct {
			Account struct {
				Entry    map[string]any `json:"entry"`
				Position map[string]any `json:"position"`
			} `json:"account"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(user), &msg); err != nil {
		t.Fatal(err)
	}
	if msg.Data.Account.Entry != nil {
		return msg.Data.Account.Entry
	}
	if msg.Data.Account.Position != nil {
		return msg.Data.Account.Position
	}
	t.Fatalf("neither entry nor position in %s", user)
	return nil
}

func (m *scriptedModel) last(t *testing.T) map[string]any {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	return entryOf(t, m.users[len(m.users)-1])
}

// The model is told the size the order really has, and is asked whatever a shadow posture would have said.
func TestAdviceReviewDescribesTheRealOrder(t *testing.T) {
	for _, c := range []struct {
		mode, posture string
		ratio         float64
		would         any
	}{
		{config.AdviceShadow, answerHalf, 1, 0.5},
		{config.AdviceShadow, answerNoNew, 1, 0.0},
		{config.AdvicePaper, answerHalf, 0.5, nil},
	} {
		x := newAdviceRun(t, c.mode, reviewing(func(a *config.AIAdviceConfig) { a.Review.ExitsEvery = "" }))
		review := x.bindReview(t)
		x.model.set(says(c.posture))
		x.tick(t)
		x.entry(t, &strat.EnterReq{Tag: "a", Amount: 1})
		x.reviewed(t, 1)
		entry := review.last(t)
		if entry["posture_ratio"] != c.ratio || entry["hypothetical_posture_ratio"] != c.would || entry["positions_on_instrument"] != 0.0 {
			t.Errorf("%s: %v", c.mode, entry)
		}
	}
}

// Every entry that is left out is counted with a reason.
func TestAdviceReviewCountsWhatItLeavesOut(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, reviewing(func(a *config.AIAdviceConfig) { a.Review.ExitsEvery = "" }))
	review := x.bindReview(t)
	x.model.set(says(answerNoNew))
	x.tick(t)
	x.try(t, "refused", false)
	if st := x.reviewStatus(t); st.Skipped[reviewSkipBlocked] != 1 || st.SkippedByKind["entry_review"][reviewSkipBlocked] != 1 {
		t.Fatalf("%+v", st)
	}
	// an entry that never becomes an order
	x.model.set(says(answerNormal))
	x.tick(t)
	x.try(t, "never ordered", false)
	x.now += reviewNamedKeep.Milliseconds()
	x.rt.Clock.SetTimeMS(x.now)
	if st := x.reviewStatus(t); st.Skipped[reviewSkipNoOrder] != 1 || review.calls() != 0 {
		t.Fatalf("%+v", st)
	}

	// pushed postures call no model: without one in force the entry is still reviewed, and says so
	y := newAdviceRun(t, config.AdviceShadow, reviewing(func(a *config.AIAdviceConfig) {
		a.Review.ExitsEvery, a.Posture.Source = "", config.PosturePush
	}))
	review = y.bindReview(t)
	y.entry(t, &strat.EnterReq{Tag: "a", Amount: 1})
	y.reviewed(t, 1)
	if entry := review.last(t); entry["posture"] != "none" || entry["posture_ratio"] != 1.0 {
		t.Fatal(entry)
	}
}

// A reviewer that cannot be built leaves the postures as they are.
func TestAdviceReviewThatCannotStart(t *testing.T) {
	for _, mode := range []string{config.AdvicePaper, config.AdviceShadow} {
		x := newAdviceRun(t, mode, reviewing(func(a *config.AIAdviceConfig) { a.Review.Model = "no-such-entry" }))
		x.bindReview(t)
		x.tick(t)
		x.entry(t, &strat.EnterReq{Tag: "a", Amount: 1})
		st := x.s.Status()
		if st.Failed != "" || st.Review == nil || !strings.Contains(st.Review.Unavailable, "review.model") || x.model.calls() != 1 {
			t.Fatalf("%s: %+v %+v", mode, st, st.Review)
		}
	}
}

func TestAdviceReviewOwnModelEntry(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, reviewing(nil))
	x.bindReview(t)
	cfg := adviceTestConfig(config.AdvicePaper, reviewing(func(a *config.AIAdviceConfig) { a.Review.Model = "second" }))
	entry := *cfg.LLMModels[cfg.AIAdvice.Model]
	cfg.LLMModels["second"] = &entry
	other := &scriptedModel{reply: says(reviewSkipAll)}
	r, err := newAdviceReviewer(x.s, x.rt, cfg, other)
	if err != nil {
		t.Fatal(err)
	}
	x.s.gate.review = r
	x.tick(t)
	x.entry(t, &strat.EnterReq{Tag: "a", Amount: 1})
	x.reviewed(t, 1)
	recs, err := x.s.Store().List(context.Background(), advice.Query{Kind: advice.KindEntry})
	if err != nil || len(recs) != 1 || recs[0].ModelEntry != "second" || other.calls() != 1 {
		t.Fatalf("%+v %v", recs, err)
	}
}

// What was still held and the price are read when the answer is there, not when the question was asked.
func TestAdviceReviewReadsThePositionAgain(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, reviewing(func(a *config.AIAdviceConfig) { a.Review.Entries = false }))
	review := x.bindReview(t)
	x.tick(t)
	x.entry(t, &strat.EnterReq{Tag: "a", Amount: 1})
	x.at(t, x.now+3600_000+60_000, 105)
	release := make(chan struct{})
	review.set(func(ctx context.Context) (advice.Reply, error) { <-release; return says(reviewExitAll)(ctx) })
	x.s.reviewer.tick()
	waitFor(t, "the question", 5*time.Second, func() bool { return review.calls() == 1 })
	if best := review.last(t)["best_ratio"].(float64); best > 1 {
		t.Fatalf("the open bar was read: %v", best)
	}
	x.at(t, x.now+1000, 111)
	if err := engine.Of(x.job).SubmitExit(&strat.ExitReq{Tag: "p", ExitRate: 0.5, Dirt: core.OdDirtLong}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := x.manager.ProcessOrders(x.job); err != nil {
		t.Fatal(err)
	}
	close(release)
	rows := x.reviewed(t, 1)
	if rows[0].Held != 0.5 || rows[0].Quote != 111 {
		t.Fatalf("%+v", rows[0])
	}
}

func TestAdviceReviewAfterAClockCorrection(t *testing.T) {
	x := newAdviceRun(t, config.AdviceShadow, reviewing(func(a *config.AIAdviceConfig) {
		a.Review.Entries, a.Review.ExitsEvery, a.Posture.Source = false, "15m", config.PosturePush
	}))
	review := x.bindReview(t)
	x.entry(t, &strat.EnterReq{Tag: "a", Amount: 1})
	good := x.now
	x.at(t, good+5*24*3600_000, 100) // the clock runs five days ahead
	x.s.reviewer.tick()
	x.reviewed(t, 1)
	x.now = good + 3600_000
	x.rt.Clock.SetTimeMS(x.now)
	for range 8 {
		x.at(t, x.now+16*60_000, 100)
		x.s.reviewer.tick()
		x.reviewSettled(t, x.reviewStatus(t).Eligible)
	}
	defer func() {
		if t.Failed() {
			t.Logf("%d calls %+v", review.calls(), x.reviewStatus(t))
		}
	}()
	waitFor(t, "reviews after the correction", 5*time.Second, func() bool { return review.calls() >= 3 })
}

func TestAdviceReviewSharesAndDeadlines(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, reviewing(func(a *config.AIAdviceConfig) {
		a.Review.ExitsEvery, a.Review.Deadline, a.Review.Budget.CallsPerDay = "", "60s", 1000
	}))
	review := x.bindReview(t)
	x.tick(t)
	// positions may use 60% of what is open of the budget
	end := int64(adviceT0 + adviceDayMS - 1)
	entry, why := x.s.reviewer.allowance(context.Background(), end, false)
	position, whyPosition := x.s.reviewer.allowance(context.Background(), end, true)
	if why != "" || whyPosition != "" || entry.CallsPerDay != 1000 || position.CallsPerDay != 600 {
		t.Fatal(entry, position, why, whyPosition)
	}
	// the answer about an entry is not waited for past the next close of its bar
	x.at(t, adviceT0+3600_000-10_000, 100)
	ask := engine.AdviceAsk{AdviceSubject: engine.AdviceSubject{Policy: "legacy", Instrument: x.s.gate.postures([]string{"legacy"}, x.now)[0].Instrument,
		TimeFrame: "1h", BarMS: adviceT0, NowMS: x.now}, AdviceEntry: strat.AdviceEntry{Price: 100}}
	ask.Instrument = adviceInstrument(x.rt, x.job.Ins)
	pass := strat.AdviceGate{Act: strat.AdvicePass, Ratio: 1}
	// two questions with the same key are told apart
	x.s.reviewer.name("one", ask, &strat.EnterReq{Tag: "s"}, pass, true)
	x.s.reviewer.name("two", ask, &strat.EnterReq{Tag: "s"}, pass, true)
	x.s.reviewer.mu.Lock()
	first, second := x.s.reviewer.named["one"].seq, x.s.reviewer.named["two"].seq
	x.s.reviewer.mu.Unlock()
	if first != 0 || second != 1 {
		t.Fatal(first, second)
	}
	x.s.reviewer.ordered("one", advice.OrderRef{ID: "1", HistoryKey: "k"})
	x.reviewed(t, 1)
	recs, err := x.s.Store().List(context.Background(), advice.Query{Kind: advice.KindEntry})
	if err != nil || len(recs) != 1 || recs[0].ExpiresAtMS != adviceT0+3600_000 || review.calls() != 1 {
		t.Fatalf("%+v %v", recs, err)
	}
	// the usage in the status is this bot's, the limits are everyone's
	other := recs[0]
	other.ID, other.Identity, other.Status = "01ZZZZZZZZZZZZZZZZZZZZZZZZ", `["other","default"]`, "pending"
	if err := x.s.Store().Begin(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	if st := x.reviewStatus(t); st.Usage.Calls != 1 || st.SharedUsage.Calls != 2 {
		t.Fatalf("%+v", st)
	}
}

// A panic on the way to a question costs that question only.
func TestAdviceReviewSurvivesPanics(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, reviewing(func(a *config.AIAdviceConfig) { a.Review.ExitsEvery = "" }))
	review := x.bindReview(t)
	x.tick(t)
	var broken atomic.Bool
	broken.Store(true)
	x.s.snapshots.bars = func(ctx context.Context, ins *orm.Instrument, tf string, end int64, limit int) ([]*orm.DataSeries, error) {
		if broken.Load() {
			panic("broken bars")
		}
		return fakeBars(ctx, ins, tf, end, limit)
	}
	for i := range reviewWorkers + 1 {
		x.reviewedEntry(t, int64(i+1), i%2 == 0)
	}
	broken.Store(false)
	st := x.reviewedEntry(t, reviewWorkers+2, false)
	if st.OK != 1 || st.Skipped[reviewSkipPanic] != reviewWorkers+1 || review.calls() != 1 {
		t.Fatalf("%+v %s", st, strconv.Itoa(review.calls()))
	}
}
