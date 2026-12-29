package opt

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

// reviewStrat enters long with a stop whenever it is flat and leaves after 8 bars.
const reviewStrat = "offline_review:basic"

// reviewCloses is the newest close of each symbol, as reviewStrat saw it.
var reviewCloses sync.Map

func init() {
	strat.AddStratGroup("offline_review", map[string]strat.FuncMakeStrat{"basic": func(*config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{Spec: strat.Spec{WarmupNum: 20}, Handlers: strat.Handlers{OnBar: func(s *strat.StratJob) {
			orders := s.Orders().List(strat.Both)
			reviewCloses.Store(s.Ins.Symbol, s.Env.Close.Get(0))
			if len(orders) == 0 {
				_ = s.Enter(strat.Long, strat.Tag("in"), strat.StopLoss(s.Env.Close.Get(0)*0.95))
			} else if s.NowMS()-orders[0].RealEnterMS() >= 8*offTFMS {
				_ = s.Exit(strat.Tag("aged"))
			}
		}}}
	}})
}

func applying(path string, change ...func(*config.Config)) func(*config.Config) {
	return replaying(path, append([]func(*config.Config){func(cfg *config.Config) {
		cfg.AIAdvice.Posture.Source = config.PostureOff
		cfg.AIAdvice.Review = config.AIAdviceReview{Apply: true, Entries: true, ExitsEvery: "4h"}
	}}, change...)...)
}

// recordReviews runs the backtest once, asking the real engine about every entry and every third bar of a position and
// recording the answers before the replay looks them up. The answers go through every action in turn.
func recordReviews(t *testing.T, mode advice.Mode) (*offlineRun, string) {
	t.Helper()
	return recordReviewsOf(t, reviewStrat, mode, nil)
}

// recordReviewsOf is recordReviews of a strategy; position, when given, answers the n-th question about a position.
func recordReviewsOf(t *testing.T, strategy string, mode advice.Mode, position func(n int, price float64) string) (*offlineRun, string) {
	t.Helper()
	ctx, dir := context.Background(), t.TempDir()
	store, err := advice.OpenStore(ctx, filepath.Join(dir, "advice.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	var now atomic.Int64
	backend := &scriptedBackend{}
	decisions, err := advice.NewEngine(ctx, advice.Options{Backend: backend, Store: store, Mode: mode, ModelEntry: "advisor",
		PostureTTL: adviceTTL, Budget: advice.Budget{CallsPerDay: 1e6, TokensPerDay: 1e12}, Clock: func() time.Time { return time.UnixMilli(now.Load()) }})
	if err != nil {
		t.Fatal(err)
	}
	bt, btErr := newOfflineBackTest(t, strategy, applying(emptyRecording(t)))
	if btErr != nil {
		t.Fatal(btErr)
	}
	reviews := bt.advice.reviews
	asked := 0
	ask := func(pt advice.Point, b advice.Bounds, position map[string]any, answer string) {
		now.Store(pt.BarEndMS)
		backend.text = answer
		prompt, _ := advice.PromptFor(pt.Kind)
		rec, _ := decisions.Ask(ctx, pt, prompt, advice.Snapshot{AsOfMS: pt.BarEndMS, Account: map[string]any{"position": position}},
			b, time.UnixMilli(pt.BarEndMS).Add(20*time.Second))
		if rec.Status != advice.StatusOK {
			t.Fatal(rec.Status, rec.Error)
		}
		if err := reviews.add(rec); err != nil {
			t.Fatal(err)
		}
	}
	number := func(v float64) string { return strconv.FormatFloat(v, 'f', 6, 64) }
	reviews.entryAsked = func(p reviewEntryPoint, a engine.AdviceAsk, req *strat.EnterReq) {
		asked++
		answer := []string{`{"action":"accept"`, `{"action":"skip"`, `{"action":"reduce","ratio":0.5`,
			`{"action":"accept","stop_price":` + number(a.StopPrice+(a.Price-a.StopPrice)/2)}[asked%4] + `,"confidence":0.7,"reason":"r"}`
		ask(advice.Point{Kind: advice.KindEntry, Policy: p.policy, Account: "default", Instrument: p.instrument, TimeFrame: p.timeframe,
			BarEndMS: p.barMS, Tag: p.tag, Side: p.side, Seq: p.seq},
			advice.Bounds{Side: p.side, RefPrice: a.Price, HasStop: true, StopPrice: a.StopPrice, MinGap: 0.001}, nil, answer)
	}
	reviews.positionsDue = func(sub engine.AdviceSubject, orders []engine.ReviewOrder) {
		bar := sub.BarMS - offTFMS
		if len(orders) != 1 || orders[0].EnterMS == 0 || (bar/offTFMS)%3 != 0 {
			return
		}
		asked++
		value, _ := reviewCloses.Load(sub.Instrument[strings.Index(sub.Instrument, config.PairLabelSep)+len(config.PairLabelSep):])
		price := value.(float64)
		answer := []string{`{"action":"hold"`, `{"action":"reduce","ratio":0.5`, `{"action":"exit"`,
			`{"action":"tighten_stop","stop_price":` + number(price*0.97)}[asked/2%4] + `,"confidence":0.7,"reason":"r"}`
		if position != nil {
			answer = position(asked, price)
		}
		ask(advice.Point{Kind: advice.KindExit, Policy: sub.Policy, Account: "default", Instrument: sub.Instrument, TimeFrame: sub.TimeFrame,
			BarEndMS: bar, Tag: orders[0].EnterTag, Side: advice.SideLong, Seq: asked},
			advice.Bounds{Side: advice.SideLong, RefPrice: price, NoStop: true, MinGap: 0.001},
			map[string]any{"entry_bar_ms": orders[0].EnterMS - orders[0].EnterMS%offTFMS}, answer)
	}
	if err := bt.RunContext(ctx); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "recording.jsonl")
	var out bytes.Buffer
	if err := store.Export(ctx, &out, advice.Query{Account: "default"}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, out.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	return &offlineRun{bt: bt, dir: bt.OutDir, orders: bt.historyOrders()}, path
}

// The answers of a recording are applied again at the same bars; without review.apply the run is the plain one.
func TestReviewRecordingReplaysApplied(t *testing.T) {
	recorded, path := recordReviews(t, advice.ModeShadow)
	replayed := runOffline(t, reviewStrat, applying(path))
	requireSameRun(t, replayed, recorded)
	rep := replayed.adviceReport(t)
	r := rep.Reviews
	if r == nil || r.Applied < 20 || r.Hit == 0 || r.Miss != 0 || r.Drifted != 0 || r.Unused != 0 || rep.ReviewsIgnored != 0 ||
		replayed.warning(DistAdviceReviewDiverged) != nil {
		t.Fatalf("%+v of %d records", r, rep.Records)
	}
	tags := map[string]int{}
	for _, od := range replayed.orders {
		tags[od.ExitTag]++
	}
	if tags["ai_review"] == 0 || tags["aged"] == 0 {
		t.Fatal("exit tags", tags)
	}
	plain := runOffline(t, reviewStrat, nil)
	ignored := runOffline(t, reviewStrat, applying(path, func(cfg *config.Config) {
		cfg.AIAdvice.Review.Apply, cfg.AIAdvice.Propose.Enabled = false, true // without postures something else has to act
	}))
	requireSameRun(t, ignored, plain)
	if got := ignored.adviceReport(t); got.Reviews != nil || got.ReviewsIgnored != rep.Records {
		t.Fatalf("%+v", got)
	}
	if bytes.Equal(plain.equity(t), replayed.equity(t)) {
		t.Fatal("applying the reviews changed nothing")
	}
	// a policy that opts out is left as it is
	out := runOffline(t, reviewStrat, applying(path, func(cfg *config.Config) { cfg.Policies[0].NoReviewApply = true }))
	requireSameRun(t, out, plain)
}

// A run that differs from the recorded one says so.
func TestReviewReplayDiverged(t *testing.T) {
	_, path := recordReviews(t, advice.ModePaper) // records without the effect a paper run would have marked
	replayed := runOffline(t, reviewStrat, applying(path))
	var rep AdviceReport
	if err := json.Unmarshal(replayed.file(t, AdviceFile), &rep); err != nil {
		t.Fatal(err)
	}
	if rep.Reviews.Drifted == 0 || replayed.warning(DistAdviceReviewDiverged) == nil {
		t.Fatalf("%+v", rep.Reviews)
	}
	empty := runOffline(t, reviewStrat, applying(emptyRecording(t)))
	if r := empty.adviceReport(t).Reviews; r.Miss == 0 || r.Applied != 0 || empty.warning(DistAdviceReviewDiverged) == nil {
		t.Fatalf("%+v", r)
	}
}
