package opt

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/biz/aientry"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

// proposeStrat asks for an entry on every bar without a position, enters what it is given and leaves after 8 bars.
const proposeStrat = "offline_ai:basic"

const (
	proposeSizeRate = 0.8
	proposeMaxDist  = 0.05
)

// proposeFactShift changes the facts of proposeStrat, so that a recording no longer answers it.
var proposeFactShift atomic.Int64

func init() {
	strat.AddStratGroup("offline_ai", map[string]strat.FuncMakeStrat{"basic": func(*config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{Spec: strat.Spec{WarmupNum: 60}, Handlers: strat.Handlers{
			OnBar: func(s *strat.StratJob) {
				orders := s.Orders().List(strat.Both)
				if len(orders) > 0 {
					if s.NowMS()-orders[0].RealEnterMS() >= 8*offTFMS {
						_ = s.Exit(strat.Tag("aged"))
					}
					return
				}
				c := s.Env.Close
				s.Propose(strat.ProposeSpec{Tag: "ai", SizeRate: proposeSizeRate, MinStopDist: 0.005, MaxStopDist: proposeMaxDist,
					Facts: map[string]float64{"last_step": c.Get(0)/c.Get(1) - 1, "shift": float64(proposeFactShift.Load())}})
			},
			OnProposal: func(s *strat.StratJob, p *strat.Proposal) {
				if p.Action() != "none" {
					_ = s.EnterProposal(p)
				}
			},
		}}
	}})
}

// proposalModel answers from its input alone: it follows the last five bars, sometimes says none and sometimes
// breaks a rule.
type proposalModel struct{}

func (proposalModel) Call(_ context.Context, _, user string, _ json.RawMessage, _ int) (advice.Reply, error) {
	var msg struct {
		Bounds advice.Bounds `json:"bounds"`
		Data   struct {
			Market struct {
				Prices struct {
					Returns map[string]float64 `json:"return_over_bars"`
				} `json:"prices"`
			} `json:"market"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(user), &msg); err != nil {
		return advice.Reply{}, err
	}
	step := msg.Data.Market.Prices.Returns["5"]
	action, stop := "long", msg.Bounds.RefPrice*0.98
	if step < 0 {
		action, stop = "short", msg.Bounds.RefPrice*1.02
	}
	text := fmt.Sprintf(`{"action":%q,"ratio":0.5,"stop_price":%v,"confidence":0.6,"reason":"trend"}`, action, stop)
	switch digit := int(math.Abs(step)*1e6) % 10; digit {
	case 0, 1:
		text = `{"action":"none","confidence":0.5,"reason":"flat"}`
	case 2:
		text = fmt.Sprintf(`{"action":%q,"ratio":1,"stop_price":%v,"confidence":0.6,"reason":"far"}`, action, msg.Bounds.RefPrice*0.5)
	}
	return advice.Reply{Text: text, Model: "model-x", StopReason: "stop", InTokens: 10, OutTokens: 5, UsageKnown: true}, nil
}

func proposing(path string, change ...func(*config.Config)) func(*config.Config) {
	return replaying(path, append([]func(*config.Config){func(cfg *config.Config) {
		cfg.AIAdvice.Propose.Enabled = true
		cfg.AIAdvice.Posture.Source = config.PostureOff
	}}, change...)...)
}

// proposalAsker asks the real engine, which records the question.
type proposalAsker func(advice.Point, advice.Snapshot, advice.Bounds) advice.Record

// recordProposals runs the backtest once with a model behind the replay: every question is asked of the real engine,
// recorded and answered from the record. It returns the run and the exported recording.
func recordProposals(t *testing.T, change func(*config.Config), prepare ...func(*BackTest)) (*offlineRun, string) {
	t.Helper()
	return record(t, change, nil, prepare...)
}

// recordProposalsWith records as recordProposals does, with around deciding what is asked for each question.
func recordProposalsWith(t *testing.T, around func(proposalAsker, advice.Point, advice.Snapshot, advice.Bounds) advice.Record) string {
	t.Helper()
	_, path := record(t, proposing(emptyRecording(t)), around)
	return path
}

func record(t *testing.T, change func(*config.Config), around func(proposalAsker, advice.Point, advice.Snapshot, advice.Bounds) advice.Record,
	prepare ...func(*BackTest)) (*offlineRun, string) {
	t.Helper()
	ctx, dir := context.Background(), t.TempDir()
	store, err := advice.OpenStore(ctx, filepath.Join(dir, "advice.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	var now atomic.Int64
	now.Store(offStart)
	decisions, err := advice.NewEngine(ctx, advice.Options{Backend: proposalModel{}, Store: store, Mode: advice.ModePaper, ModelEntry: "advisor",
		PostureTTL: adviceTTL, Budget: advice.Budget{CallsPerDay: 1e6, TokensPerDay: 1e12}, Clock: func() time.Time { return time.UnixMilli(now.Load()) }})
	if err != nil {
		t.Fatal(err)
	}
	prompt, _ := advice.PromptFor(advice.KindPropose)
	bt, btErr := newOfflineBackTest(t, proposeStrat, change)
	if btErr != nil {
		t.Fatal(btErr)
	}
	for _, fn := range prepare {
		fn(bt)
	}
	var mu sync.Mutex
	bt.advice.answered = func(_ engine.ProposalQuestion, pt advice.Point, snap advice.Snapshot, _ advice.Frozen, b advice.Bounds) (advice.Record, advice.Match) {
		mu.Lock()
		defer mu.Unlock()
		pt.Account = "default"
		ask := func(pt advice.Point, snap advice.Snapshot, b advice.Bounds) advice.Record {
			now.Store(pt.BarEndMS)
			rec, _ := decisions.Ask(ctx, pt, prompt, snap, b, time.UnixMilli(pt.BarEndMS).Add(20*time.Second))
			return rec
		}
		if around != nil {
			return around(ask, pt, snap, b), advice.Exact
		}
		return ask(pt, snap, b), advice.Exact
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

// emptyRecording is an export without any decision.
func emptyRecording(t *testing.T) string {
	t.Helper()
	ctx, dir := context.Background(), t.TempDir()
	store, err := advice.OpenStore(ctx, filepath.Join(dir, "advice.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var out bytes.Buffer
	if err := store.Export(ctx, &out, advice.Query{}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "empty.jsonl")
	if err := os.WriteFile(path, out.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// A recording made with a model replays into byte-identical orders and equity, every time, with the bar callbacks
// in parallel or not; every order keeps the size and the stop the strategy allowed, at its fill.
func TestProposalReplayEqualsRecording(t *testing.T) {
	recorded, path := recordProposals(t, proposing(emptyRecording(t)))
	if len(recorded.orders) < 20 {
		t.Fatalf("only %d orders, the recording tests little", len(recorded.orders))
	}
	long, short := 0, 0
	for _, od := range recorded.orders {
		stop := od.GetStopLoss()
		if od.EnterTag != "ai" || stop == nil || od.Enter.Price == 0 {
			t.Fatalf("order %+v", od)
		}
		dir := 1.0
		if od.Short {
			dir, short = -1, short+1
		} else {
			long++
		}
		fill := od.Enter.Average
		if (fill-od.Enter.Price)*dir > 1e-9 {
			t.Fatalf("filled at %v, worse than the limit %v", fill, od.Enter.Price)
		}
		if dist := (od.Enter.Price - stop.Price) * dir / od.Enter.Price; !(dist > 0 && dist <= proposeMaxDist) {
			t.Fatalf("stop %v of an entry at %v", stop.Price, od.Enter.Price)
		}
		if dist := (fill - stop.Price) * dir / fill; dist > proposeMaxDist+1e-9 {
			t.Fatalf("stop %v of a fill at %v", stop.Price, fill)
		}
		// stake 500 x SizeRate 0.8 x ratio 0.5
		if cost := od.Enter.Amount * od.Enter.Price; cost > 500*proposeSizeRate*0.5+1e-6 {
			t.Fatalf("an entry of %v", cost)
		}
	}
	if long == 0 || short == 0 {
		t.Fatalf("%d long and %d short entries", long, short)
	}
	var reports []AdviceReport
	for _, parallel := range []bool{false, false, true} {
		bt, err := newOfflineBackTest(t, proposeStrat, proposing(path), core.WithParallelOnBar(parallel))
		if err == nil {
			err = bt.RunContext(context.Background())
		}
		if err != nil {
			t.Fatal(err)
		}
		run := &offlineRun{bt: bt, dir: bt.OutDir, orders: bt.historyOrders()}
		if !parallel {
			requireSameRun(t, run, recorded)
		}
		for _, file := range []string{"orders.csv"} {
			if !bytes.Equal(run.file(t, file), recorded.file(t, file)) {
				t.Fatalf("parallel %v: %s differs from the recording run", parallel, file)
			}
		}
		reports = append(reports, run.adviceReport(t))
		if w := run.warning(DistAdviceProposalMiss); w != nil {
			t.Fatal(w.Message)
		}
	}
	p := reports[0].Proposals
	if p == nil || p.Miss != 0 || p.Drifted != 0 || p.Hit == 0 || p.None == 0 || p.Entered != len(recorded.orders) ||
		!slices.Equal(reports[0].Models, []string{"model-x"}) {
		t.Fatalf("%+v %v", p, reports[0].Models)
	}
	for _, rep := range reports[1:] {
		if *rep.Proposals != *p {
			t.Fatalf("%+v and %+v", rep.Proposals, p)
		}
	}
}

// Other facts are another question: the recording does not answer it.
func TestProposalReplayMiss(t *testing.T) {
	_, path := recordProposals(t, proposing(emptyRecording(t)))
	proposeFactShift.Store(1)
	defer proposeFactShift.Store(0)
	err := offlineError(t, proposeStrat, proposing(path))
	if !strings.Contains(err.Short(), "no answer for this bar") {
		t.Fatal(err.Short())
	}
	run := runOffline(t, proposeStrat, proposing(path, blockOnMiss))
	p, w := run.adviceReport(t).Proposals, run.warning(DistAdviceProposalMiss)
	if len(run.orders) != 0 || p.Miss == 0 || p.Hit+p.Drifted+p.Entered != 0 || w == nil || w.Detail["misses"] != p.Miss {
		t.Fatalf("%d orders, %+v, %+v", len(run.orders), p, w)
	}
}

// A recording with questions the backtest never asks, and without one it does ask: the first is reported, the second
// fails the backtest under the default on_miss.
func TestProposalReplayAsksOtherBars(t *testing.T) {
	var asked int
	var skip, extra bool
	record := func() string {
		asked = 0
		return recordProposalsWith(t, func(ask proposalAsker, pt advice.Point, snap advice.Snapshot, b advice.Bounds) advice.Record {
			asked++
			if skip && asked == 3 {
				return advice.Record{} // the recorder never asked on this bar
			}
			if extra && asked == 3 {
				other := pt
				other.Instrument = "linear@EXTRA" // a question only the recorder had
				ask(other, snap, b)
			}
			return ask(pt, snap, b)
		})
	}
	extra = true
	run := runOffline(t, proposeStrat, proposing(record()))
	p, w := run.adviceReport(t).Proposals, run.warning(DistAdviceProposalUnused)
	if p.Unused != 1 || p.Miss != 0 || w == nil || w.Detail["unused"] != 1 || w.MessageZh == "" {
		t.Fatalf("%+v, %+v", p, w)
	}
	extra, skip = false, true
	if err := offlineError(t, proposeStrat, proposing(record())); !strings.Contains(err.Short(), "no answer for this bar") {
		t.Fatal(err.Short())
	}
}

// Without propose.enabled nothing of the recording is applied and the report says so.
func TestProposalReplayDisabled(t *testing.T) {
	_, path := recordProposals(t, proposing(emptyRecording(t)))
	run := runOffline(t, proposeStrat, proposing(path, func(cfg *config.Config) {
		cfg.AIAdvice.Propose.Enabled, cfg.AIAdvice.Review.Apply = false, true
	}))
	if len(run.orders) != 0 || run.adviceReport(t).Proposals != nil || run.warning(DistAdviceProposalsIgnored) == nil {
		t.Fatalf("%d orders, %+v", len(run.orders), run.adviceReport(t))
	}
}

// gapped opens every bar away from the close before it, by up to 4% either way.
func gapped(bt *BackTest) {
	db := bt.reportRuntimeDeps().Storage.TestDB.(*offlineDB)
	for _, bars := range db.bars {
		for i := 1; i < len(bars); i++ {
			b := &bars[i]
			b.Open = offRound(bars[i-1].Close * (1 + 0.01*float64(i%9-4)))
			b.High, b.Low = max(b.High, b.Open), min(b.Low, b.Open)
		}
	}
}

// With gaps between bars an entry still never fills worse than its limit, so its stop stays within the allowed
// distance at the fill.
func TestProposalFillBoundWithGaps(t *testing.T) {
	run, _ := recordProposals(t, proposing(emptyRecording(t)), gapped)
	filled, better, unfilled := 0, 0, 0
	for _, od := range run.orders {
		if od.Enter.Filled == 0 {
			unfilled++
			continue
		}
		filled++
		dir := 1.0
		if od.Short {
			dir = -1
		}
		fill, stop := od.Enter.Average, od.GetStopLoss()
		if fill != od.Enter.Price {
			better++
		}
		if (fill-od.Enter.Price)*dir > 1e-9 || stop == nil || (fill-stop.Price)*dir/fill > proposeMaxDist+1e-9 {
			t.Fatalf("limit %v filled at %v, stop %+v", od.Enter.Price, fill, stop)
		}
	}
	if filled < 20 || better == 0 {
		t.Fatalf("%d filled, %d better than the limit, %d unfilled: the gaps test little", filled, better, unfilled)
	}
}

// With a posture source the posture gates proposed entries like every other.
func TestProposalUnderPosture(t *testing.T) {
	for name, tc := range map[string]struct {
		posture string
		entries bool
	}{"normal": {normalJSON, true}, "no new": {noNewJSON, false}} {
		t.Run(name, func(t *testing.T) {
			path := recordAdvice(t, proposeStrat, offStart-adviceStep.Milliseconds(), offEnd, always(tc.posture))
			run, _ := recordProposals(t, replaying(path, func(cfg *config.Config) { cfg.AIAdvice.Propose.Enabled = true }))
			rep := run.adviceReport(t)
			if (len(run.orders) > 0) != tc.entries || rep.Proposals.Hit == 0 || rep.Proposals.Entered != len(run.orders) {
				t.Fatalf("%d orders, %+v", len(run.orders), rep.Proposals)
			}
			if !tc.entries && rep.Entries.ByReason[strat.RejectAdviceDirection] == 0 {
				t.Fatalf("%+v", rep.Entries)
			}
		})
	}
}

// A recorded stop is judged again under the price at entry.
func TestReplayedProposalUnderNewBounds(t *testing.T) {
	bounds := advice.Bounds{RefPrice: 100, MinStopDist: 0.01, MaxStopDist: 0.05}
	rec := advice.Record{Status: advice.StatusOK, ResponseText: `{"action":"long","ratio":0.5,"stop_price":97,"confidence":0.5,"reason":"x"}`}
	rec.Kind = advice.KindPropose
	_, verdict, err := advice.Validate(advice.KindPropose, []byte(rec.ResponseText), bounds)
	if err != nil {
		t.Fatal(err)
	}
	rec.Verdict = verdict
	if got := aientry.Answer(rec, bounds); got.Side != "long" || got.Ratio != 0.5 || got.Stop != 97 || got.Reason != "" {
		t.Fatalf("%+v", got)
	}
	for _, ref := range []float64{96, 97.5, 110} {
		b := bounds
		b.RefPrice = ref
		if got := aientry.Answer(rec, b); got.Side != "" || got.Reason == "" {
			t.Fatalf("at %v: %+v", ref, got)
		}
	}
}

// A recorded question whose answer never was in force opens nothing, and only the tickets an entry can still name
// are kept.
func TestProposalReplayNotInForceAndPruning(t *testing.T) {
	_, path := recordProposals(t, proposing(emptyRecording(t)))
	// without the entries the account differs from the recorded one, and later bars ask what was never recorded
	bt, err := newOfflineBackTest(t, proposeStrat, proposing(path, blockOnMiss))
	if err != nil {
		t.Fatal(err)
	}
	found := bt.advice.answered
	bt.advice.answered = func(q engine.ProposalQuestion, pt advice.Point, snap advice.Snapshot, f advice.Frozen, b advice.Bounds) (advice.Record, advice.Match) {
		rec, match := found(q, pt, snap, f, b)
		if match != advice.Miss {
			match = advice.NotInForce
		}
		return rec, match
	}
	if err := bt.RunContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	p := bt.advice.report.Proposals
	if len(bt.historyOrders()) != 0 || p.Entered != 0 || p.Hit+p.Drifted == 0 || p.None != p.Hit+p.Drifted {
		t.Fatalf("%d orders, %+v", len(bt.historyOrders()), p)
	}
	if jobs := bt.advice.window.Jobs(); jobs == 0 || len(bt.advice.proposals) > jobs*aientry.Kept {
		t.Fatalf("%d tickets of %d jobs", len(bt.advice.proposals), jobs)
	}
}

func TestProposalReplayReviewApplyWarns(t *testing.T) {
	for _, apply := range []bool{true, false} {
		run := runOffline(t, proposeStrat, proposing(emptyRecording(t), blockOnMiss, func(cfg *config.Config) { cfg.AIAdvice.Review.Apply = apply }))
		if (run.warning(DistAdviceReviewApplyIgnored) != nil) != apply {
			t.Fatal("apply", apply, run.warning(DistAdviceReviewApplyIgnored))
		}
	}
}
