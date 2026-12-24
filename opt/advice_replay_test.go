package opt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

const (
	adviceStep = 12 * time.Hour // interval of the recorded postures
	adviceTTL  = 13 * time.Hour
	normalJSON = `{"action":"normal","allow_long":true,"allow_short":true,"ratio":1,"confidence":0.7,"reason":"ok"}`
	noNewJSON  = `{"action":"no_new","allow_long":false,"allow_short":false,"ratio":0,"confidence":0.9,"reason":"risk"}`
	longJSON   = `{"action":"long_only","allow_long":true,"allow_short":false,"ratio":1,"confidence":0.6,"reason":"up"}`
)

func reduceJSON(ratio float64) string {
	return fmt.Sprintf(`{"action":"reduce","allow_long":true,"allow_short":true,"ratio":%v,"confidence":0.5,"reason":"thin"}`, ratio)
}

type scriptedBackend struct{ text string }

func (b *scriptedBackend) Call(context.Context, string, string, json.RawMessage, int) (advice.Reply, error) {
	if b.text == "" {
		return advice.Reply{}, errors.New("unreachable")
	}
	return advice.Reply{Text: b.text, Model: "model-x", StopReason: "stop", InTokens: 10, OutTokens: 5, UsageKnown: true}, nil
}

// recordAdvice makes a recording with the real engine and store: a posture of every instrument of the policy each
// adviceStep in [from, to). answer returns the model's text at a time, "" for a failed call. The run asks in shadow
// mode, the usual source of a recording.
func recordAdvice(t *testing.T, policy string, from, to int64, answer func(ms int64) string) string {
	t.Helper()
	ctx, dir := context.Background(), t.TempDir()
	store, err := advice.OpenStore(ctx, filepath.Join(dir, "advice.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	backend, now := &scriptedBackend{}, from
	engine, err := advice.NewEngine(ctx, advice.Options{Backend: backend, Store: store, Mode: advice.ModeShadow, ModelEntry: "claude",
		PostureTTL: adviceTTL, Budget: advice.Budget{CallsPerDay: 1000, TokensPerDay: 1e9}, Clock: func() time.Time { return time.UnixMilli(now) }})
	if err != nil {
		t.Fatal(err)
	}
	prompt, _ := advice.PromptFor(advice.KindPosture)
	for ; now < to; now += adviceStep.Milliseconds() {
		backend.text = answer(now)
		pt := advice.Point{Kind: advice.KindPosture, Policy: policy, Account: "default", Instrument: advice.AllInstruments, BarEndMS: now}
		snap := advice.Snapshot{AsOfMS: now, Market: map[string]any{"returns": []float64{0.01}}}
		rec, _ := engine.Ask(ctx, pt, prompt, snap, advice.Bounds{}, time.UnixMilli(now).Add(time.Minute))
		if (rec.Status == advice.StatusOK) != (backend.text != "") {
			t.Fatalf("recorded %s %s", rec.Status, rec.Error)
		}
	}
	path := filepath.Join(dir, "recording.jsonl")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err = store.Export(ctx, file, advice.Query{Account: "default"}); err != nil {
		t.Fatal(err)
	}
	return path
}

func always(text string) func(int64) string { return func(int64) string { return text } }

func replaying(path string, change ...func(*config.Config)) func(*config.Config) {
	return func(cfg *config.Config) {
		cfg.AIAdvice = &config.AIAdviceConfig{Mode: config.AdviceReplay, Replay: config.AIAdviceReplay{File: path}}
		for _, fn := range change {
			fn(cfg)
		}
	}
}

func blockOnMiss(cfg *config.Config) { cfg.AIAdvice.Replay.OnMiss = config.AdviceMissBlock }

func (r *offlineRun) adviceReport(t *testing.T) AdviceReport {
	t.Helper()
	rep := AdviceReport{}
	if err := json.Unmarshal(r.file(t, AdviceFile), &rep); err != nil {
		t.Fatal(err)
	}
	return rep
}

func (r *offlineRun) warning(code string) *DistortionWarning {
	for i := range r.bt.DistortionWarnings {
		if w := &r.bt.DistortionWarnings[i]; w.Code == code {
			return w
		}
	}
	return nil
}

func orderKey(od *ormo.InOutOrder) string {
	return fmt.Sprintf("%d %v %d", od.Sid, od.Short, od.EnterAt)
}

func offlineError(t *testing.T, strategy string, change func(*config.Config)) *errs.Error {
	t.Helper()
	bt, err := newOfflineBackTest(t, strategy, change)
	if err == nil {
		err = bt.RunContext(context.Background())
	}
	if err == nil {
		t.Fatal("the backtest did not fail")
	}
	return err
}

// A recording that lets everything through leaves every order and the equity as they are without advice.
func TestReplayOfNormalPosturesEqualsOff(t *testing.T) {
	for _, name := range offStrategies {
		t.Run(offName(name), func(t *testing.T) {
			path := recordAdvice(t, name, offStart-adviceStep.Milliseconds(), offEnd, always(normalJSON))
			off, on := runOffline(t, name, nil), runOffline(t, name, replaying(path))
			requireSameRun(t, on, off)
			rep := on.adviceReport(t)
			if e := rep.Entries; e.Hit == 0 || e.Passed != e.Hit || e.Miss+e.Gap+e.Scaled+e.ScaledRefused+e.Blocked != 0 {
				t.Fatalf("entries %+v", e)
			}
			if !strings.HasPrefix(rep.FileHash, "sha256:") || !slices.Equal(rep.Models, []string{"model-x"}) || rep.OnMiss != config.AdviceMissError ||
				rep.BeforeModelCutoff != nil || rep.LatencyMS.Count != rep.Records || on.warning(DistAdviceReplayPartial) != nil {
				t.Fatalf("report %+v", rep)
			}
			if _, err := os.Stat(filepath.Join(off.dir, AdviceFile)); !os.IsNotExist(err) {
				t.Fatalf("a run without advice wrote %s", AdviceFile)
			}
		})
	}
}

// no_new opens nothing from then on, and the position that is open still leaves at its stop, at the same price.
func TestReplayNoNewKeepsExits(t *testing.T) {
	const name = "examples:session_breakout"
	off := runOffline(t, name, nil)
	var held *ormo.InOutOrder
	for _, od := range off.orders[len(off.orders)/3:] {
		if od.ExitTag == core.ExitTagStopLoss && od.ExitAt-od.EnterAt > 3*offTFMS {
			held = od
			break
		}
	}
	if held == nil {
		t.Fatal("no order that is stopped out later")
	}
	stopAt := held.EnterAt + offTFMS
	from := stopAt - 40*adviceStep.Milliseconds()
	path := recordAdvice(t, name, from, offEnd, func(ms int64) string {
		if ms >= stopAt {
			return noNewJSON
		}
		return normalJSON
	})
	on := runOffline(t, name, replaying(path, blockOnMiss))
	want := map[string]*ormo.InOutOrder{}
	for _, od := range off.orders {
		want[orderKey(od)] = od
	}
	found := false
	for _, od := range on.orders {
		if od.EnterAt >= stopAt {
			t.Fatalf("opened after no_new: %s", orderKey(od))
		}
		ref := want[orderKey(od)]
		if ref == nil || ref.ExitAt != od.ExitAt || ref.ExitTag != od.ExitTag || ref.Exit.Average != od.Exit.Average || ref.Enter.Filled != od.Enter.Filled {
			t.Fatalf("order %s changed: %+v", orderKey(od), od)
		}
		found = found || orderKey(od) == orderKey(held)
	}
	if !found {
		t.Fatal("the order held across no_new is missing")
	}
	rep := on.adviceReport(t)
	if rep.Entries.ByReason[strat.RejectAdviceDirection] == 0 || on.bt.RejectCounts[strat.RejectAdviceDirection] != rep.Entries.ByReason[strat.RejectAdviceDirection] {
		t.Fatalf("report %+v, rejects %v", rep.Entries, on.bt.RejectCounts)
	}
}

func TestReplayReducesSize(t *testing.T) {
	const name = "examples:session_breakout"
	off := runOffline(t, name, nil)
	half := runOffline(t, name, replaying(recordAdvice(t, name, offStart-adviceStep.Milliseconds(), offEnd, always(reduceJSON(0.5)))))
	want := map[string]float64{}
	for _, od := range off.orders {
		want[orderKey(od)] = od.Enter.Filled
	}
	if len(half.orders) != len(off.orders) {
		t.Fatalf("%d orders, %d at full size", len(half.orders), len(off.orders))
	}
	for _, od := range half.orders {
		full := want[orderKey(od)]
		if got := od.Enter.Filled; !(got <= full/2+0.0005) || got < full/2-0.0015 {
			t.Fatalf("%s: %v of %v", orderKey(od), got, full)
		}
	}
	if e := half.adviceReport(t).Entries; e.Scaled+e.ScaledRefused != e.Hit || e.Scaled < len(off.orders) || e.Hit < len(off.orders) {
		t.Fatalf("entries %+v", e)
	}
	// below the minimum order the entry is refused the way it always is
	tiny := runOffline(t, name, replaying(recordAdvice(t, name, offStart-adviceStep.Milliseconds(), offEnd, always(reduceJSON(0.001)))))
	below := 0
	for reason, n := range tiny.bt.RejectCounts {
		if strings.HasPrefix(reason, "below_") {
			below += n
		}
	}
	if e := tiny.adviceReport(t).Entries; len(tiny.orders) != 0 || below != e.ScaledRefused || below == 0 || e.Scaled != 0 {
		t.Fatalf("%d orders, rejects %v, entries %+v", len(tiny.orders), tiny.bt.RejectCounts, e)
	}
	if tiny.warning(DistRejectHeavy) != nil {
		t.Fatal("entries that advice made too small counted as refusals of the market")
	}
}

func TestReplayLongOnlyBlocksShorts(t *testing.T) {
	const name = "examples:ma_cross"
	run := runOffline(t, name, replaying(recordAdvice(t, name, offStart-adviceStep.Milliseconds(), offEnd, always(longJSON))))
	for _, od := range run.orders {
		if od.Short {
			t.Fatalf("short order %s", orderKey(od))
		}
	}
	if e := run.adviceReport(t).Entries; e.Passed == 0 || e.Blocked == 0 || e.Blocked != e.ByReason[strat.RejectAdviceDirection] {
		t.Fatalf("entries %+v", e)
	}
	if run.warning(DistRejectHeavy) != nil {
		t.Fatal("entries refused by advice counted as refusals of the market")
	}
}

// Recorded failures and expired postures refuse entries as they did then, also at the edges of the recording.
func TestReplayGapBlocks(t *testing.T) {
	const name = "examples:ma_cross"
	mid, late := offStart+400*offTFMS, offStart+900*offTFMS
	path := recordAdvice(t, name, offStart-adviceStep.Milliseconds(), offEnd, func(ms int64) string {
		if ms < mid || ms >= late {
			return ""
		}
		return normalJSON
	})
	run := runOffline(t, name, replaying(path, blockOnMiss))
	if len(run.orders) == 0 {
		t.Fatal("no orders at all")
	}
	for _, od := range run.orders {
		if od.EnterAt < mid || od.EnterAt >= late+adviceTTL.Milliseconds() {
			t.Fatalf("order %s in a gap", orderKey(od))
		}
	}
	e := run.adviceReport(t).Entries
	// the last question is up to one step before the end of the run; only later entries are not covered
	if e.ByReason[strat.RejectAdviceStale] < 20 || e.Gap != e.ByReason[strat.RejectAdviceStale] || e.Miss > 3 {
		t.Fatalf("entries %+v", e)
	}
	if w := run.warning(DistAdviceReplayGaps); w == nil || w.Severity != SevHigh || w.Detail["entryGaps"] != e.Gap {
		t.Fatalf("warning %+v", w)
	}
}

func TestReplayMiss(t *testing.T) {
	const name = "examples:ma_cross"
	end := offStart + 500*offTFMS
	path := recordAdvice(t, name, offStart-adviceStep.Milliseconds(), end, always(normalJSON))

	msg := offlineError(t, name, replaying(path)).Short()
	for _, part := range []string{"recording covers 2023-12-31 12:00:00Z to 2024-01-2", "test_linear@", "examples:ma_cross", "needs a posture at 2024-01-2", "on_miss: block"} {
		if !strings.Contains(msg, part) {
			t.Fatalf("%q is not in: %s", part, msg)
		}
	}

	off, run := runOffline(t, name, nil), runOffline(t, name, replaying(path, blockOnMiss))
	rep := run.adviceReport(t)
	w := run.warning(DistAdviceReplayPartial)
	if rep.Entries.Miss == 0 || rep.Entries.ByReason[strat.RejectAdviceMiss] != rep.Entries.Miss || rep.FirstMissMS < end || w == nil || w.Severity != SevHigh {
		t.Fatalf("report %+v, warning %+v", rep, w)
	}
	covered := 0
	for _, od := range off.orders {
		if od.EnterAt < rep.RecordedMS[1] {
			covered++
		}
	}
	if len(run.orders) != covered {
		t.Fatalf("%d orders, %d in the recorded time without advice", len(run.orders), covered)
	}
	if !strings.Contains(string(run.file(t, "detail.json")), DistAdviceReplayPartial) || !strings.Contains(string(run.file(t, "run_card.json")), DistAdviceReplayPartial) {
		t.Fatal("the report files do not flag the misses")
	}
}

// The live modes do nothing in a backtest, so the configuration of a paper account can be tested as it is.
func TestBacktestIgnoresLiveModes(t *testing.T) {
	const name = "examples:session_breakout"
	off := runOffline(t, name, nil)
	for _, mode := range []string{config.AdviceShadow, config.AdvicePaper} {
		run := runOffline(t, name, func(cfg *config.Config) { cfg.AIAdvice = &config.AIAdviceConfig{Mode: mode, Model: "missing"} })
		requireSameRun(t, run, off)
		if run.warning(DistAdviceNotApplied) == nil || !strings.Contains(string(run.file(t, "detail.json")), DistAdviceNotApplied) {
			t.Fatalf("%s: the report does not say that no AI took part", mode)
		}
	}
	run := runOffline(t, name, func(cfg *config.Config) { cfg.AIAdvice = &config.AIAdviceConfig{Mode: config.AdviceOff} })
	requireSameRun(t, run, off)
	if run.warning(DistAdviceNotApplied) != nil {
		t.Fatal("mode off is reported")
	}
}

func TestReplayPolicies(t *testing.T) {
	const name = "examples:ma_cross"
	path := recordAdvice(t, name, offStart-adviceStep.Milliseconds(), offEnd, always(noNewJSON))
	second := func(cfg *config.Config) {
		cfg.Policies = append(cfg.Policies, &config.RunPolicyConfig{Name: "examples:session_breakout"})
		cfg.AIAdvice.Policies = []string{"examples:ma_cross"}
	}
	run := runOffline(t, name, replaying(path, second))
	if len(run.orders) == 0 {
		t.Fatal("the policy without advice did not trade")
	}
	for _, od := range run.orders {
		if od.Strategy == name {
			t.Fatalf("order %s of the policy that may open nothing", orderKey(od))
		}
	}
}

func TestReplayRefusesToStart(t *testing.T) {
	const name = "examples:ma_cross"
	path := recordAdvice(t, name, offStart, offStart+3*adviceStep.Milliseconds(), always(normalJSON))
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	cut := filepath.Join(t.TempDir(), "cut.jsonl")
	if err = os.WriteFile(cut, data[:len(data)/2], 0o600); err != nil {
		t.Fatal(err)
	}
	empty := recordAdvice(t, name, offStart, offStart, always(normalJSON))
	for want, change := range map[string]func(*config.Config){
		"no such file":          replaying(filepath.Join(t.TempDir(), "none.jsonl")),
		"replay.file":           replaying(cut),
		"holds no posture":      replaying(empty),
		"ai_advice.policies[0]": replaying(path, func(cfg *config.Config) { cfg.AIAdvice.Policies = []string{"ma_cros"} }),
		"relay_sim_unfinish":    replaying(path, func(cfg *config.Config) { cfg.RelaySimUnFinish = true }),
		"review.deadline":       replaying(path, func(cfg *config.Config) { cfg.AIAdvice.Review.Deadline = "1s" }),
	} {
		if msg := offlineError(t, name, change).Short(); !strings.Contains(msg, want) {
			t.Errorf("%q is not in: %s", want, msg)
		}
	}
}

func TestReplayBeforeModelCutoff(t *testing.T) {
	const name = "examples:session_breakout"
	path := recordAdvice(t, name, offStart-adviceStep.Milliseconds(), offEnd, always(normalJSON))
	for cutoff, want := range map[string]bool{"2024-02-01": true, "2023-06-01": false} {
		run := runOffline(t, name, replaying(path, func(cfg *config.Config) {
			cfg.LLMModels = map[string]*config.LLMModelConfig{"claude": {KnowledgeCutoff: cutoff}}
		}))
		if got := run.adviceReport(t).BeforeModelCutoff; got == nil || *got != want {
			t.Errorf("cutoff %s: %v", cutoff, got)
		}
		if w := run.warning(DistAdviceBeforeCutoff); (w != nil) != want || want && w.Severity != SevHigh {
			t.Errorf("cutoff %s: warning %+v", cutoff, w)
		}
	}
}
