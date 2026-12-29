package opt

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

// Strategies that try to get their full size back after advice made the entry smaller.
func init() {
	strategy := func(change func(*strat.StratJob, *ormo.InOutOrder), opts ...strat.Opt) strat.FuncMakeStrat {
		return func(*config.RunPolicyConfig) *strat.TradeStrat {
			return &strat.TradeStrat{Spec: strat.Spec{WarmupNum: 1, EachMaxLong: 1, EachMaxShort: 1}, Handlers: strat.Handlers{
				OnBar: func(s *strat.StratJob) {
					switch {
					case s.Orders().Count(strat.Long) > 0:
						if s.Env.BarNum%10 == 9 {
							_ = s.Exit(strat.Tag("x"))
						}
					case s.Env.BarNum%10 == 0:
						_ = s.Enter(strat.Long, append([]strat.Opt{strat.Tag("p")}, opts...)...)
					}
				},
				OnOrderChange: func(s *strat.StratJob, od *ormo.InOutOrder, kind int) {
					if change != nil && kind == strat.OdChgEnter {
						change(s, od)
					}
				},
			}}
		}
	}
	strat.AddStratGroup("escape", map[string]strat.FuncMakeStrat{
		"none":     strategy(nil),
		"info":     strategy(nil, strat.Info(ormo.OdInfoLegalCost, "500")),
		"set_info": strategy(func(_ *strat.StratJob, od *ormo.InOutOrder) { od.SetInfo(ormo.OdInfoLegalCost, 500.0) }),
		"amount":   strategy(func(_ *strat.StratJob, od *ormo.InOutOrder) { od.Enter.Amount = 1 }),
		"leverage": strategy(func(_ *strat.StratJob, od *ormo.InOutOrder) { od.Enter.Amount, od.Leverage = 1, od.Leverage*3 }),
		"flip":     strategy(func(_ *strat.StratJob, od *ormo.InOutOrder) { od.Short = true }),
		"look": func(*config.RunPolicyConfig) *strat.TradeStrat {
			return &strat.TradeStrat{Spec: strat.Spec{WarmupNum: 1}, Handlers: strat.Handlers{OnBar: func(s *strat.StratJob) {
				if v, ok := s.Facts().Advice(); ok && !v.Active {
					return
				}
				if s.Env.BarNum%10 == 0 {
					_ = s.Enter(strat.Long, strat.Tag("p"))
				} else if s.Env.BarNum%10 == 9 {
					_ = s.Exit(strat.Tag("x"))
				}
			}}}
		},
		"fixed": strategy(func(_ *strat.StratJob, od *ormo.InOutOrder) { od.Enter.Amount *= 10 }, strat.Amount(0.02)),
	})
}

func fullRecording(t *testing.T, policy, text string) string {
	return recordAdvice(t, policy, offStart-adviceStep.Milliseconds(), offEnd, always(text))
}

func TestStrategyCannotUndoAdvice(t *testing.T) {
	size := func(run *offlineRun) (most float64) {
		if len(run.orders) == 0 {
			t.Fatal("no orders")
		}
		for _, od := range run.orders {
			most = max(most, od.Enter.Filled*od.Enter.Average)
		}
		return most
	}
	run := func(name string) *offlineRun {
		return runOffline(t, name, replaying(fullRecording(t, name, reduceJSON(0.2))))
	}
	allowed := size(run("escape:none"))
	for _, kind := range []string{"info", "set_info", "amount", "leverage"} {
		if got := size(run("escape:" + kind)); got > allowed*1.02 {
			t.Errorf("%s: entered %.2f, advice left %.2f", kind, got, allowed)
		}
	}
	for _, od := range run("escape:fixed").orders {
		if od.Enter.Filled > 0.004+1e-9 {
			t.Fatalf("fixed: entered %v, advice left 0.004", od.Enter.Filled)
		}
	}
	// what a strategy writes counts as before when no advice made the entry smaller
	for _, change := range []func(*config.Config){nil, replaying(fullRecording(t, "escape:set_info", normalJSON))} {
		if got := size(runOffline(t, "escape:set_info", change)); got < 450 {
			t.Fatalf("without a smaller size the written cost of 500 gave %.2f", got)
		}
	}
}

// The posture allows long positions; an order asked about as a long one must not become a short one while it waits.
func TestStrategyCannotFlipAnAdvisedOrder(t *testing.T) {
	const name = "escape:flip"
	shorts := func(run *offlineRun) (n int) {
		for _, od := range run.orders {
			if od.Short {
				n++
			}
		}
		return n
	}
	for _, answer := range []string{longJSON, reduceJSON(0.5)} {
		run := runOffline(t, name, replaying(fullRecording(t, name, answer)))
		if shorts(run) != 0 || run.bt.RejectCounts[strat.RejectAdviceDirection] == 0 {
			t.Fatalf("%d of %d orders are short, rejects %v", shorts(run), len(run.orders), run.bt.RejectCounts)
		}
	}
	// without a decision the order stays the strategy's own, also for a policy that advice does not cover
	off := runOffline(t, name, nil)
	if shorts(off) == 0 {
		t.Fatal("no short orders without advice")
	}
	other := runOffline(t, name, replaying(fullRecording(t, name, longJSON), func(cfg *config.Config) {
		cfg.Policies = append(cfg.Policies, &config.RunPolicyConfig{Name: "escape:none"})
		cfg.AIAdvice.Policies = []string{"escape:none"}
		cfg.AIAdvice.Replay.OnMiss = config.AdviceMissBlock
	}))
	if shorts(other) == 0 {
		t.Fatal("no short orders of the policy without advice")
	}
}

// editRecording changes the records of an export and gives it a trailer that fits, as someone who knows the format would.
func editRecording(t *testing.T, path string, keep func(int, map[string]any) bool) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	n := 0
	for i, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		m := map[string]any{}
		dec := json.NewDecoder(strings.NewReader(line))
		dec.UseNumber()
		if err = dec.Decode(&m); err != nil {
			t.Fatal(err)
		}
		if m["export_trailer"] != nil || !keep(i, m) {
			continue
		}
		edited, _ := json.Marshal(m)
		out.Write(append(edited, '\n'))
		n++
	}
	fmt.Fprintf(&out, `{"export_trailer":{"records":%d,"sha256":"%x"}}`+"\n", n, sha256.Sum256(out.Bytes()))
	edited := filepath.Join(t.TempDir(), "edited.jsonl")
	if err = os.WriteFile(edited, out.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	return edited
}

func askedAt(m map[string]any) int64 {
	ms, _ := m["asked_ms"].(json.Number).Int64()
	return ms
}

func TestReplayReportsHoles(t *testing.T) {
	const name = "examples:ma_cross"
	from, to := offStart+100*offTFMS, offStart+1400*offTFMS
	path := editRecording(t, fullRecording(t, name, normalJSON), func(_ int, m map[string]any) bool {
		return askedAt(m) < from || askedAt(m) > to
	})
	run := runOffline(t, name, replaying(path))
	for _, od := range run.orders {
		if od.EnterAt > from+adviceTTL.Milliseconds() && od.EnterAt < to {
			t.Fatalf("order %s in the hole", orderKey(od))
		}
	}
	rep, w := run.adviceReport(t), run.warning(DistAdviceReplayGaps)
	e := rep.Entries
	if e.Gap < 5 || e.Miss != 0 || e.Hit != e.Passed || e.Blocked != e.Gap || len(rep.CoveredMS) != 2 || w == nil || w.Severity != SevHigh {
		t.Fatalf("report %+v, warning %+v", rep, w)
	}
	if share := w.Detail["share"].(float64); share != float64(e.Gap)/float64(e.Gap+e.Hit) {
		t.Fatalf("share %v of %+v", share, e)
	}
}

// A strategy that reads the posture first never reaches the gate in a hole; the report must show the hole all the same.
func TestReplayReportsHolesOnlyRead(t *testing.T) {
	const name = "escape:look"
	from, to := offStart+100*offTFMS, offStart+1400*offTFMS
	path := editRecording(t, fullRecording(t, name, normalJSON), func(_ int, m map[string]any) bool {
		return askedAt(m) < from || askedAt(m) > to
	})
	run := runOffline(t, name, replaying(path))
	rep, w := run.adviceReport(t), run.warning(DistAdviceReplayGaps)
	if rep.Entries.Gap != 0 || rep.ViewGaps < 1000 || rep.ViewMisses != 0 || rep.Views <= rep.ViewGaps || w == nil || w.Severity != SevHigh {
		t.Fatalf("report %+v, warning %+v", rep, w)
	}
	if share := w.Detail["share"].(float64); share != float64(rep.ViewGaps)/float64(rep.Views) {
		t.Fatalf("share %v of %+v", share, rep)
	}
}

// Policies of the same name are told apart by their index, which a run of one of them (backtest --separate) keeps.
func TestReplayOfOneRepeatedPolicy(t *testing.T) {
	const name = "examples:ma_cross"
	path := fullRecording(t, name+"_2", noNewJSON)
	for index, blocked := range map[int]bool{0: false, 1: true} {
		run := runOffline(t, name, replaying(path, func(cfg *config.Config) {
			cfg.Policies[0].Index = index
			cfg.AIAdvice.Policies = []string{name + "_2"}
			cfg.NarrowAdvice()
		}))
		if (len(run.orders) == 0) != blocked {
			t.Fatalf("index %d: %d orders", index, len(run.orders))
		}
	}
}

// Failures far from every posture must not stretch the recording, however many there are.
func TestFailuresDoNotStretchTheRecording(t *testing.T) {
	const name = "examples:ma_cross"
	n := 0
	path := editRecording(t, fullRecording(t, name, normalJSON), func(i int, m map[string]any) bool {
		if i < 4 {
			return true
		}
		if n++; n > 2 {
			return false
		}
		at := offEnd - int64(n)*offTFMS
		m["status"], m["verdict_json"], m["response_text"] = "error", map[string]any{}, ""
		for _, key := range []string{"asked_ms", "answered_ms", "visible_at_ms", "expires_at_ms"} {
			m[key] = at
		}
		return true
	})
	if msg := offlineError(t, name, replaying(path)).Short(); !strings.Contains(msg, "on_miss: block") {
		t.Fatal(msg)
	}
}

func TestPostureSpans(t *testing.T) {
	ok := func(from, to int64) advice.Record {
		return advice.Record{Point: advice.Point{Kind: advice.KindPosture}, Status: advice.StatusOK, VisibleAtMS: from, ExpiresAtMS: to}
	}
	failed := func(at int64) advice.Record {
		return advice.Record{Point: advice.Point{Kind: advice.KindPosture}, Status: advice.StatusError, AskedMS: at}
	}
	for name, tc := range map[string]struct {
		records []advice.Record
		want    []adviceSpan
	}{
		"nothing":       {nil, nil},
		"overlap":       {[]advice.Record{ok(20, 40), ok(10, 25)}, []adviceSpan{{from: 10, to: 40}}},
		"hole":          {[]advice.Record{ok(10, 20), ok(100, 110)}, []adviceSpan{{from: 10, to: 20}, {from: 100, to: 110}}},
		"near failure":  {[]advice.Record{ok(10, 20), failed(28)}, []adviceSpan{{from: 10, to: 20}, {28, 29, true}}},
		"far failures":  {[]advice.Record{failed(1), ok(30, 40), failed(90), failed(91)}, []adviceSpan{{from: 30, to: 40}}},
		"failed inside": {[]advice.Record{ok(10, 20), failed(15)}, []adviceSpan{{from: 10, to: 20}}},
		"only failures": {[]advice.Record{failed(5)}, []adviceSpan{{5, 6, true}}},
	} {
		if got := postureSpans(tc.records, func(advice.Record) bool { return true }); !slices.Equal(got, tc.want) {
			t.Errorf("%s: %+v, want %+v", name, got, tc.want)
		}
	}
}

func TestReplayRefusesEditedRecordings(t *testing.T) {
	const name = "examples:ma_cross"
	short := recordAdvice(t, name, offStart-adviceStep.Milliseconds(), offStart, always(normalJSON))
	data, err := os.ReadFile(fullRecording(t, name, noNewJSON))
	if err != nil {
		t.Fatal(err)
	}
	loosened := filepath.Join(t.TempDir(), "loosened.jsonl")
	if err = os.WriteFile(loosened, bytes.ReplaceAll(data, []byte("no_new"), []byte("normal")), 0o600); err != nil {
		t.Fatal(err)
	}
	for want, path := range map[string]string{
		"digest": loosened,
		"valid for more than": editRecording(t, short, func(_ int, m map[string]any) bool {
			m["expires_at_ms"] = offEnd
			return true
		}),
		"impossible time range": editRecording(t, short, func(_ int, m map[string]any) bool {
			m["answered_ms"] = askedAt(m) - 1
			return true
		}),
	} {
		if msg := offlineError(t, name, replaying(path)).Short(); !strings.Contains(msg, want) {
			t.Errorf("%q is not in: %s", want, msg)
		}
	}
}

type panicPort struct{}

func (panicPort) GateEntry(engine.AdviceAsk, *strat.EnterReq) strat.AdviceGate { panic("port") }
func (panicPort) View(engine.AdviceSubject) (strat.AdviceView, bool)           { panic("port") }

func TestPanickingPortEndsNoRun(t *testing.T) {
	bt, err := newOfflineBackTest(t, "examples:session_breakout", nil)
	if err != nil {
		t.Fatal(err)
	}
	bt.RuntimeDependencies().ConfigView().AIAdvice = &config.AIAdviceConfig{Mode: config.AdviceReplay}
	if err := bt.RuntimeDependencies().Strategies.BindAdvice(config.AdviceReplay, panicPort{}); err != nil {
		t.Fatal(err)
	}
	if err = bt.RunContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := bt.RejectCounts[strat.RejectAdviceInvalid]; n == 0 || len(bt.historyOrders()) != 0 {
		t.Fatalf("%d refused, %d orders", n, len(bt.historyOrders()))
	}
}
