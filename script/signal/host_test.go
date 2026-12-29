package signal_test

import (
	"context"
	"encoding/csv"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/signal"
	"github.com/banbox/banbot/script/stratjs"
)

const (
	btc    = "BTC/USDT"
	minute = int64(60_000)
)

// csvBars serves the recorded public klines in testdata.
type csvBars map[string][]map[string]any

func loadBars(t *testing.T) csvBars {
	t.Helper()
	res := csvBars{}
	for _, tf := range []string{"15m", "1h"} {
		f, err := os.Open("testdata/BTCUSDT_" + tf + ".csv")
		if err != nil {
			t.Fatal(err)
		}
		recs, err := csv.NewReader(f).ReadAll()
		f.Close()
		if err != nil {
			t.Fatal(err)
		}
		for _, rec := range recs[1:] {
			ts, _ := strconv.ParseInt(rec[0], 10, 64)
			row := map[string]any{"time": ts}
			for i, k := range []string{"open", "high", "low", "close", "volume"} {
				row[k], _ = strconv.ParseFloat(rec[i+1], 64)
			}
			res[tf] = append(res[tf], row)
		}
	}
	return res
}

func (b csvBars) ClosedBars(_ context.Context, pair, tf string, open int64, limit int) ([]map[string]any, error) {
	rows := b[tf]
	for i := len(rows) - 1; i >= 0; i-- {
		if rows[i]["time"].(int64) == open {
			return rows[max(0, i+1-limit) : i+1], nil
		}
	}
	return nil, signal.ErrDataNotReady
}

// first and end bound the 15m recording.
func (b csvBars) span() (first, end int64) {
	rows := b["15m"]
	return rows[0]["time"].(int64), rows[len(rows)-1]["time"].(int64) + 15*minute
}

type book struct {
	mu   sync.Mutex
	list []script.Position
	err  error
}

func (b *book) set(list ...script.Position) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.list = list
}

func (b *book) Positions(context.Context, string) ([]map[string]any, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := []map[string]any{}
	for _, p := range b.list {
		out = append(out, p.Map())
	}
	return out, b.err
}
func (b *book) Orders(context.Context, map[string]any) ([]map[string]any, error) { return nil, nil }
func (b *book) Balance(context.Context, string) (map[string]any, error)          { return map[string]any{}, nil }

func position(id int64, rate, entry, stop float64) script.Position {
	return script.Position{ID: id, Symbol: btc, Strategy: "carrier", EnterPrice: entry, Amount: 0.01, ProfitRate: &rate, Leverage: 1, StopPrice: stop}
}

type market struct {
	delay   atomic.Int64 // ns a ticker read takes (a slow venue: waiting, no CPU)
	mu      sync.Mutex
	last    float64
	funding float64
}

func (m *market) set(last float64) { m.mu.Lock(); m.last = last; m.mu.Unlock() }
func (m *market) Ticker(context.Context, script.MarketQuery) (script.Ticker, error) {
	time.Sleep(time.Duration(m.delay.Load()))
	m.mu.Lock()
	defer m.mu.Unlock()
	return script.Ticker{Last: m.last, Bid: m.last, Ask: m.last}, nil
}
func (m *market) Funding(context.Context, script.MarketQuery) (*script.Funding, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return &script.Funding{Rate: m.funding}, nil
}

type sink struct {
	mu    sync.Mutex
	calls []signal.IntentCall
	fail  func(signal.IntentCall) error
	ids   []int64 // order ids returned for every submitted intent
	// resolve, when set, makes the sink name the order of entry n later (signal.EntryResolver).
	resolve map[int]int64
	// protects is the answer of signal.Protector.
	protects atomic.Bool
}

func (s *sink) Protects(signal.IntentCall) bool { return s.protects.Load() }

func (s *sink) setResolve(n int, id int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resolve[n] = id
}

func (s *sink) EntryOrder(c signal.IntentCall) (int64, string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for n, call := range s.calls {
		if call.CommandID() == c.CommandID() {
			id, ok := s.resolve[n]
			return id, "", ok
		}
	}
	return 0, "", false
}

func (s *sink) SubmitIntent(_ context.Context, c signal.IntentCall) (signal.IntentResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, c)
	if s.fail != nil {
		if err := s.fail(c); err != nil {
			return signal.IntentResult{}, err
		}
	}
	return signal.IntentResult{Submitted: true, OrderIDs: s.ids}, nil
}

func (s *sink) list() []signal.IntentCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls)
}

// env is one rule host over fakes, with a clock the test moves and no driver of its own.
type env struct {
	t       *testing.T
	h       *signal.RuleHost
	dir     string
	clk     atomic.Int64
	book    book
	market  market
	sink    sink
	bars    csvBars
	testEnv signal.Env
	preAuth atomic.Bool
	down    atomic.Bool // the account's order service is away
	tick    time.Duration
	timeout time.Duration // budget of one call; 0: the default
}

func newEnv(t *testing.T, mod ...func(*env)) *env {
	t.Helper()
	e := &env{t: t, dir: t.TempDir(), bars: loadBars(t), testEnv: signal.Env{DryRun: true}, tick: -1}
	e.market.last = 45000
	first, _ := e.bars.span()
	e.clk.Store(first + 100*15*minute + 10_000)
	for _, m := range mod {
		m(e)
	}
	e.open()
	return e
}

func (e *env) open() {
	e.t.Helper()
	h, err := signal.OpenRuleHost("main", e.dir, signal.Options{
		Clock: e.clk.Load, TickInterval: e.tick, DelayMS: 3000, RunTimeout: e.timeout, Reader: e.bars, Indicators: stratjs.BarsTA,
		QueryFor: func(signal.Activation) script.Querier { return &e.book }, Market: &e.market, Intents: &e.sink,
		EnvFor:  func(signal.Activation) signal.Env { return e.testEnv },
		Confirm: script.Confirm, PreAuth: func(signal.Spec) (bool, string) { return e.preAuth.Load(), "rule" },
		DataWait: 20 * time.Millisecond, DataRetry: time.Millisecond, Scheduler: nil,
		Unavailable: e.down.Load,
	})
	if err != nil {
		e.t.Fatal(err)
	}
	e.h = h
	e.t.Cleanup(h.Stop)
}

func fixture(t *testing.T, name string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "rules", name+".js"))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func ruleOf(t *testing.T, id, source string, act signal.Activation) signal.RuleSpec {
	t.Helper()
	p, err := script.Compile(id, source, script.SlotSignal)
	if err != nil {
		t.Fatal(err)
	}
	return signal.RuleSpec{ID: id, Version: 1, Hash: p.Hash, Source: source, Activation: act}
}

var allCaps = []script.Capability{script.CapDataRead, script.CapQuery, script.CapNotify, script.CapTrade, script.CapKV}

func (e *env) act(mod func(*signal.Activation)) signal.Activation {
	a := signal.Activation{Pairs: []string{btc}, Capabilities: allCaps, Carrier: "carrier", MaxCost: 100, Confirmed: true,
		ExpiresMS: e.clk.Load() + 7*86400_000}
	if mod != nil {
		mod(&a)
	}
	return a
}

func (e *env) sync(rules ...signal.RuleSpec) signal.RulesState {
	e.t.Helper()
	st, err := e.h.Sync(signal.DesiredSet{Rules: rules})
	if err != nil {
		e.t.Fatal(err)
	}
	return st
}

func (e *env) events() []signal.Event {
	page, err := e.h.Events(0, 1000)
	if err != nil {
		e.t.Fatal(err)
	}
	return page.Events
}

func (e *env) kinds() []string {
	var out []string
	for _, ev := range e.events() {
		out = append(out, ev.Kind)
	}
	return out
}

func (e *env) count(kind string) int {
	n := 0
	for _, k := range e.kinds() {
		if k == kind {
			n++
		}
	}
	return n
}

func (e *env) runs() int64 {
	var n int64
	for _, s := range e.h.Status() {
		n += s.Runs + s.Failures
	}
	return n
}

// patience is only a backstop against a hang: a wait returns as soon as its condition holds, however loaded the host is.
const patience = 60 * time.Second

func wait(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(patience)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// calls is how many calls of the live rules ended, whatever their outcome.
func (e *env) calls() (n int64) {
	for _, st := range e.h.Status() {
		n += st.Runs + st.Failures + st.Skipped
	}
	return n
}

// step moves the clock, ticks and waits for n more calls to finish.
func (e *env) step(ms int64, n int64) {
	e.t.Helper()
	before := e.runs()
	e.clk.Add(ms)
	e.h.Tick()
	wait(e.t, "rule calls", func() bool { return e.runs() >= before+n })
	time.Sleep(5 * time.Millisecond)
}

// bar moves to just after the next 15m close.
func (e *env) bar(n int64) {
	e.t.Helper()
	now := e.clk.Load()
	next := now - now%(15*minute) + 15*minute + 3500
	e.step(next-now, n)
}

func (e *env) noErrors() {
	e.t.Helper()
	for _, ev := range e.events() {
		if ev.Kind == signal.EventFailed {
			e.t.Fatalf("failed event: %+v", ev)
		}
	}
}

// ---------------------------------------------------------------- the five example rules, dry run

func TestExampleRulesInADryRunRunner(t *testing.T) {
	bar := func(a *signal.Activation) { a.TimeFrames, a.DryRun = []string{"15m"}, true }
	tick := func(a *signal.Activation) { a.TickMS, a.DryRun = 1000, true }

	t.Run("price_rsi_alert", func(t *testing.T) {
		e := newEnv(t)
		st := e.sync(ruleOf(t, "btc_price_rsi_alert", fixture(t, "btc_price_rsi_alert"), e.act(func(a *signal.Activation) {
			bar(a)
			a.Params = map[string]any{"level": 1.0, "rsiHigh": 0}
		})))
		if st.Rules[0].SyncState != signal.SyncRunning {
			t.Fatal(st.Rules[0].Error)
		}
		e.bar(1)
		e.bar(1)
		e.noErrors()
		if e.count(signal.EventNotice) != 1 || !strings.Contains(e.events()[0].Message, "RSI") {
			t.Fatalf("events %+v", e.events())
		}
	})
	t.Run("loss_cut", func(t *testing.T) {
		e := newEnv(t)
		e.book.set(position(7, -0.08, 46000, 0), position(8, 0.02, 44000, 0))
		e.sync(ruleOf(t, "loss_cut", fixture(t, "loss_cut"), e.act(func(a *signal.Activation) { tick(a); a.Pairs = []string{signal.PairsPositions} })))
		e.step(1000, 1)
		e.step(1000, 1)
		e.noErrors()
		if e.count(signal.EventWouldExit) != 1 || len(e.sink.list()) != 0 {
			t.Fatalf("a dry run records one would_exit and submits nothing: %v", e.kinds())
		}
	})
	t.Run("breakout_open", func(t *testing.T) {
		e := newEnv(t)
		e.sync(ruleOf(t, "breakout_open", fixture(t, "breakout_open"), e.act(func(a *signal.Activation) {
			bar(a)
			a.Params = map[string]any{"n": 4, "volMult": 0.0}
			a.OrderEvents = []string{signal.OrderEnterRejected}
		})))
		for i := 0; i < 80 && e.count(signal.EventWouldEnter) == 0; i++ {
			e.bar(1)
		}
		e.noErrors()
		if e.count(signal.EventWouldEnter) == 0 || len(e.sink.list()) != 0 {
			t.Fatalf("events %v", e.kinds())
		}
	})
	t.Run("trailing_stop", func(t *testing.T) {
		e := newEnv(t)
		e.book.set(position(9, 0.02, 44000, 0))
		e.sync(ruleOf(t, "trailing_stop", fixture(t, "trailing_stop"), e.act(func(a *signal.Activation) {
			tick(a)
			a.Pairs, a.OrderEvents = []string{signal.PairsPositions}, []string{signal.OrderEnterRejected}
		})))
		e.market.set(45000)
		e.step(1000, 1)
		e.market.set(43000) // below 45000*0.98
		e.step(1000, 1)
		e.noErrors()
		if e.count(signal.EventWouldSetStop) != 1 || e.count(signal.EventWouldExit) != 1 {
			t.Fatalf("events %v", e.kinds())
		}
	})
	t.Run("funding_volume_watch", func(t *testing.T) {
		e := newEnv(t)
		e.market.funding = 0.002
		e.sync(ruleOf(t, "funding_volume_watch", fixture(t, "funding_volume_watch"), e.act(bar)))
		e.bar(1)
		e.noErrors()
		if e.count(signal.EventNotice) != 1 || !strings.Contains(e.events()[0].Message, "funding 0.200%") {
			t.Fatalf("events %+v", e.events())
		}
	})
}

// ---------------------------------------------------------------- replay of the five on recorded klines

func TestExampleRulesReplayOnRecordedKlines(t *testing.T) {
	bars := loadBars(t)
	first, end := bars.span()
	from := first + 150*15*minute
	entry := bars["15m"][200]["close"].(float64)
	pos := &signal.SyntheticPosition{Symbol: btc, Side: "long", EntryPrice: entry, EntryAt: bars["15m"][200]["time"].(int64) + 15*minute}
	replay := func(id string, act signal.Activation, p *signal.SyntheticPosition) *signal.ReplayResult {
		t.Helper()
		spec, err := signal.CompileRule("main", ruleOf(t, id, fixture(t, id), act))
		if err != nil {
			t.Fatal(err)
		}
		// 1m bars are not recorded: tick rules are walked on the 15m ones
		res, err := signal.Replay(context.Background(), signal.ReplayInput{Spec: spec, Bars: minuteBars{bars}, Indicators: stratjs.BarsTA,
			FromMS: from, ToMS: end, Position: p})
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Errors) != 0 || res.Evaluations == 0 || res.Hash != spec.Hash {
			t.Fatalf("%s: %+v", id, res)
		}
		return res
	}
	has := func(res *signal.ReplayResult, kind string) bool {
		return slices.ContainsFunc(res.Events, func(e signal.Event) bool { return e.Kind == kind })
	}
	act := func(tf string, mod func(*signal.Activation)) signal.Activation {
		a := signal.Activation{Pairs: []string{btc}, Capabilities: allCaps, Carrier: "carrier", MaxCost: 100}
		if tf != "" {
			a.TimeFrames = []string{tf}
		}
		if mod != nil {
			mod(&a)
		}
		return a
	}
	if res := replay("btc_price_rsi_alert", act("15m", func(a *signal.Activation) { a.Params = map[string]any{"level": entry} }), nil); res.Fires == 0 || !has(res, signal.EventNotice) {
		t.Fatal("alert never fired", res)
	}
	if res := replay("breakout_open", act("1h", func(a *signal.Activation) {
		a.Params = map[string]any{"volMult": 1.0, "n": 12}
		a.OrderEvents = []string{signal.OrderEnterRejected}
	}), nil); !has(res, signal.EventWouldEnter) {
		t.Fatal("no breakout", res)
	}
	replay("funding_volume_watch", act("15m", nil), nil)
	res := replay("loss_cut", act("", func(a *signal.Activation) {
		a.Pairs, a.TickMS = []string{signal.PairsPositions}, 60_000
		a.Params = map[string]any{"maxLoss": 0.002}
	}), &signal.SyntheticPosition{Symbol: btc, Side: "long", EntryPrice: entry * 1.2, EntryAt: pos.EntryAt})
	if !res.Approximate || !has(res, signal.EventWouldExit) {
		t.Fatal("loss cut", res)
	}
	res = replay("trailing_stop", act("", func(a *signal.Activation) {
		a.Pairs, a.TickMS = []string{signal.PairsPositions}, 60_000
		a.Params = map[string]any{"activate": 0.0, "callback": 0.005}
		a.OrderEvents = []string{signal.OrderEnterRejected}
	}), pos)
	if !has(res, signal.EventWouldSetStop) || !has(res, signal.EventState) {
		t.Fatal("trailing stop", res.Events)
	}
}

// minuteBars stands the 15m recording in for 1m bars.
type minuteBars struct{ csvBars }

func (m minuteBars) ClosedBars(ctx context.Context, pair, tf string, open int64, limit int) ([]map[string]any, error) {
	if tf != "1m" {
		return m.csvBars.ClosedBars(ctx, pair, tf, open, limit)
	}
	var out []map[string]any
	for _, row := range m.csvBars["15m"] {
		for i := int64(0); i < 15; i++ {
			cp := map[string]any{}
			for k, v := range row {
				cp[k] = v
			}
			cp["time"] = row["time"].(int64) + i*minute
			if cp["time"].(int64) <= open {
				out = append(out, cp)
			}
		}
	}
	return out[max(0, len(out)-limit):], nil
}

var errRefused = errors.New("venue refused")
