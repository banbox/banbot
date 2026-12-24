package advice

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeBackend func(ctx context.Context) (Reply, error)

func (f fakeBackend) Call(ctx context.Context, _, _ string, _ json.RawMessage, _ int) (Reply, error) {
	return f(ctx)
}

const goodEntry = `{"action":"reduce","ratio":0.5,"stop_price":95,"confidence":0.8,"reason":"ok"}`

func replying(text string) fakeBackend {
	return func(context.Context) (Reply, error) {
		return Reply{Text: text, Model: "m-1", StopReason: "stop", InTokens: 100, OutTokens: 20, UsageKnown: true}, nil
	}
}

type clock struct{ ms atomic.Int64 }

func newClock() *clock {
	c := &clock{}
	c.ms.Store(time.Date(2030, 5, 1, 12, 0, 0, 0, time.UTC).UnixMilli())
	return c
}
func (c *clock) Now() time.Time          { return time.UnixMilli(c.ms.Load()) }
func (c *clock) Advance(d time.Duration) { c.ms.Add(d.Milliseconds()) }

func openTestStore(t *testing.T, path string) Store {
	t.Helper()
	if path == "" {
		path = filepath.Join(t.TempDir(), "advice", "advice.sqlite")
	}
	s, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func testOptions(s Store, c *clock, b Backend) Options {
	var n atomic.Int64
	return Options{Backend: b, Store: s, Mode: ModePaper, ModelEntry: "claude", PostureTTL: 2 * time.Hour,
		Budget: Budget{CallsPerDay: 100, TokensPerDay: 1_000_000}, Clock: c.Now,
		NewID: func(time.Time) string { return "id-" + strconv.FormatInt(1000+n.Add(1), 10) }}
}

func testEngine(t *testing.T, o Options) *Engine {
	t.Helper()
	e, err := NewEngine(o)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

var (
	entryPoint  = Point{Kind: KindEntry, Policy: "p1", Account: "paper", Instrument: "spot@BTC/USDT", TimeFrame: "1h", BarEndMS: 1000, Tag: "t", Side: SideLong}
	entrySnap   = Snapshot{AsOfMS: 1000, Market: map[string]any{"returns": []float64{0.01, -0.02}}, Account: map[string]any{"exposure": 0.2}}
	entryBounds = Bounds{Side: SideLong, RefPrice: 100, StopPrice: 90}
)

func ask(e *Engine, c *clock, pt Point, wait time.Duration) (Record, Verdict) {
	p, _ := PromptFor(pt.Kind)
	return e.Ask(context.Background(), pt, p, entrySnap, entryBounds, c.Now().Add(wait))
}

func stored(t *testing.T, s Store, id string) Record {
	t.Helper()
	list, err := s.List(Query{ID: id})
	if err != nil || len(list) != 1 {
		t.Fatalf("record %s: %d %v", id, len(list), err)
	}
	return list[0]
}

func TestAskRecords(t *testing.T) {
	s, c := openTestStore(t, ""), newClock()
	e := testEngine(t, testOptions(s, c, replying(goodEntry)))
	rec, v := ask(e, c, entryPoint, time.Minute)
	want := Verdict{Allow: true, Ratio: 0.5, StopPrice: 95}
	if rec.Status != StatusOK || v != want {
		t.Fatalf("%s %s %+v", rec.Status, rec.Error, v)
	}
	got := stored(t, s, rec.ID)
	rec.System = ""
	a, _ := json.Marshal(rec)
	b, _ := json.Marshal(got)
	if string(a) != string(b) {
		t.Fatalf("stored record differs:\n%s\n%s", a, b)
	}
	if got.VisibleAtMS != c.Now().UnixMilli() || *got.InTokens != 100 || got.CostUSD != nil || got.Charge.Tokens != 120 ||
		got.Model != "m-1" || got.MarketHash == "" || !strings.Contains(got.InputJSON, `"ref_price":100`) || strings.Contains(got.InputJSON, "paper") {
		t.Fatalf("%+v", got)
	}
	if err := s.Mark(rec.ID, EffectReduced, "42"); err != nil {
		t.Fatal(err)
	}
	if got = stored(t, s, rec.ID); got.Effect != EffectReduced || got.OrderID != "42" {
		t.Fatalf("mark: %+v", got)
	}
	if s.Mark("nope", EffectPassed, "") == nil {
		t.Fatal("marking an unknown record must fail")
	}
}

func TestAskFailures(t *testing.T) {
	reply := func(r Reply, err error) fakeBackend {
		return func(context.Context) (Reply, error) { return r, err }
	}
	block := make(chan struct{})
	defer close(block)
	cases := []struct {
		name    string
		backend Backend
		wait    time.Duration
		status  Status
	}{
		{"timeout", fakeBackend(func(ctx context.Context) (Reply, error) { <-ctx.Done(); return Reply{}, ctx.Err() }), 20 * time.Millisecond, StatusTimeout},
		{"ignores context", fakeBackend(func(context.Context) (Reply, error) { <-block; return Reply{}, nil }), 20 * time.Millisecond, StatusTimeout},
		{"panic", fakeBackend(func(context.Context) (Reply, error) { panic("boom sk-abcdefghijkl") }), time.Minute, StatusError},
		{"error", reply(Reply{}, errors.New(`429 Authorization: Bearer abcdef123456 https://u:pw@host api_key=zzz123`)), time.Minute, StatusError},
		{"empty", reply(Reply{}, nil), time.Minute, StatusInvalid},
		{"empty text", reply(Reply{StopReason: "stop"}, nil), time.Minute, StatusInvalid},
		{"cut off", reply(Reply{Text: goodEntry, StopReason: "length"}, nil), time.Minute, StatusInvalid},
		{"odd stop", reply(Reply{Text: goodEntry, StopReason: "tool_use"}, nil), time.Minute, StatusInvalid},
		{"schema failed", reply(Reply{StopReason: "schema_enforcement_failed"}, nil), time.Minute, StatusInvalid},
		{"refusal", reply(Reply{Text: goodEntry, StopReason: "refusal"}, nil), time.Minute, StatusRefused},
		{"out of range", replying(`{"action":"reduce","ratio":3,"confidence":1,"reason":""}`), time.Minute, StatusInvalid},
		{"long answer", replying(goodEntry + strings.Repeat(" ", maxAnswerBytes)), time.Minute, StatusInvalid},
		{"deadline passed", replying(goodEntry), -time.Second, StatusExpired},
		{"no backend", nil, time.Minute, StatusError},
	}
	for _, tc := range cases {
		s, c := openTestStore(t, ""), newClock()
		e := testEngine(t, testOptions(s, c, tc.backend))
		rec, v := ask(e, c, entryPoint, tc.wait)
		if rec.Status != tc.status || v != (Verdict{}) || rec.Verdict != (Verdict{}) || rec.Error == "" {
			t.Errorf("%s: %s %q %+v", tc.name, rec.Status, rec.Error, v)
			continue
		}
		got := stored(t, s, rec.ID)
		if got.Status != tc.status {
			t.Errorf("%s: stored %s", tc.name, got.Status)
		}
		for _, secret := range []string{"abcdef123456", "pw@", "zzz123", "sk-abcdefghijkl"} {
			if strings.Contains(got.Error, secret) {
				t.Errorf("%s: secret in %q", tc.name, got.Error)
			}
		}
		if _, av, err := got.Apply(entryBounds); err == nil || av != (Verdict{}) {
			t.Errorf("%s: a failed record was applied", tc.name)
		}
	}
}

func TestAskLateAndCancelled(t *testing.T) {
	s, c := openTestStore(t, ""), newClock()
	e := testEngine(t, testOptions(s, c, fakeBackend(func(ctx context.Context) (Reply, error) {
		c.Advance(time.Hour) // the answer arrives after the deadline on the engine clock
		return replying(goodEntry)(ctx)
	})))
	if rec, v := ask(e, c, entryPoint, time.Minute); rec.Status != StatusTimeout || v != (Verdict{}) {
		t.Fatalf("late: %s %+v", rec.Status, v)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p, _ := PromptFor(KindEntry)
	if rec, v := e.Ask(ctx, entryPoint, p, entrySnap, entryBounds, c.Now().Add(time.Minute)); rec.Status != StatusAbandoned || v != (Verdict{}) {
		t.Fatalf("cancelled: %s %+v", rec.Status, v)
	}
	bad := Snapshot{Market: map[string]any{"x": func() {}}}
	if rec, v := e.Ask(context.Background(), entryPoint, p, bad, entryBounds, c.Now().Add(time.Minute)); rec.Status != StatusError || v != (Verdict{}) {
		t.Fatalf("bad snapshot: %s", rec.Status)
	}
	if rec, _ := e.Ask(nil, entryPoint, p, entrySnap, entryBounds, c.Now().Add(time.Minute)); rec.Status != StatusError { //nolint:staticcheck
		t.Fatalf("nil context must not panic out: %s", rec.Status)
	}
}

type brokenStore struct {
	Store
	begin, finish, usage error
	panicFinish          bool
}

func (b brokenStore) Begin(r Record) error {
	if b.begin != nil {
		return b.begin
	}
	return b.Store.Begin(r)
}

func (b brokenStore) Finish(r Record) error {
	if b.panicFinish {
		panic("disk")
	}
	if b.finish != nil {
		return b.finish
	}
	return b.Store.Finish(r)
}

func (b brokenStore) Usage(day int64) (Usage, error) {
	if b.usage != nil {
		return Usage{}, b.usage
	}
	return b.Store.Usage(day)
}

func TestUnrecordedDecisionIsNotUsed(t *testing.T) {
	disk := errors.New("disk full")
	for name, broken := range map[string]brokenStore{
		"begin": {begin: disk}, "finish": {finish: disk}, "usage": {usage: disk}, "panic": {panicFinish: true},
	} {
		c := newClock()
		broken.Store = openTestStore(t, "")
		var calls atomic.Int64
		e := testEngine(t, testOptions(broken, c, fakeBackend(func(ctx context.Context) (Reply, error) {
			calls.Add(1)
			return replying(goodEntry)(ctx)
		})))
		rec, v := ask(e, c, entryPoint, time.Minute)
		if rec.Status != StatusError || v != (Verdict{}) || rec.Verdict != (Verdict{}) {
			t.Errorf("%s: %s %+v", name, rec.Status, v)
		}
		if (name == "begin" || name == "usage") && calls.Load() != 0 {
			t.Errorf("%s: the model was called without a record", name)
		}
	}
}

func TestBudgetConcurrent(t *testing.T) {
	for _, fallback := range []bool{false, true} {
		s, c := openTestStore(t, ""), newClock()
		var calls atomic.Int64
		o := testOptions(s, c, fakeBackend(func(ctx context.Context) (Reply, error) {
			calls.Add(1)
			return replying(goodEntry)(ctx)
		}))
		if fallback {
			o.Store = brokenStore{Store: s} // hides the transactional reservation
		}
		o.Budget.CallsPerDay = 7
		e := testEngine(t, o)
		var wg sync.WaitGroup
		var ok, over atomic.Int64
		for range 50 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				switch rec, _ := ask(e, c, entryPoint, time.Minute); rec.Status {
				case StatusOK:
					ok.Add(1)
				case StatusOverBudget:
					over.Add(1)
				}
			}()
		}
		wg.Wait()
		if calls.Load() != 7 || ok.Load() != 7 || over.Load() != 43 {
			t.Fatalf("fallback=%v calls=%d ok=%d over=%d", fallback, calls.Load(), ok.Load(), over.Load())
		}
		c.Advance(12 * time.Hour) // next UTC day
		if rec, _ := ask(e, c, entryPoint, time.Minute); rec.Status != StatusOK {
			t.Fatalf("next day: %s", rec.Status)
		}
	}
}

func TestBudgetTokensAndMoney(t *testing.T) {
	noUsage := fakeBackend(func(context.Context) (Reply, error) {
		return Reply{Text: goodEntry, StopReason: "stop"}, nil
	})
	s, c := openTestStore(t, ""), newClock()
	o := testOptions(s, c, noUsage)
	o.MaxTokens = 500
	e := testEngine(t, o)
	rec, _ := ask(e, c, entryPoint, time.Minute)
	p, _ := PromptFor(KindEntry)
	schema, _ := Schema(KindEntry)
	want := int64(len(p.System)+len(rec.InputJSON)+len(schema))/3 + 1 + 500
	if rec.Status != StatusOK || rec.UsageKnown || rec.InTokens != nil || rec.Charge.Tokens != want {
		t.Fatalf("unknown usage: %s %+v want %d", rec.Status, rec.Charge, want)
	}
	o.Budget.TokensPerDay = want*2 - 1
	e = testEngine(t, o)
	if rec, v := ask(e, c, entryPoint, time.Minute); rec.Status != StatusOverBudget || v != (Verdict{}) || rec.Charge != (Usage{}) {
		t.Fatalf("token budget: %s %+v", rec.Status, rec.Charge)
	}

	s = openTestStore(t, "")
	o = testOptions(s, c, replying(goodEntry))
	o.Budget.USDPerDay, o.PriceInUSD, o.PriceOutUSD = 1, 1000, 1000 // $1 per thousand tokens
	o.MaxTokens = 100
	e = testEngine(t, o)
	first, _ := ask(e, c, entryPoint, time.Minute)
	if first.Status != StatusOverBudget {
		t.Fatalf("reservation above the USD budget: %s %+v", first.Status, first.Charge)
	}
	o.Budget.USDPerDay = 10
	e = testEngine(t, o)
	if rec, _ := ask(e, c, entryPoint, time.Minute); rec.Status != StatusOK || rec.Charge.USD != 0.12 {
		t.Fatalf("estimated cost: %s %+v", rec.Status, rec.Charge)
	}
}

func TestRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "advice.sqlite")
	s, c := openTestStore(t, path), newClock()
	o := testOptions(s, c, replying(goodEntry))
	o.Budget.CallsPerDay = 2
	e := testEngine(t, o)
	ask(e, c, entryPoint, time.Minute)
	left := e.newRecord(entryPoint, ModePaper)
	left.ID, left.Charge = "left", Usage{Calls: 1, Tokens: 900}
	if err := s.Begin(left); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	o.Store = openTestStore(t, path)
	e = testEngine(t, o)
	if got := stored(t, o.Store, "left"); got.Status != StatusAbandoned || got.Charge.Tokens != 900 {
		t.Fatalf("%+v", got)
	}
	if u, err := o.Store.Usage(dayStartMS(c.Now().UnixMilli())); err != nil || u.Calls != 2 || u.Tokens != 1020 {
		t.Fatalf("%+v %v", u, err)
	}
	if rec, _ := ask(e, c, entryPoint, time.Minute); rec.Status != StatusOverBudget {
		t.Fatalf("after restart: %s", rec.Status)
	}
}

func TestNewEngineRejects(t *testing.T) {
	s, c := openTestStore(t, ""), newClock()
	for name, mutate := range map[string]func(*Options){
		"no store":  func(o *Options) { o.Store = nil },
		"no mode":   func(o *Options) { o.Mode = "" },
		"no ttl":    func(o *Options) { o.PostureTTL = 0 },
		"no calls":  func(o *Options) { o.Budget.CallsPerDay = 0 },
		"no tokens": func(o *Options) { o.Budget.TokensPerDay = 0 },
		"usd price": func(o *Options) { o.Budget.USDPerDay = 1 },
		"usd sign":  func(o *Options) { o.Budget.USDPerDay = -1 },
	} {
		o := testOptions(s, c, replying(goodEntry))
		mutate(&o)
		if _, err := NewEngine(o); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}
