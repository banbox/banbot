package advice

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

var bg = context.Background()

func freshEngine(t *testing.T, c *clock, b Backend) (*Engine, *sqliteStore) {
	t.Helper()
	s := openTestStore(t, "")
	return testEngine(t, testOptions(s, c, b)), s.(*sqliteStore)
}

// slowStore makes time pass while the database works.
type slowStore struct {
	Store
	c                      *clock
	reserve, write, commit time.Duration
}

func (s slowStore) Reserve(ctx context.Context, r Record, b Budget) (bool, error) {
	s.c.Advance(s.reserve)
	return s.Store.Reserve(ctx, r, b)
}

func (s slowStore) Finish(ctx context.Context, r *Record, stamp func(*Record)) error {
	s.c.Advance(s.write)
	err := s.Store.Finish(ctx, r, stamp)
	s.c.Advance(s.commit)
	return err
}

func TestSlowStoreNeverYieldsALateVerdict(t *testing.T) {
	for name, slow := range map[string]slowStore{
		"reserve": {reserve: time.Hour}, "write": {write: time.Hour}, "commit": {commit: time.Hour},
	} {
		c := newClock()
		slow.Store, slow.c = openTestStore(t, ""), c
		calls := 0
		e := testEngine(t, testOptions(slow, c, fakeBackend(func(ctx context.Context) (Reply, error) {
			calls++
			return replying(goodEntry)(ctx)
		})))
		rec, v := ask(e, c, entryPoint, time.Minute)
		if v != (Verdict{}) || rec.Status == StatusOK {
			t.Errorf("%s: late verdict %s %+v", name, rec.Status, v)
		}
		if got := stored(t, slow.Store, rec.ID); got.Status == StatusOK || got.Verdict != (Verdict{}) {
			t.Errorf("%s: replay would use %s %+v", name, got.Status, got.Verdict)
		}
		if name == "reserve" && (calls != 0 || rec.Charge != (Usage{})) {
			t.Errorf("reserve: called %d with no time left, charge %+v", calls, rec.Charge)
		}
	}
}

func TestAskIsBoundedWhenTheStoreIsBusy(t *testing.T) {
	c := newClock()
	e, s := freshEngine(t, c, replying(goodEntry))
	// an open read does not hold up writing
	rows, err := s.reads.Query("SELECT name FROM sqlite_master")
	if err != nil {
		t.Fatal(err)
	}
	rows.Next()
	if rec, _ := ask(e, c, entryPoint, time.Second); rec.Status != StatusOK {
		t.Fatal("reader starves Ask:", rec.Status, rec.Error)
	}
	_ = rows.Close()
	// the only write connection being taken, or another process holding the lock, ends at the deadline
	tx, err := s.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	rec, v := ask(e, c, entryPoint, 200*time.Millisecond)
	if took := time.Since(start); took > 2*time.Second || v != (Verdict{}) || rec.Status != StatusError {
		t.Fatal("blocked:", took, rec.Status)
	}
	_ = tx.Rollback()

	path := filepath.Join(t.TempDir(), "shared.sqlite")
	holder := openTestStore(t, path).(*sqliteStore)
	e = testEngine(t, testOptions(openTestStore(t, path), c, replying(goodEntry)))
	tx, err = holder.db.Begin() // BEGIN IMMEDIATE: the file's writer lock
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	start = time.Now()
	rec, _ = ask(e, c, entryPoint, 200*time.Millisecond)
	if took := time.Since(start); took > 2*time.Second || rec.Status != StatusError {
		t.Fatal("blocked on the file lock:", took, rec.Status)
	}
}

func TestDeadlineAndCancel(t *testing.T) {
	c := newClock()
	e, _ := freshEngine(t, c, fakeBackend(func(ctx context.Context) (Reply, error) {
		c.Advance(time.Minute)
		return replying(goodEntry)(ctx)
	}))
	if rec, v := ask(e, c, entryPoint, time.Minute); rec.Status != StatusTimeout || v != (Verdict{}) {
		t.Fatal("answer at the deadline:", rec.Status)
	}
	calls := 0
	e, _ = freshEngine(t, c, fakeBackend(func(ctx context.Context) (Reply, error) { calls++; return replying(goodEntry)(ctx) }))
	ctx, cancel := context.WithCancel(bg)
	cancel()
	p, _ := PromptFor(KindEntry)
	rec, _ := e.Ask(ctx, entryPoint, p, entrySnap, entryBounds, c.Now().Add(time.Minute))
	if calls != 0 || rec.Status != StatusAbandoned || rec.Charge != (Usage{}) || stored(t, e.o.Store, rec.ID).Status != StatusAbandoned {
		t.Fatal("cancelled context:", calls, rec.Status, rec.Charge)
	}
}

func export(t *testing.T, s Store) string {
	t.Helper()
	var buf bytes.Buffer
	if err := s.Export(bg, &buf, Query{}); err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

// seal gives an edited export a trailer that fits, as someone who knows the format would.
func seal(text string) string {
	lines := strings.SplitAfter(strings.TrimSpace(text)+"\n", "\n")
	body := lines[:len(lines)-2]
	return strings.Join(body, "") + fmt.Sprintf(`{"export_trailer":{"records":%d,"sha256":"%x"}}`, len(body), sha256.Sum256([]byte(strings.Join(body, "")))) + "\n"
}

func load(t *testing.T, text string) *Replay {
	t.Helper()
	rp, err := LoadReplay(strings.NewReader(text))
	if err != nil {
		t.Fatal(err)
	}
	return rp
}

func TestReplayNeverLooksAhead(t *testing.T) {
	skip, accept := `{"action":"skip","confidence":1,"reason":""}`, `{"action":"accept","confidence":1,"reason":""}`
	c := newClock()
	e, s := freshEngine(t, c, replying(skip))
	first, _ := ask(e, c, entryPoint, time.Minute)
	c.Advance(6 * time.Hour)
	e.o.Backend = replying(accept)
	later, _ := ask(e, c, entryPoint, time.Minute)
	moved := entrySnap
	moved.Market = map[string]any{"returns": []float64{9}}
	p, _ := PromptFor(KindEntry)
	c.Advance(time.Hour)
	e.Ask(bg, entryPoint, p, moved, entryBounds, c.Now().Add(time.Minute))

	rp := load(t, export(t, s))
	f, _ := entrySnap.Freeze()
	if rec, m := rp.Lookup(entryPoint, f, first.VisibleAtMS); m != Exact || rec.ID != first.ID {
		t.Fatal("first answer:", m, rec.ID)
	}
	if rec, m := rp.Lookup(entryPoint, f, later.VisibleAtMS); m != Exact || rec.ID != later.ID {
		t.Fatal("a later ask with other data hid the exact match:", m)
	}
	// both in force: the earlier one counts
	c = newClock()
	e, s = freshEngine(t, c, replying(skip))
	first, _ = ask(e, c, entryPoint, time.Hour)
	c.Advance(time.Second)
	e.o.Backend = replying(accept)
	later, _ = ask(e, c, entryPoint, time.Hour)
	rp = load(t, export(t, s))
	if rec, _ := rp.Lookup(entryPoint, f, later.VisibleAtMS); rec.ID != first.ID {
		t.Fatal("the later ask overrode the earlier one")
	}
}

func TestExportIsVerified(t *testing.T) {
	c := newClock()
	e, s := freshEngine(t, c, replying(goodEntry))
	ask(e, c, entryPoint, time.Minute)
	ask(e, c, entryPoint, time.Minute)
	text := export(t, s)
	lines := strings.SplitAfter(strings.TrimSpace(text), "\n")
	load(t, text)
	load(t, seal(lines[1]+lines[0]+lines[2])) // line order does not matter
	for name, bad := range map[string]string{
		"cut at a line":  lines[0] + lines[1],
		"cut with count": lines[0] + lines[2],
		"duplicate id":   seal(lines[0] + lines[0] + lines[2]),
		"other order":    lines[1] + lines[0] + lines[2],
		"spaces":         strings.Replace(text, `"seq":`, `"seq": `, 1),
		"no digest":      strings.Replace(text, `,"sha256":`, `,"x":`, 1),
		"after trailer":  text + lines[0],
		"forged verdict": seal(strings.Replace(text, `"verdict_json":{"kind":"entry_review","allow":true`, `"verdict_json":{"kind":"posture","allow":true`, 1)),
		"forged answer":  seal(strings.Replace(text, `\"ratio\":0.5`, `\"ratio\":5`, 1)),
		"no window":      seal(strings.Replace(text, `"expires_at_ms":`, `"expires_at_ms":1,"x":`, 1)),
		"asked later":    seal(strings.Replace(text, `"asked_ms":`, `"asked_ms":9999999999999,"x":`, 1)),
		"answered later": seal(strings.Replace(text, `"answered_ms":`, `"answered_ms":9999999999999,"x":`, 1)),
	} {
		if bad == text {
			t.Fatal(name, "fixture did not change")
		}
		if _, err := LoadReplay(strings.NewReader(bad)); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	widened := load(t, seal(strings.ReplaceAll(text, `"ratio":0.5`, `"ratio":1`)))
	for _, rec := range widened.Records() {
		if rec.Verdict.Ratio != 0.5 {
			t.Fatal("the stored verdict was trusted:", rec.Verdict)
		}
	}
}

func TestForgedPosture(t *testing.T) {
	forged := Record{ID: "f", SchemaVersion: 1, Point: Point{Kind: KindPosture, Policy: "p", Instrument: "a"}, Status: StatusOK,
		AskedMS: 1, AnsweredMS: 2, VisibleAtMS: 10, ExpiresAtMS: 5, ResponseText: postureText("no_new", false, false, 0),
		Verdict: Verdict{Kind: KindPosture, Allow: true, Ratio: 5, AllowLong: true, AllowShort: true}}
	forged.Key = forged.Point.Key()
	file := func() string {
		data, _ := json.Marshal(forged)
		return seal(string(data) + "\n{}")
	}
	if _, err := LoadReplay(strings.NewReader(file())); err == nil {
		t.Fatal("impossible time range loaded")
	}
	if _, v, err := forged.Apply(Bounds{}); err != nil || v.Allow || v.AllowLong || v.Ratio != 0 {
		t.Fatal("stored verdict returned as is:", v, err)
	}
	forged.ExpiresAtMS = 11 + MaxPostureTTL.Milliseconds()
	if _, err := LoadReplay(strings.NewReader(file())); err == nil {
		t.Fatal("a posture valid for longer than any engine allows loaded")
	}
	forged.ExpiresAtMS = 100
	rp := load(t, file())
	rec, state := rp.PostureAt("p", "a", 50)
	if state != PostureActive || rec.Verdict.Allow || rec.Verdict.AllowLong || rec.Verdict.Ratio != 0 {
		t.Fatal(state, rec.Verdict)
	}
	for _, ratio := range []float64{-1, math.Inf(1), math.NaN()} {
		bad := forged
		bad.Verdict.Ratio = ratio
		if _, v, err := bad.Apply(Bounds{}); err == nil || v != (Verdict{}) {
			t.Fatal("unusable ratio accepted:", ratio)
		}
	}
}

func TestBudgetBounds(t *testing.T) {
	c := newClock()
	usageReply := func(in, out int) fakeBackend {
		return func(context.Context) (Reply, error) {
			return Reply{Text: goodEntry, StopReason: "stop", UsageKnown: true, InTokens: in, OutTokens: out}, nil
		}
	}
	e, _ := freshEngine(t, c, usageReply(0, 0))
	rec, _ := ask(e, c, entryPoint, time.Minute)
	p, _ := PromptFor(KindEntry)
	schema, _ := Schema(KindEntry)
	full := int64(len(p.System)+len(rec.InputJSON)+len(schema)) + reserveOverhead + defaultMaxTokens
	if rec.UsageKnown || rec.Charge.Tokens != full || rec.Status != StatusOK {
		t.Fatal("zero usage must keep the reservation:", rec.Charge, full)
	}
	for _, bad := range [][2]int{{math.MaxInt64, math.MaxInt64}, {maxUsageTokens + 1, 1}, {1, -1}, {-1, 1}} {
		e, _ = freshEngine(t, c, usageReply(bad[0], bad[1]))
		rec, v := ask(e, c, entryPoint, time.Minute)
		if rec.Status != StatusError || v != (Verdict{}) || rec.Charge.Tokens < full-1000 || rec.Charge.Tokens > 2*maxUsageTokens {
			t.Fatal("absurd usage:", bad, rec.Status, rec.Charge)
		}
	}
	// one call overshooting the reservation closes the day
	e, _ = freshEngine(t, c, usageReply(2_000_000, 10))
	if rec, _ := ask(e, c, entryPoint, time.Minute); rec.Status != StatusOK {
		t.Fatal(rec.Status)
	}
	if rec, _ := ask(e, c, entryPoint, time.Minute); rec.Status != StatusOverBudget {
		t.Fatal("after an overshoot:", rec.Status)
	}
	if (Budget{CallsPerDay: math.MaxInt, TokensPerDay: math.MaxInt64}).exceededBy(Usage{Tokens: 10}, Usage{Calls: 1, Tokens: math.MaxInt64 - 5}) != true {
		t.Fatal("overflow")
	}
}

func pushed(t *testing.T, e *Engine, action string, long, short bool) Record {
	t.Helper()
	rec, _, err := e.Push(bg, PushedPosture{Policy: "p", Instrument: "a", TTL: time.Hour, Answer: json.RawMessage(postureText(action, long, short, 1))})
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

func TestSourcesAreCombined(t *testing.T) {
	c := newClock()
	e, s := freshEngine(t, c, replying(postureText("no_new", false, false, 0)))
	p, _ := PromptFor(KindPosture)
	own, _ := e.Ask(bg, Point{Kind: KindPosture, Policy: "p", Instrument: "a"}, p, entrySnap, Bounds{}, c.Now().Add(time.Minute))
	var tl Timeline
	tl.Put(own)
	c.Advance(time.Second)
	push := pushed(t, e, "normal", true, true)
	tl.Put(push)
	rp := load(t, export(t, s))
	for _, at := range []func() (Record, PostureState){
		func() (Record, PostureState) { return tl.At("p", "a", push.VisibleAtMS) },
		func() (Record, PostureState) { return rp.PostureAt("p", "a", push.VisibleAtMS) },
	} {
		if rec, state := at(); state != PostureActive || rec.Verdict.Allow || rec.Verdict.AllowLong {
			t.Fatal("a push replaced the engine's posture:", state, rec.Verdict)
		}
	}
}

func TestOrderingSurvivesClockAndSlowAnswers(t *testing.T) {
	c := newClock()
	e, s := freshEngine(t, c, nil)
	var tl Timeline
	tl.Put(pushed(t, e, "normal", true, true))
	c.Advance(-time.Minute)
	stricterRec := pushed(t, e, "no_new", false, false)
	tl.Put(stricterRec)
	if rec, state := tl.At("p", "a", stricterRec.VisibleAtMS); state != PostureActive || rec.ID != stricterRec.ID {
		t.Fatal("the newer posture was dropped after the clock stepped back:", state)
	}
	// a restarted engine does not go back either
	again := testEngine(t, testOptions(s, c, nil))
	if rec := again.newRecord(entryPoint, ModePaper); rec.AskedMS < stricterRec.AskedMS {
		t.Fatal("timestamps went back after a restart")
	}
	// a slow answer to an older question
	old := stricterRec
	old.ID, old.AskedMS, old.VisibleAtMS, old.Mode = "old", stricterRec.AskedMS-1000, stricterRec.VisibleAtMS+5000, ModePush
	old.Verdict = Verdict{Kind: KindPosture, Allow: true, Ratio: 1, AllowLong: true, AllowShort: true}
	old.ExpiresAtMS = old.VisibleAtMS + 1000
	tl.Put(old)
	if rec, _ := tl.At("p", "a", old.VisibleAtMS); rec.ID != stricterRec.ID {
		t.Fatal("a slow old answer replaced the newer one")
	}
	h := index([]Record{old, stricterRec})
	if rec, _ := h.PostureAt("p", "a", old.VisibleAtMS); rec.ID != stricterRec.ID {
		t.Fatal("replay: a slow old answer replaced the newer one")
	}
}

func TestShadowIsNeverApplied(t *testing.T) {
	c := newClock()
	o := testOptions(openTestStore(t, ""), c, nil)
	o.Mode = ModeShadow
	e := testEngine(t, o)
	rec := pushed(t, e, "normal", true, true)
	var tl Timeline
	var shadow ShadowTimeline
	tl.Put(rec)
	shadow.Put(rec)
	if _, state := tl.At("p", "a", rec.VisibleAtMS); rec.Mode != ModeShadow || state != PostureNone {
		t.Fatal("shadow applied:", rec.Mode, state)
	}
	if _, state := shadow.At("p", "a", rec.VisibleAtMS); state != PostureActive {
		t.Fatal(state)
	}
}

func TestSecretsStayOut(t *testing.T) {
	const secret = "dXNlcjpwYXNz"
	for _, text := range []string{`Authorization: Basic ` + secret, `{\"api_key\":\"` + secret + `\"}`, `GET /x?key=` + secret + `&a=1`,
		`x-api-key ` + secret, `bad credential 0123456789abcdef0123456789abcdef.` + secret + `AbCd`} {
		if got := redact(text); strings.Contains(got, secret) {
			t.Error("not redacted:", got)
		}
	}
	core, logs := observer.New(zap.DebugLevel)
	previous := log.L()
	log.ReplaceGlobals(zap.New(core), &log.ZapProperties{Core: core, Level: zap.NewAtomicLevel()})
	defer log.ReplaceGlobals(previous, &log.ZapProperties{Core: previous.Core(), Level: zap.NewAtomicLevel()})
	c := newClock()
	o := testOptions(openTestStore(t, ""), c, fakeBackend(func(context.Context) (Reply, error) {
		panic("Bearer abcdefgh12345 and opaque-configured-value")
	}))
	o.Secrets = []string{"opaque-configured-value"}
	rec, _ := ask(testEngine(t, o), c, entryPoint, time.Minute)
	all := rec.Error
	for _, entry := range logs.All() {
		data, _ := json.Marshal(entry.ContextMap())
		all += entry.Message + string(data)
	}
	if logs.Len() == 0 || rec.Status != StatusError {
		t.Fatal("panic not logged:", rec.Status)
	}
	for _, s := range []string{"abcdefgh12345", "opaque-configured-value"} {
		if strings.Contains(all, s) {
			t.Error("secret in record or log:", s)
		}
	}
}

func TestInputsAreCrossChecked(t *testing.T) {
	c := newClock()
	calls := 0
	e, _ := freshEngine(t, c, fakeBackend(func(ctx context.Context) (Reply, error) {
		calls++
		return replying(`{"action":"accept","confidence":1,"reason":""}`)(ctx)
	}))
	entry, _ := PromptFor(KindEntry)
	posture, _ := PromptFor(KindPosture)
	with := func(f func(*Point)) Point { pt := entryPoint; f(&pt); return pt }
	short := Bounds{Side: SideShort, RefPrice: 100}
	for name, in := range map[string]struct {
		pt Point
		p  Prompt
		b  Bounds
	}{
		"side":        {entryPoint, entry, short},
		"no side":     {with(func(p *Point) { p.Side = "" }), entry, Bounds{RefPrice: 100}},
		"prompt":      {entryPoint, posture, entryBounds},
		"no policy":   {with(func(p *Point) { p.Policy = "" }), entry, entryBounds},
		"no symbol":   {with(func(p *Point) { p.Instrument = "" }), entry, entryBounds},
		"bad utf8":    {with(func(p *Point) { p.Tag = "\xff" }), entry, entryBounds},
		"stop unsaid": {entryPoint, entry, Bounds{Side: SideLong, RefPrice: 100, StopPrice: 90}},
	} {
		rec, v := e.Ask(bg, in.pt, in.p, entrySnap, in.b, c.Now().Add(time.Minute))
		if rec.Status != StatusError || v != (Verdict{}) || stored(t, e.o.Store, rec.ID).Status != StatusError {
			t.Errorf("%s: %s", name, rec.Status)
		}
	}
	if calls != 0 {
		t.Error("asked with inconsistent input")
	}
}

func TestMarkIsGuarded(t *testing.T) {
	c := newClock()
	e, s := freshEngine(t, c, replying(goodEntry))
	ok, _ := ask(e, c, entryPoint, time.Minute)
	bad, _ := ask(e, c, entryPoint, -time.Second)
	for name, err := range map[string]error{
		"not ok":          s.Mark(bg, bad.ID, EffectPassed, "1"),
		"unknown effect":  s.Mark(bg, ok.ID, "nonsense", ""),
		"order, no trade": s.Mark(bg, ok.ID, EffectBlocked, "1"),
	} {
		if err == nil {
			t.Error(name, "accepted")
		}
	}
	for _, order := range []string{"7", ""} {
		if err := s.Mark(bg, ok.ID, EffectPassed, order); err != nil {
			t.Fatal(err)
		}
	}
	if got := stored(t, s, ok.ID); got.OrderID != "7" {
		t.Fatal("order ID erased:", got.OrderID)
	}
}

func TestSmallRules(t *testing.T) {
	for name, raw := range map[string]string{
		"unknown null": `{"action":"skip","confidence":1,"reason":"","leverage":null}`,
		"line sep":     `{"action":"skip","confidence":1,"reason":"a\u2028b"}`,
		"paragraph":    `{"action":"skip","confidence":1,"reason":"a\u2029b"}`,
		"zero width":   `{"action":"skip","confidence":1,"reason":"a\u200bb"}`,
		"tag char":     `{"action":"skip","confidence":1,"reason":"a\udb40\udc41b"}`,
	} {
		if _, _, err := Validate(KindEntry, []byte(raw), Bounds{NoStop: true}); err == nil {
			t.Error("accepted", name)
		}
	}
	c := newClock()
	e, _ := freshEngine(t, c, fakeBackend(func(ctx context.Context) (Reply, error) {
		r, _ := replying(goodEntry)(ctx)
		r.Model = strings.Repeat("m", 10000)
		return r, nil
	}))
	if rec, _ := ask(e, c, entryPoint, time.Minute); len(rec.Model) > maxModelBytes {
		t.Error("unbounded model name")
	}
	if _, _, err := e.Push(bg, PushedPosture{Policy: "p", Instrument: "a", TTL: time.Hour, SourceRef: strings.Repeat("s", maxSourceBytes+1),
		Answer: json.RawMessage(postureText("normal", true, true, 1))}); err == nil {
		t.Error("unbounded source ref")
	}
	a, _ := Snapshot{Market: map[string]any{"x": []int(nil), "y": map[string]any(nil)}}.Freeze()
	b, _ := Snapshot{Market: map[string]any{"x": []any{}, "y": map[string]int{}}, Account: map[string]any{}, Limits: map[string]any{}}.Freeze()
	if a.MarketHash != b.MarketHash || a.AccountHash != b.AccountHash {
		t.Error("nil and empty differ:", string(a.JSON), string(b.JSON))
	}
	if (Point{Policy: "\xff"}).Key() != "" || (Point{Policy: "\xfe"}).Key() != "" {
		t.Error("invalid UTF-8 has a key")
	}
	exit, _ := PromptFor(KindExit)
	if !strings.Contains(exit.System, "hold: change nothing. Existing stops and exits of the strategy stay active. This is the conservative action.") {
		t.Error("hold is not labelled conservative")
	}
}

func TestVerdictAccessors(t *testing.T) {
	read := func(kind Kind, fields string, b Bounds) Verdict {
		_, v, err := Validate(kind, answer(fields), b)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	all := func(v Verdict) (out string) {
		for _, f := range []func() (float64, bool){v.EntryScale, v.CloseFraction,
			func() (float64, bool) { return v.Scale(SideLong) }, func() (float64, bool) { return v.Scale(SideShort) }} {
			if ratio, ok := f(); ok {
				out += strconv.FormatFloat(ratio, 'g', -1, 64) + " "
			} else if ratio != 0 {
				out += "non-zero on false "
			} else {
				out += "- "
			}
		}
		return out
	}
	long := Bounds{Side: SideLong, RefPrice: 100, NoStop: true}
	for want, v := range map[string]Verdict{
		"- - - - ":    {},
		"0.5 - - - ":  read(KindEntry, `"action":"reduce","ratio":0.5`, long),
		"- 1 - - ":    read(KindExit, `"action":"exit"`, long),
		"- - 0.25 - ": read(KindPosture, `"action":"long_only","allow_long":true,"allow_short":false,"ratio":0.25`, Bounds{}),
	} {
		if got := all(v); got != want {
			t.Errorf("%+v: %q, want %q", v, got, want)
		}
	}
	for _, v := range []Verdict{
		read(KindExit, `"action":"tighten_stop","stop_price":90`, long),
		read(KindPosture, `"action":"reduce","allow_long":true,"allow_short":true,"ratio":0`, Bounds{}),
		read(KindEntry, `"action":"skip"`, long),
	} {
		if got := all(v); got != "- - - - " {
			t.Errorf("%+v reads a size: %q", v, got)
		}
	}
}
