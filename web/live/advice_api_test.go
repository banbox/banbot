package live

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/ledger"
	llm "github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/live/advice"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/gofiber/fiber/v2"
)

type adviceBackend struct{ text string }

func (b *adviceBackend) Call(context.Context, string, string, json.RawMessage, int) (llm.Reply, error) {
	return llm.Reply{Text: b.text, Model: "m1", StopReason: "stop", InTokens: 100, OutTokens: 10, UsageKnown: true}, nil
}

// fakeAdvice is the advice of a run built from the real engine, store and timeline.
type fakeAdvice struct {
	engine   *llm.Engine
	store    llm.Store
	timeline llm.Timeline
	backend  *adviceBackend
	pushes   int
	pushErr  error
	account  string
	failed   string
	review   *advice.Review
}

func newFakeAdvice(t *testing.T) *fakeAdvice {
	t.Helper()
	store, err := llm.OpenStore(t.Context(), filepath.Join(t.TempDir(), "advice.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	backend := &adviceBackend{}
	engine, err := llm.NewEngine(t.Context(), llm.Options{Backend: backend, Store: store, Mode: llm.ModePaper, Identity: "bot a",
		PostureTTL: 2 * time.Hour, Budget: llm.Budget{CallsPerDay: 100, TokensPerDay: 1_000_000}})
	if err != nil {
		t.Fatal(err)
	}
	return &fakeAdvice{engine: engine, store: store, backend: backend, account: "acc"}
}

// ask records a builtin posture of an account.
func (f *fakeAdvice) ask(t *testing.T, account, answer string) llm.Record {
	t.Helper()
	// decisions of one millisecond are ordered by the random part of their IDs; the tests expect ask order
	time.Sleep(2 * time.Millisecond)
	f.backend.text = answer
	prompt, _ := llm.PromptFor(llm.KindPosture)
	point := llm.Point{Kind: llm.KindPosture, Policy: "trend", Account: account, Instrument: "*", BarEndMS: time.Now().UnixMilli()}
	rec, _ := f.engine.Ask(t.Context(), point, prompt, llm.Snapshot{AsOfMS: 1, Market: map[string]any{"ret": 0.1},
		Account: map[string]any{"exposure_ratio": 0.2}}, llm.Bounds{}, time.Now().Add(time.Minute))
	if rec.Status != llm.StatusOK {
		t.Fatalf("ask: %s %s", rec.Status, rec.Error)
	}
	f.timeline.Put(rec)
	return rec
}

func (f *fakeAdvice) Status() advice.Status {
	rec, state := f.timeline.At("trend", "*", time.Now().UnixMilli())
	p := advice.Posture{Policy: "trend", Instrument: "*", State: "none", Applied: true, Bars: 12, BarsWanted: 48}
	if state == llm.PostureActive {
		p.State, p.RecordID, p.Ratio, p.Reason = "active", rec.ID, rec.Verdict.Ratio, rec.Reason
		p.AllowLong, p.AllowShort = rec.Verdict.AllowLong, rec.Verdict.AllowShort
	}
	return advice.Status{Mode: "paper", Source: "push", EveryMS: 3600_000, TTLMS: 7200_000, Review: f.review,
		Entries: advice.EntryCounts{Passed: 4, Scaled: 1, Blocked: 2, ByReason: map[string]int64{"advice_direction": 2}}, Account: f.account, Failed: f.failed, ClockLeadMS: 5, SharedUsage: llm.Usage{Calls: 9}, Postures: []advice.Posture{p},
		Usage: llm.Usage{Calls: 3, Tokens: 30, USD: 0.4, EstimatedUSD: 0.1}, Limits: llm.Budget{CallsPerDay: 100},
		Breaker: "failed at https://u:pw@host/v1 with key sk-abcdefghijklmnopqrstuvwxyz012345", LastError: "timeout"}
}

func (f *fakeAdvice) Store() llm.Store { return f.store }

func (f *fakeAdvice) Identity() string { return "bot a" }

func (f *fakeAdvice) PushPosture(p llm.PushedPosture) (llm.Pushed, error) {
	f.pushes++
	if f.pushErr != nil {
		// a record that comes with an error is not a success
		return llm.Pushed{Record: llm.Record{ID: "partial", Status: llm.StatusOK}}, f.pushErr
	}
	rec, _, err := f.engine.Push(context.Background(), p)
	out := llm.Pushed{Record: rec}
	if err == nil {
		if old, ok := f.timeline.Replaced(rec); ok {
			out.ReplacedID, out.Looser = old.ID, rec.Verdict.Looser(old.Verdict)
		}
		f.timeline.Put(rec)
	}
	return out, err
}

const (
	noNew     = `{"action":"no_new","ratio":0,"allow_long":false,"allow_short":false,"confidence":0.9,"reason":"<script>alert(1)</script> [x](http://e)"}`
	normal    = `{"action":"normal","ratio":1,"allow_long":true,"allow_short":true,"confidence":0.8,"reason":"calm"}`
	pushBody  = `{"policy":"trend","instrument":"*","ttl_ms":60000,"model":"m2","source_ref":"site-1","usage":{"in_tokens":5,"out_tokens":2},"answer":` + normal + `}`
	pushRoute = "/api/bot/advice/posture"
)

// adviceApp serves the dashboard of account acc with advice in push mode bound, unless fake is nil.
func adviceApp(t *testing.T, fake *fakeAdvice, mutate func(*config.AIAdviceConfig)) (*fiber.App, *apiHandlers) {
	t.Helper()
	app, h := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	h.Deps.DefaultAccount = "acc"
	section := &config.AIAdviceConfig{Mode: config.AdvicePaper, Posture: config.AIAdvicePosture{Source: config.PosturePush, TTL: "1h"}}
	if mutate != nil {
		mutate(section)
	}
	h.Deps.ConfigView().AIAdvice = section
	if h.Deps.ConfigView().AIAdvice != section {
		t.Fatal("configuration is not shared")
	}
	if fake != nil {
		h.Dashboard.Advice.Bind(fake)
	}
	return app, h
}

func adviceCall(t *testing.T, app *fiber.App, method, path, user, account, body string) (int, string) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if user != "" {
		req.Header.Set("X-Authorization", "Bearer "+liveMCPToken(t, user))
	}
	req.Header.Set("X-Account", account)
	resp, err := app.Test(req, 120000)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(raw)
}

func TestAdviceStatusDisabledAndMissingRoute(t *testing.T) {
	app, _ := adviceApp(t, nil, nil)
	code, body := adviceCall(t, app, http.MethodGet, "/api/bot/advice/status", "reader", "acc", "")
	if code != 200 || !strings.Contains(body, `"enabled":false`) {
		t.Fatalf("disabled: %d %s", code, body)
	}
	for _, path := range []string{"/api/bot/advice/decisions", "/api/bot/advice/score"} {
		if code, body = adviceCall(t, app, http.MethodGet, path, "reader", "acc", ""); code != 200 || !strings.Contains(body, `"enabled":false`) {
			t.Fatalf("%s: %d %s", path, code, body)
		}
	}
	if code, body = adviceCall(t, app, http.MethodGet, "/api/bot/advice/export", "reader", "acc", ""); code != 404 {
		t.Fatalf("export: %d %s", code, body)
	}
	// an engine without the feature has no such route, which callers tell apart from a disabled one
	if code, _ = adviceCall(t, app, http.MethodGet, "/api/bot/advice_unknown", "reader", "acc", ""); code != 404 {
		t.Fatalf("unknown route = %d", code)
	}
}

func TestAdviceReadsAreScopedAndBounded(t *testing.T) {
	fake := newFakeAdvice(t)
	mine := fake.ask(t, "acc", noNew)
	foreign := fake.ask(t, "foreign", noNew)
	second := fake.ask(t, "acc", noNew)
	app, _ := adviceApp(t, fake, nil)
	get := func(path string) (int, string) {
		return adviceCall(t, app, http.MethodGet, "/api/bot/advice/"+path, "reader", "acc", "")
	}
	code, body := get("decisions")
	if code != 200 || strings.Contains(body, foreign.ID) || !strings.Contains(body, mine.ID) ||
		strings.Contains(body, "input_json") || strings.Contains(body, "response_text") {
		t.Fatalf("list: %d %s", code, body)
	}
	var page struct {
		Items []struct {
			ID, Action, Reason string
			Hypothetical       bool
		}
		NextCursor string `json:"next_cursor"`
	}
	_, body = get("decisions?limit=1")
	if err := json.Unmarshal([]byte(body), &page); err != nil || len(page.Items) != 1 || page.Items[0].ID != second.ID || page.NextCursor == "" {
		t.Fatalf("page: %s", body)
	}
	_, body = get("decisions?limit=1&cursor=" + page.NextCursor)
	if !strings.Contains(body, mine.ID) || strings.Contains(body, "next_cursor") {
		t.Fatalf("second page: %s", body)
	}
	if code, _ = get("decisions?limit=101"); code != 400 {
		t.Fatalf("limit 101 = %d", code)
	}
	code, body = get("decisions?id=" + mine.ID)
	if code != 200 || !strings.Contains(body, "input_json") || !strings.Contains(body, "response_text") {
		t.Fatalf("detail: %d %s", code, body)
	}
	if code, body = get("decisions?id=" + foreign.ID); code != 404 {
		t.Fatalf("foreign detail: %d %s", code, body)
	}
	if code, body = get("decisions?cursor=" + foreign.ID); code != 400 {
		t.Fatalf("foreign cursor: %d %s", code, body)
	}
	code, body = get("status")
	if code != 200 || !strings.Contains(body, `"state":"active"`) || !strings.Contains(body, second.ID) ||
		strings.Contains(body, "pw@host") || strings.Contains(body, "sk-abc") {
		t.Fatalf("status: %d %s", code, body)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/bot/advice/export", nil)
	req.Header.Set("X-Authorization", "Bearer "+liveMCPToken(t, "reader"))
	req.Header.Set("X-Account", "acc")
	resp, err := app.Test(req, 120000)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	replay, err := llm.LoadReplay(strings.NewReader(string(raw)))
	if err != nil || len(replay.Records()) != 2 || strings.Contains(string(raw), foreign.ID) ||
		!strings.Contains(resp.Header.Get("Content-Disposition"), "advice.jsonl") {
		t.Fatalf("export: %v %s", err, raw)
	}
	for _, user := range []string{"", "foreign-admin"} {
		if code, _ = adviceCall(t, app, http.MethodGet, "/api/bot/advice/decisions", user, "acc", ""); code != 401 && code != 403 {
			t.Fatalf("%q read = %d", user, code)
		}
	}
}

// Decisions asked in the same millisecond are ordered by ID, and pages still show each exactly once.
func TestAdvicePagingWithEqualTimes(t *testing.T) {
	fake := newFakeAdvice(t)
	now := time.Now().UnixMilli()
	want := map[string]bool{}
	for i := range 7 {
		rec := llm.Record{ID: "r" + strconv.Itoa(i), Point: llm.Point{Kind: llm.KindPosture, Account: "acc"}, Identity: fake.Identity(),
			Status: llm.StatusPending, AskedMS: now}
		if err := fake.store.Begin(t.Context(), rec); err != nil {
			t.Fatal(err)
		}
		want[rec.ID] = true
	}
	app, _ := adviceApp(t, fake, nil)
	seen, cursor := map[string]bool{}, ""
	for range len(want) {
		_, body := adviceCall(t, app, http.MethodGet, "/api/bot/advice/decisions?limit=2&cursor="+cursor, "reader", "acc", "")
		var page struct {
			Items      []struct{ ID string }
			NextCursor string `json:"next_cursor"`
		}
		if err := json.Unmarshal([]byte(body), &page); err != nil {
			t.Fatal(body)
		}
		for _, item := range page.Items {
			if seen[item.ID] {
				t.Fatalf("%s listed twice", item.ID)
			}
			seen[item.ID] = true
		}
		if cursor = page.NextCursor; cursor == "" {
			break
		}
	}
	if !maps.Equal(seen, want) {
		t.Fatalf("listed %v, want %v", seen, want)
	}
}

func TestAdvicePushPermissions(t *testing.T) {
	fake := newFakeAdvice(t)
	app, h := adviceApp(t, fake, nil)
	audited := func() int {
		records, err := h.Remote.RemoteAudit(control.RemoteAuditFilter{Account: "acc", Action: "advice_posture"})
		if err != nil {
			t.Fatal(err)
		}
		return len(records)
	}
	for _, user := range []string{"reader", "operator", "trader", "foreign-admin", "", "typo"} {
		code, body := adviceCall(t, app, http.MethodPost, pushRoute, user, "acc", pushBody)
		if code != 401 && code != 403 {
			t.Errorf("%q push = %d %s", user, code, body)
		}
	}
	// an administrator of another account may not push here, nor may one name an account this robot does not serve
	if code, _ := adviceCall(t, app, http.MethodPost, pushRoute, "foreign-admin", "foreign", pushBody); code != 403 {
		t.Errorf("foreign account push = %d", code)
	}
	// MCP keys of every level are refused: they are no login, even when their owner administers the account
	store, err := h.ConnectService().Store()
	if err != nil {
		t.Fatal(err)
	}
	for _, level := range []pairing.Level{pairing.LevelRead, pairing.LevelOperate, pairing.LevelTrade} {
		key, _, err := store.CreateToken(pairing.Creator{Name: "trading-admin", Human: true, MaxLevel: pairing.LevelTrade},
			pairing.Spec{Label: "test", Audience: pairing.AudienceLive, Level: level, Scope: []string{"acc"}})
		if err != nil {
			t.Fatal(err)
		}
		for _, header := range []string{"Authorization", "X-Authorization"} {
			req := httptest.NewRequest(http.MethodPost, pushRoute, strings.NewReader(pushBody))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set(header, "Bearer "+key)
			req.Header.Set("X-Account", "acc")
			resp, err := app.Test(req, 120000)
			if err != nil || resp.StatusCode != 401 {
				t.Errorf("MCP %s key push = %v %v", level, resp.StatusCode, err)
			}
		}
	}
	if fake.pushes != 0 || audited() != 0 {
		t.Fatalf("refused callers reached the service: %d pushes, %d audit records", fake.pushes, audited())
	}
	code, body := adviceCall(t, app, http.MethodPost, pushRoute, "trading-admin", "acc", pushBody)
	if code != 200 || !strings.Contains(body, `"status":"ok"`) || fake.pushes != 1 || audited() != 1 {
		t.Fatalf("admin push: %d %s audit=%d", code, body, audited())
	}
	if code, body = adviceCall(t, app, http.MethodPost, pushRoute, "trading-admin", "acc", pushBody); code != 429 || fake.pushes != 1 {
		t.Fatalf("second push: %d %s", code, body)
	}
	app, _ = adviceApp(t, nil, nil)
	if code, body = adviceCall(t, app, http.MethodPost, pushRoute, "trading-admin", "acc", pushBody); code != 409 {
		t.Fatalf("unbound push: %d %s", code, body)
	}
}

func TestAdvicePushRefusals(t *testing.T) {
	for name, tc := range map[string]struct {
		env    core.EnvKind
		cfgEnv string
		mutate func(*config.AIAdviceConfig)
		body   string
		status int
	}{
		"real":            {env: core.EnvProd, status: 403},
		"testnet":         {env: core.EnvTest, status: 403},
		"config prod":     {cfgEnv: "prod", status: 403},
		"builtin source":  {mutate: func(a *config.AIAdviceConfig) { a.Posture.Source = config.PostureBuiltin }, status: 409},
		"mode off":        {mutate: func(a *config.AIAdviceConfig) { a.Mode = config.AdviceOff }, status: 409},
		"ttl over config": {body: strings.Replace(pushBody, "60000", "3600001", 1), status: 400},
		"ttl zero":        {body: strings.Replace(pushBody, "60000", "0", 1), status: 400},
		"client verdict":  {body: strings.Replace(pushBody, `"policy"`, `"verdict":{"allow":true},"policy"`, 1), status: 400},
		"invalid answer":  {body: strings.Replace(pushBody, `"ratio":1`, `"ratio":2`, 1), status: 400},
		"contradiction":   {body: strings.Replace(pushBody, `"allow_long":true`, `"allow_long":false`, 1), status: 400},
		"no answer":       {body: `{"policy":"trend","instrument":"*","ttl_ms":1}`, status: 400},
		"text direction":  {body: strings.Replace(pushBody, "site-1", "safe\u202egnp.exe", 1), status: 400},
		"separator":       {body: strings.Replace(pushBody, "site-1", "a\u2028b", 1), status: 400},
		"zero width":      {body: strings.Replace(pushBody, `"m2"`, "\"m\u200b2\"", 1), status: 400},
		"control chars":   {body: strings.Replace(pushBody, "site-1", `a\nb`, 1), status: 400},
		"long source":     {body: strings.Replace(pushBody, "site-1", strings.Repeat("a", 257), 1), status: 400},
		"large body":      {body: pushBody + strings.Repeat(" ", 20<<10), status: 413},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeAdvice(t)
			app, h := adviceApp(t, fake, tc.mutate)
			if tc.env != core.EnvDryRun {
				h.Deps.Core.SetEnv(tc.env)
			}
			h.Deps.ConfigView().Env = tc.cfgEnv
			body := tc.body
			if body == "" {
				body = pushBody
			}
			code, reply := adviceCall(t, app, http.MethodPost, pushRoute, "trading-admin", "acc", body)
			if code != tc.status {
				t.Fatalf("= %d %s, want %d", code, reply, tc.status)
			}
			if rec, state := fake.timeline.At("trend", "*", time.Now().UnixMilli()); state == llm.PostureActive {
				t.Fatalf("a refused push took effect: %+v", rec)
			}
		})
	}
}

// pushOnce sends a push through a robot of its own, whose rate limit is unused, and returns its audit row.
func pushOnce(t *testing.T, fake *fakeAdvice, answer string) (code int, reply string, row control.RemoteAuditRecord) {
	t.Helper()
	app, h := adviceApp(t, fake, nil)
	code, reply = adviceCall(t, app, http.MethodPost, pushRoute, "trading-admin", "acc", strings.Replace(pushBody, normal, answer, 1))
	rows, err := h.Remote.RemoteAudit(control.RemoteAuditFilter{Account: "acc", Action: control.RemoteActionAdvicePosture})
	if err != nil || len(rows) != 1 || rows[0].Advice == nil {
		t.Fatalf("audit %+v %v", rows, err)
	}
	return code, reply, rows[0]
}

// Among pushed postures the newest is what the source says now, also when it allows more; the audit tells so.
func TestAdvicePushReplacesThePushBefore(t *testing.T) {
	fake := newFakeAdvice(t)
	_, _, first := pushOnce(t, fake, noNew)
	if a := first.Advice; first.Status != "recorded" || first.Actor != "trading-admin" || first.Source != control.RemoteSourceWeb || a.DecisionID == "" || a.Policy != "trend" || a.Instrument != "*" ||
		a.Verdict == nil || *a.Verdict != (control.RemoteAdviceVerdict{}) || a.ReplacedID != "" || a.Looser {
		t.Fatalf("%+v %+v", first, first.Advice)
	}
	code, reply, second := pushOnce(t, fake, normal)
	if a := second.Advice; code != 200 || a.ReplacedID != first.Advice.DecisionID || !a.Looser || *a.Verdict != (control.RemoteAdviceVerdict{AllowLong: true, AllowShort: true, Ratio: 1}) || !strings.Contains(reply, a.DecisionID) {
		t.Fatalf("%d %s %+v", code, reply, a)
	}
	if rec, state := fake.timeline.At("trend", "*", time.Now().UnixMilli()); state != llm.PostureActive || rec.ID != second.Advice.DecisionID || rec.Verdict.Ratio != 1 || !rec.Verdict.AllowLong {
		t.Fatalf("%v %+v", state, rec)
	}
	if _, _, third := pushOnce(t, fake, noNew); third.Advice.ReplacedID != second.Advice.DecisionID || third.Advice.Looser {
		t.Fatalf("%+v", third.Advice)
	}
	code, _, bad := pushOnce(t, fake, strings.Replace(normal, `"ratio":1`, `"ratio":2`, 1))
	if a := bad.Advice; code != 400 || bad.Status != "refused" || a.DecisionID == "" || a.Verdict != nil || a.ReplacedID != "" {
		t.Fatalf("%d %+v %+v", code, bad, a)
	}
}

// Across sources the stricter one counts, whichever is newer.
func TestAdvicePushAndBuiltinCombine(t *testing.T) {
	for _, builtinFirst := range []bool{true, false} {
		fake := newFakeAdvice(t)
		if builtinFirst {
			fake.ask(t, "acc", noNew)
		}
		if _, _, row := pushOnce(t, fake, normal); row.Advice.ReplacedID != "" { // a posture of another source stays
			t.Fatalf("%+v", row.Advice)
		}
		if !builtinFirst {
			fake.ask(t, "acc", noNew)
		}
		rec, state := fake.timeline.At("trend", "*", time.Now().UnixMilli())
		if v := rec.Verdict; state != llm.PostureActive || v.AllowLong || v.AllowShort || v.Ratio != 0 {
			t.Fatalf("a pushed posture loosened the builtin one: %+v", v)
		}
	}
}

// Every attempt of an administrator uses up the interval, and a flood of them leaves two rows.
func TestAdviceRefusedPushesAreLimitedAndAudited(t *testing.T) {
	fake := newFakeAdvice(t)
	app, h := adviceApp(t, fake, nil)
	tooLong := strings.Replace(pushBody, "60000", "999999999", 1)
	if code, body := adviceCall(t, app, http.MethodPost, pushRoute, "trading-admin", "acc", tooLong); code != 400 {
		t.Fatalf("%d %s", code, body)
	}
	for range 5 {
		if code, body := adviceCall(t, app, http.MethodPost, pushRoute, "trading-admin", "acc", pushBody); code != 429 {
			t.Fatalf("%d %s", code, body)
		}
	}
	rows, err := h.Remote.RemoteAudit(control.RemoteAuditFilter{Account: "acc", Action: control.RemoteActionAdvicePosture})
	if err != nil || len(rows) != 2 || fake.pushes != 0 {
		t.Fatalf("%d rows, %d pushes, %v", len(rows), fake.pushes, err)
	}
	got := map[string]bool{}
	for _, r := range rows {
		got[r.Status] = r.Advice != nil && r.Advice.Policy == "trend" && r.Advice.Instrument == "*" && r.Advice.DecisionID == "" && r.Advice.Verdict == nil
	}
	if !got["refused"] || !got["rate_limited"] {
		t.Fatalf("%+v", rows)
	}
}

// The role comes before the body: a caller without it learns nothing about the input, not even with the role next to it.
func TestAdvicePushRoleComesFirst(t *testing.T) {
	fake := newFakeAdvice(t)
	app, h := adviceApp(t, fake, nil)
	server := h.Deps.ConfigView().APIServer
	server.Users = append(server.Users, &config.UserConfig{Username: "acc-trader", Password: "p", AccRoles: map[string]string{"acc": "trade"}})
	for _, user := range []string{"reader", "acc-trader"} {
		for _, body := range []string{"{", pushBody + strings.Repeat(" ", 20<<10), pushBody} {
			if code, reply := adviceCall(t, app, http.MethodPost, pushRoute, user, "acc", body); code != 403 || !strings.Contains(reply, "admin account role required") {
				t.Errorf("%s: %d %s", user, code, reply)
			}
		}
	}
	h.Deps.Core.SetMode(core.ModeBacktest)
	if code, reply := adviceCall(t, app, http.MethodPost, pushRoute, "trading-admin", "acc", pushBody); code != 403 || fake.pushes != 0 {
		t.Errorf("a run that is not live: %d %s", code, reply)
	}
}

// A compressed body is refused before it is unpacked, on every route of the server.
func TestCompressedBodiesAreRefused(t *testing.T) {
	var packed bytes.Buffer
	w := gzip.NewWriter(&packed)
	for range 64 {
		if _, err := w.Write(make([]byte, 1<<20)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	login := newRouteAuditApp(t)
	push, _ := adviceApp(t, newFakeAdvice(t), nil)
	for _, tc := range []struct {
		app        *fiber.App
		path, user string
	}{{login, "/api/login", ""}, {login, "/api/strat_call", ""}, {push, pushRoute, "reader"}, {push, pushRoute, "trading-admin"}} {
		for _, encoding := range []string{"gzip", "deflate", "br", "gzip, gzip"} {
			req := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewReader(packed.Bytes()))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Content-Encoding", encoding)
			req.Header.Set("X-Account", "acc")
			if tc.user != "" {
				req.Header.Set("X-Authorization", "Bearer "+liveMCPToken(t, tc.user))
			}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			resp, err := tc.app.Test(req, 120000)
			if err != nil {
				t.Fatal(err)
			}
			runtime.ReadMemStats(&after)
			if mib := (after.TotalAlloc - before.TotalAlloc) >> 20; mib > 16 || resp.StatusCode != 415 && !(tc.user == "reader" && resp.StatusCode == 403) {
				t.Errorf("%s as %q with %s: %d, %d MiB allocated", tc.path, tc.user, encoding, resp.StatusCode, mib)
			}
		}
	}
}

// spyStore keeps the queries and, when leaky, answers as if they named no account and no run.
type spyStore struct {
	llm.Store
	leaky   bool
	queries []llm.Query
}

func (s *spyStore) seen(q llm.Query) llm.Query {
	s.queries = append(s.queries, q)
	if s.leaky {
		q.Account, q.Identity = "", ""
	}
	return q
}
func (s *spyStore) List(ctx context.Context, q llm.Query) ([]llm.Record, error) {
	return s.Store.List(ctx, s.seen(q))
}
func (s *spyStore) Outcomes(ctx context.Context, q llm.Query, limit int) ([]llm.Outcome, error) {
	return s.Store.Outcomes(ctx, s.seen(q), limit)
}
func (s *spyStore) Export(ctx context.Context, w io.Writer, q llm.Query) error {
	return s.Store.Export(ctx, w, s.seen(q))
}

// Another bot may use the same account name: every read names account and run, and checks what it gets.
func TestAdviceReadsBelongToTheRun(t *testing.T) {
	fake := newFakeAdvice(t)
	mine := fake.ask(t, "acc", normal)
	other := &fakeAdvice{store: fake.store, backend: fake.backend}
	var err error
	if other.engine, err = llm.NewEngine(t.Context(), llm.Options{Backend: fake.backend, Store: fake.store, Mode: llm.ModePaper, Identity: "bot b",
		PostureTTL: time.Hour, Budget: llm.Budget{CallsPerDay: 100, TokensPerDay: 1_000_000}}); err != nil {
		t.Fatal(err)
	}
	theirs := []string{other.ask(t, "acc", normal).ID, fake.ask(t, "foreign", normal).ID}
	spy := &spyStore{Store: fake.store}
	fake.store = spy
	app, _ := adviceApp(t, fake, nil)
	for _, leaky := range []bool{false, true} {
		spy.leaky, spy.queries = leaky, nil
		for _, path := range []string{"decisions", "score", "export", "decisions?id=" + theirs[0], "decisions?cursor=" + theirs[0]} {
			code, body := adviceCall(t, app, http.MethodGet, "/api/bot/advice/"+path, "reader", "acc", "")
			switch path {
			case "score":
				if code != 200 || !strings.Contains(body, `"decisions":1`) {
					t.Errorf("leaky %v score: %d %s", leaky, code, body)
				}
			case "decisions", "export":
				if leaky && path == "export" { // written by the store itself
					continue
				}
				if code != 200 || !strings.Contains(body, mine.ID) || strings.Contains(body, theirs[0]) || strings.Contains(body, theirs[1]) {
					t.Errorf("leaky %v %s: %d %s", leaky, path, code, body)
				}
			default:
				if code != 404 && code != 400 {
					t.Errorf("leaky %v %s: %d %s", leaky, path, code, body)
				}
			}
		}
		if len(spy.queries) < 6 {
			t.Fatalf("%d queries", len(spy.queries))
		}
		for _, q := range spy.queries {
			if q.Account != "acc" || q.Identity != "bot a" {
				t.Errorf("query %+v", q)
			}
		}
	}
	// a service for another account shows nothing
	fake.account = "foreign"
	if _, body := adviceCall(t, app, http.MethodGet, "/api/bot/advice/status", "reader", "acc", ""); !strings.Contains(body, `"enabled":false`) || strings.Contains(body, mine.ID) {
		t.Errorf("status: %s", body)
	}
}

// Shadow advice that could not start says so and serves nothing.
func TestAdviceFailedShadow(t *testing.T) {
	fake := newFakeAdvice(t)
	fake.store, fake.failed = nil, "ai_advice: open /secret/abcdefghijklmnopqrstuvwxyz/advice.sqlite"
	app, _ := adviceApp(t, fake, nil)
	code, body := adviceCall(t, app, http.MethodGet, "/api/bot/advice/status", "reader", "acc", "")
	if code != 200 || !strings.Contains(body, `"failed":"ai_advice: open`) || strings.Contains(body, "abcdefghijkl") || !strings.Contains(body, `"clock_lead_ms":5`) || !strings.Contains(body, `"shared_usage":{"calls":9`) {
		t.Errorf("status: %d %s", code, body)
	}
	for _, path := range []string{"decisions", "score", "export"} {
		if code, body = adviceCall(t, app, http.MethodGet, "/api/bot/advice/"+path, "reader", "acc", ""); code != 503 || !strings.Contains(body, "could not start") {
			t.Errorf("%s: %d %s", path, code, body)
		}
	}
}

func TestAdviceMCPTools(t *testing.T) {
	fake := newFakeAdvice(t)
	mine := fake.ask(t, "acc", noNew)
	app, _ := adviceApp(t, fake, nil)
	session, ctx := liveMCPSession(t, app, "trading-admin", "acc")
	list, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, tool := range list.Tools {
		if strings.Contains(tool.Name, "advice") {
			found[tool.Name] = true
			if tool.Name != "score_advice" && !strings.Contains(tool.Description, "untrusted") {
				t.Errorf("%s does not mark model text untrusted", tool.Name)
			}
			if tool.Annotations == nil || tool.Annotations.DestructiveHint == nil || *tool.Annotations.DestructiveHint {
				t.Errorf("%s is not annotated as a read", tool.Name)
			}
		}
	}
	if len(found) != 3 || !found["get_advice_status"] || !found["list_advice"] || !found["score_advice"] {
		t.Fatalf("advice tools: %v", found)
	}
	for name := range found {
		if _, failed, raw := callLiveMCP(t, ctx, session, name, nil); failed {
			t.Fatalf("%s: %s", name, raw)
		}
	}
	if _, failed, raw := callLiveMCP(t, ctx, session, "list_advice", map[string]any{"id": mine.ID}); failed || !strings.Contains(raw, "input_json") {
		t.Fatalf("detail: %s", raw)
	}
}

// The score reads the closed orders of the account from its history; an open order does not count.
func TestAdviceScoreLinksClosedOrders(t *testing.T) {
	fake := newFakeAdvice(t)
	app, h := adviceApp(t, fake, nil)
	h.Deps.Orders.BindTradesPath(filepath.Join(t.TempDir(), "orders.db"))
	if err := ormo.InitLiveTasksWithState(t.Context(), h.Deps.Orders, []string{"acc"}, "bot", false); err != nil {
		t.Fatal(err)
	}
	task := h.Deps.Orders.GetTaskID("acc")
	queries, conn, err := h.OrderConn(true)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixMilli()
	for _, order := range []struct{ status, profit float64 }{{ormo.InOutStatusFullExit, 12}, {ormo.InOutStatusFullEnter, 99}} {
		rec := fake.ask(t, "acc", normal)
		id, dbErr := queries.AddIOrder(t.Context(), ormo.AddIOrderParams{TaskID: task, Symbol: "ETH/USDT", Sid: 7, Status: int64(order.status),
			Profit: order.profit, ProfitRate: order.profit / 100, EnterAt: now, ExitAt: now + 60_000})
		if dbErr != nil {
			t.Fatal(dbErr)
		}
		if _, dbErr = queries.AddExOrder(t.Context(), ormo.AddExOrderParams{TaskID: task, InoutID: id, Symbol: "ETH/USDT", Enter: true, Side: "buy"}); dbErr != nil {
			t.Fatal(dbErr)
		}
		entry := "e" + strconv.FormatInt(id, 10)
		if err := fake.store.AddOutcomes(t.Context(), []llm.Outcome{{ID: entry, RecordID: rec.ID, Act: llm.EffectPassed, Ratio: 1}}, map[string]llm.OrderRef{entry: {ID: strconv.FormatInt(id, 10)}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	code, body := adviceCall(t, app, http.MethodGet, "/api/bot/advice/score", "reader", "acc", "")
	if code != 200 || !strings.Contains(body, `"samples":1,"unchanged":1,"judged":0,"wins":1`) || !strings.Contains(body, `"not_closed":1`) || strings.Contains(body, "hit_rate") {
		t.Fatalf("score: %d %s", code, body)
	}
}

// The history stores a closed order under an ID of its own. Its key leads each of two consecutive entries of a strategy
// to the posture that decided it, and never to an order of another account.
func TestAdviceScoreJoinsTheHistoryKey(t *testing.T) {
	fake := newFakeAdvice(t)
	app, h := adviceApp(t, fake, nil)
	h.Deps.Orders.BindTradesPath(filepath.Join(t.TempDir(), "orders.db"))
	if err := ormo.InitLiveTasksWithState(t.Context(), h.Deps.Orders, []string{"acc", "foreign"}, "bot", false); err != nil {
		t.Fatal(err)
	}
	h.Deps.HubOrderBridge = &biz.HubOrderBridgeConfig{Account: ledger.AccountKey{VenueSessionIdentity: "v", Account: "acc", SettlementDomain: "USDT"}}
	if h.Deps.Orders.GetTaskID("acc") != h.Deps.Orders.GetTaskID("foreign") {
		t.Fatal("paper accounts have tasks of their own: this test no longer shows that the key is checked")
	}
	now := time.Now().UnixMilli()
	archive := func(account, key string, at int64, profit float64) {
		t.Helper()
		od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 4821000017, TaskID: h.Deps.Orders.GetTaskID(account), Symbol: "ETH/USDT", Sid: 7, Strategy: "s",
			Status: ormo.InOutStatusFullExit, Profit: profit, ProfitRate: profit / 100, EnterAt: at, ExitAt: at + 1000},
			Enter: &ormo.ExOrder{Enter: true, Symbol: "ETH/USDT", Side: "buy", Filled: 1}}
		if _, err := h.Deps.Orders.ArchiveOrder(t.Context(), od, key); err != nil {
			t.Fatal(err)
		}
	}
	link := func(entry, key string) {
		t.Helper()
		rec := fake.ask(t, "acc", normal)
		outcome := llm.Outcome{ID: entry, RecordID: rec.ID, Act: llm.EffectPassed, Ratio: 1}
		if err := fake.store.AddOutcomes(t.Context(), []llm.Outcome{outcome}, map[string]llm.OrderRef{entry: {ID: "4821000017", HistoryKey: key}}); err != nil {
			t.Fatal(err)
		}
	}
	link("e1", "v|acc|USDT|s|ts/x/1")
	link("e2", "v|acc|USDT|s|ts/x/2")
	link("e3", "v|foreign|USDT|s|ts/y/1") // the row belongs to the other account
	archive("acc", "v|acc|USDT|s|ts/x/1", now, 12)
	archive("acc", "v|acc|USDT|s|ts/x/2", now+5000, -7)
	archive("foreign", "v|foreign|USDT|s|ts/y/1", now, 99)
	code, body := adviceCall(t, app, http.MethodGet, "/api/bot/advice/score", "reader", "acc", "")
	if code != 200 || !strings.Contains(body, `"samples":2,"unchanged":2,"judged":0,"wins":1`) || !strings.Contains(body, `"refused_after_gate":1`) || !strings.Contains(body, `"entries":3`) {
		t.Fatalf("score: %d %s", code, body)
	}
}

// Accounts sharing a data directory share the store: a foreign record is never counted or scored.
func TestAdviceScoreIgnoresOtherAccounts(t *testing.T) {
	fake := newFakeAdvice(t)
	fake.ask(t, "foreign", normal)
	app, _ := adviceApp(t, fake, nil)
	code, body := adviceCall(t, app, http.MethodGet, "/api/bot/advice/score?account=foreign", "reader", "acc", "")
	if code != 200 || !strings.Contains(body, `"decisions":0`) || !strings.Contains(body, `"groups":[]`) {
		t.Fatalf("score: %d %s", code, body)
	}
	_, body = adviceCall(t, app, http.MethodGet, "/api/bot/advice/decisions?account=foreign", "reader", "acc", "")
	if !strings.Contains(body, `"items":[]`) {
		t.Fatalf("list: %s", body)
	}
}

func TestAdvicePushServiceErrorRefuses(t *testing.T) {
	fake := newFakeAdvice(t)
	fake.pushErr = errors.New("source is builtin")
	app, _ := adviceApp(t, fake, nil)
	code, body := adviceCall(t, app, http.MethodPost, pushRoute, "trading-admin", "acc", pushBody)
	if code != 503 || strings.Contains(body, "partial") {
		t.Fatalf("push: %d %s", code, body)
	}
}
