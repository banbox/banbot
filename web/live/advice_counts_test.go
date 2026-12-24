package live

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	llm "github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/web/live/advice"
)

func addOutcomes(t *testing.T, store llm.Store, rows ...llm.Outcome) {
	t.Helper()
	if err := store.AddOutcomes(context.Background(), rows, nil); err != nil {
		t.Fatal(err)
	}
}

func TestAdviceDecisionsCountWhatTheyDidToEntries(t *testing.T) {
	fake := newFakeAdvice(t)
	mine := fake.ask(t, "acc", noNew)
	quiet := fake.ask(t, "acc", normal)
	foreign := fake.ask(t, "foreign", noNew)
	now := time.Now().UnixMilli()
	blocked := func(rec llm.Record, id string) llm.Outcome {
		return llm.Outcome{ID: id, RecordID: rec.ID, AtMS: now, Instrument: "spot@ETH/USDT", Side: "long", Act: llm.EffectBlocked, Reason: "advice_direction"}
	}
	addOutcomes(t, fake.store, blocked(mine, "a"), blocked(mine, "b"),
		llm.Outcome{ID: "c", RecordID: mine.ID, AtMS: now, Instrument: "spot@ETH/USDT", Side: "short", Act: llm.EffectReduced, Ratio: 0.5},
		llm.Outcome{ID: "d", RecordID: mine.ID, AtMS: now, Instrument: "spot@ETH/USDT", Side: "long", Act: llm.EffectPassed, Ratio: 1},
		blocked(foreign, "e"))
	app, _ := adviceApp(t, fake, nil)
	code, body := adviceCall(t, app, http.MethodGet, "/api/bot/advice/decisions", "reader", "acc", "")
	var page struct {
		Items []struct {
			ID          string
			EntryCounts *struct{ Passed, Scaled, Blocked int64 } `json:"entry_counts"`
		}
	}
	if err := json.Unmarshal([]byte(body), &page); err != nil || code != 200 || len(page.Items) != 2 {
		t.Fatalf("list: %d %v %s", code, err, body)
	}
	got := map[string][3]int64{}
	for _, item := range page.Items {
		if c := item.EntryCounts; c != nil {
			got[item.ID] = [3]int64{c.Passed, c.Scaled, c.Blocked}
		}
	}
	if len(got) != 2 || got[mine.ID] != [3]int64{1, 1, 2} || got[quiet.ID] != [3]int64{} {
		t.Fatalf("counts: %v %s", got, body)
	}
}

func TestAdviceStatusPostureSettingsAndRefusals(t *testing.T) {
	fake := newFakeAdvice(t)
	// the fake's timeline shows the last posture asked, so the one of the other account comes first
	foreign := fake.ask(t, "foreign", noNew)
	mine := fake.ask(t, "acc", noNew)
	now := time.Now().UnixMilli()
	row := func(rec llm.Record, id, reason string, at int64) llm.Outcome {
		return llm.Outcome{ID: id, RecordID: rec.ID, AtMS: at, Instrument: "spot@ETH/USDT", Side: "long", Act: llm.EffectBlocked, Reason: reason}
	}
	addOutcomes(t, fake.store, row(mine, "a", "advice_direction", now), row(mine, "b", "advice_direction", now),
		row(mine, "old", "advice_stale", now-72*3600_000), row(foreign, "f", "advice_scale_zero", now),
		llm.Outcome{ID: "v/r", RecordID: mine.ID, AtMS: now, Instrument: "spot@ETH/USDT", Side: "long", Act: llm.EffectBlocked, Hypothetical: true, Trigger: "entry"},
		llm.Outcome{ID: "w/r", RecordID: foreign.ID, AtMS: now, Instrument: "spot@ETH/USDT", Side: "long", Act: llm.EffectExited, Hypothetical: true, Trigger: "cadence"})
	fake.review = &advice.Review{Entries: true}
	app, _ := adviceApp(t, fake, nil)
	code, body := adviceCall(t, app, http.MethodGet, "/api/bot/advice/status", "reader", "acc", "")
	for _, want := range []string{
		`"posture":{"source":"push","every_ms":3600000,"ttl_ms":7200000,"policies":["trend"]}`,
		`"entries":{"hypothetical":false,"passed":4,"scaled":1,"blocked":2,"by_reason":{"advice_direction":2}}`,
		`"by_reason":{"advice_direction":2}`, `"record_id":"` + mine.ID + `"`, `"count":2`,
		`"acts_today":{"passed":0,"reduced":0,"blocked":1,"exited":0,"stop_moved":0}`,
	} {
		if code != 200 || !strings.Contains(body, want) {
			t.Fatalf("status lacks %s: %d %s", want, code, body)
		}
	}
	if strings.Contains(body, foreign.ID) || strings.Contains(body, "advice_scale_zero") || strings.Contains(body, "advice_stale") {
		t.Fatalf("status leaks: %s", body)
	}
}

func TestAdviceShowsBarsAndEstimatedCost(t *testing.T) {
	fake := newFakeAdvice(t)
	cost := 0.25
	begin := func(id, account string, known *float64) {
		rec := llm.Record{Point: llm.Point{Kind: llm.KindPosture, Policy: "trend", Account: account, Instrument: "*"}, ID: id, Identity: "bot a",
			Mode: llm.ModePaper, Status: llm.StatusTimeout, AskedMS: time.Now().UnixMilli(), CostUSD: known, Charge: llm.Usage{Calls: 1, USD: 0.5}}
		if err := fake.store.Begin(context.Background(), rec); err != nil {
			t.Fatal(err)
		}
	}
	begin("estimated", "acc", nil)
	begin("known", "acc", &cost)
	begin("theirs", "foreign", nil)
	app, _ := adviceApp(t, fake, nil)
	get := func(path string) string {
		code, body := adviceCall(t, app, http.MethodGet, "/api/bot/advice/"+path, "reader", "acc", "")
		if code != 200 {
			t.Fatalf("%s: %d %s", path, code, body)
		}
		return body
	}
	var page struct {
		Items []struct {
			ID        string
			CostUSD   *float64 `json:"cost_usd"`
			Estimated *float64 `json:"estimated_cost_usd"`
		}
	}
	body := get("decisions")
	if err := json.Unmarshal([]byte(body), &page); err != nil || len(page.Items) != 2 {
		t.Fatalf("list: %v %s", err, body)
	}
	for _, item := range page.Items {
		switch item.ID {
		case "estimated":
			if item.CostUSD != nil || item.Estimated == nil || *item.Estimated != 0.5 {
				t.Errorf("estimated row: %s", body)
			}
		case "known":
			if item.CostUSD == nil || item.Estimated != nil {
				t.Errorf("known row: %s", body)
			}
		default:
			t.Errorf("unexpected %s", item.ID)
		}
	}
	body = get("status")
	for _, want := range []string{`"bars":12,"bars_wanted":48`, `"usd":0.4,"estimated_usd":0.1`} {
		if !strings.Contains(body, want) {
			t.Errorf("status lacks %s: %s", want, body)
		}
	}
}
