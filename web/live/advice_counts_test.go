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
