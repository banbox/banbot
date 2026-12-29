package ui

import (
	"encoding/json"
	"os"
	"regexp"
	"slices"
	"testing"

	"github.com/banbox/banbot/strat/refusal"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/strat"
)

// The UI labels the typed rejection codes of the Hub (rejectCodes in src/lib/dash/account-snapshot.ts); a code the
// backend can report that the list lacks would be shown raw.
func TestRejectCodesListCoversTheHub(t *testing.T) {
	raw, err := os.ReadFile("src/lib/dash/account-snapshot.ts")
	if err != nil {
		t.Fatal(err)
	}
	block := regexp.MustCompile(`(?s)export const rejectCodes = \[(.*?)\] as const`).FindSubmatch(raw)
	if block == nil {
		t.Fatal("rejectCodes list not found")
	}
	var listed []string
	for _, m := range regexp.MustCompile(`'([a-z_]+)'`).FindAllSubmatch(block[1], -1) {
		listed = append(listed, string(m[1]))
	}
	backend := backendRejectCodes()
	for _, code := range backend {
		if !slices.Contains(listed, code) {
			t.Errorf("the backend reports rejection code %q, the UI list has no label for it", code)
		}
	}
	for _, code := range listed {
		if !slices.Contains(backend, code) && !slices.Contains(uiOnlyRejectCodes, code) {
			t.Errorf("the UI labels %q, which no backend rejection set carries", code)
		}
	}
}

// uiOnlyRejectCodes are labelled codes reported outside the Hub sets: the venue_* classes of a venue refusal and the
// roll / valuation reasons of order events.
var uiOnlyRejectCodes = []string{
	"fx_unavailable", "value_unavailable", "rounds_to_zero", "roll_close_deferred", "roll_close_failed", "no_short", "below_lot",
	"venue_refused", "venue_insufficient_funds", "venue_insufficient_margin", "venue_risk_limit", "venue_precision",
	"venue_reduce_only", "venue_would_trigger", "venue_not_tradable", "venue_account_restricted", "venue_position_mode",
	"venue_throttled", "venue_unknown_outcome",
	// reported by the robot when it gives up a change to an order, not by the Hub
	"protection_not_applied", "order_edit_not_applied",
	// reported by the advice gate of strat, not by the Hub
	"advice_direction", "advice_stale", "advice_scale_zero", "advice_miss", "advice_invalid", "advice_cooldown",
}

// backendRejectCodes are the codes a refusal of the backend can carry that the Go sources enumerate.
func backendRejectCodes() []string {
	var codes []string
	for _, set := range []map[string]bool{account.HubRejectCodes, account.OrderRejectCodes} {
		for code := range set {
			codes = append(codes, code)
		}
	}
	for _, c := range rule.RejectCodes() {
		codes = append(codes, c.Code)
	}
	codes = append(codes, refusal.Codes...)
	return append(codes, strat.RejectAdviceDirection, strat.RejectAdviceStale, strat.RejectAdviceScaleZero,
		strat.RejectAdviceMiss, strat.RejectAdviceInvalid, strat.RejectAdviceCooldown)
}

// Every listed code has a label key, and the key has a text in both languages.
func TestRejectCodesAreLabelledInBothLanguages(t *testing.T) {
	raw, err := os.ReadFile("src/lib/dash/reject-label.ts")
	if err != nil {
		t.Fatal(err)
	}
	keys := map[string]string{}
	for _, m := range regexp.MustCompile(`(?m)^\s*([a-z_]+): m\.([a-z0-9_]+),?$`).FindAllSubmatch(raw, -1) {
		keys[string(m[1])] = string(m[2])
	}
	languages := map[string]map[string]any{}
	for _, lang := range []string{"en-US", "zh-CN"} {
		data, err := os.ReadFile("messages/" + lang + ".json")
		if err != nil {
			t.Fatal(err)
		}
		var texts map[string]any
		if err := json.Unmarshal(data, &texts); err != nil {
			t.Fatal(err)
		}
		languages[lang] = texts
	}
	for _, code := range append(backendRejectCodes(), uiOnlyRejectCodes...) {
		key := keys[code]
		if key == "" {
			t.Errorf("code %q has no label", code)
			continue
		}
		for lang, texts := range languages {
			if text, _ := texts[key].(string); text == "" {
				t.Errorf("code %q: message %q is missing in %s", code, key, lang)
			}
		}
	}
}
