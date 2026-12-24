package ui

import (
	"os"
	"regexp"
	"slices"
	"testing"

	"github.com/banbox/banbot/execution/account"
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
	for _, set := range []map[string]bool{account.HubRejectCodes, account.OrderRejectCodes} {
		for code := range set {
			if !slices.Contains(listed, code) {
				t.Errorf("the backend reports rejection code %q, the UI list has no label for it", code)
			}
		}
	}
	for _, code := range listed {
		if !account.HubRejectCodes[code] && !account.OrderRejectCodes[code] && !slices.Contains(uiOnlyRejectCodes, code) {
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
	// reported by the advice gate of strat, not by the Hub
	"advice_direction", "advice_stale", "advice_scale_zero", "advice_miss", "advice_invalid",
}
