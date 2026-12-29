package entry

import (
	"reflect"
	"testing"

	"github.com/banbox/banbot/biz/aientry"
	"github.com/banbox/banbot/llm/advice"
	runtimepkg "github.com/banbox/banbot/runtime"
	webadvice "github.com/banbox/banbot/web/live/advice"
)

type adviceStub struct {
	runtimepkg.AdviceService
	status runtimepkg.AdviceStatus
}

func (s adviceStub) Status() runtimepkg.AdviceStatus { return s.status }

// The dashboard shows every field it knows as the runtime reports it.
func TestDashboardAdviceStatus(t *testing.T) {
	in := runtimepkg.AdviceStatus{Mode: "shadow", Source: "push", Account: "acc", Usage: advice.Usage{Calls: 1, Tokens: 2, USD: 3}, UsageKnown: true,
		SharedUsage: advice.Usage{Calls: 7, Tokens: 8, USD: 9, EstimatedUSD: 2}, Failed: "f", ClockLeadMS: 12, EveryMS: 13, TTLMS: 14,
		Entries: runtimepkg.AdviceEntryCounts{Passed: 1, Scaled: 2, Blocked: 3, ByReason: map[string]int64{"advice_stale": 3}},
		Limits:  runtimepkg.AdviceLimits{CallsPerDay: 4, TokensPerDay: 5, USDPerDay: 6}, Breaker: "b", BreakerUntilMS: 7, SkippedTicks: 8, Failures: 9, LastError: "e",
		Postures: []runtimepkg.AdvicePosture{{Policy: "p", Instrument: "*", State: "active", Applied: true, RecordID: "r", AllowLong: true, AllowShort: true,
			Ratio: 0.1, Confidence: 0.2, Reason: "why", Model: "m", VisibleMS: 10, ExpiresMS: 11, Bars: 12, BarsWanted: 48}},
		Review: &runtimepkg.AdviceReviewStatus{Apply: "paper", Applied: map[string]int64{"veto": 1}, Dropped: map[string]int64{"opted_out": 2}, Unavailable: "u", SkippedByKind: map[string]map[string]int64{"entry_review": {"rate": 1}}, Entries: true, Positions: true, Usage: advice.Usage{Calls: 1}, SharedUsage: advice.Usage{Calls: 2}, UsageKnown: true,
			Limits: runtimepkg.AdviceLimits{CallsPerDay: 3, TokensPerDay: 4, USDPerDay: 5}, Breaker: "b", BreakerUntilMS: 6, Eligible: 7, Asked: 8, OK: 9, Failed: 10,
			Skipped: map[string]int64{"rate": 1}, LastError: "e"},
		Propose: &aientry.Status{Asked: 1}}
	out := dashboardAdvice{adviceStub{status: in}}.Status()
	same := func(from, to reflect.Value) {
		for i := range to.NumField() {
			name := to.Type().Field(i).Name
			want, got := from.FieldByName(name), to.Field(i)
			if name == "Postures" || name == "Limits" || name == "Review" || name == "Entries" {
				continue
			}
			if got.IsZero() || !want.IsValid() || !reflect.DeepEqual(want.Interface(), got.Interface()) {
				t.Errorf("%s = %v, want %v", name, got, want)
			}
		}
	}
	same(reflect.ValueOf(in), reflect.ValueOf(out))
	same(reflect.ValueOf(in.Postures[0]), reflect.ValueOf(out.Postures[0]))
	same(reflect.ValueOf(*in.Review), reflect.ValueOf(*out.Review))
	if !reflect.DeepEqual(out.Entries, webadvice.EntryCounts{Passed: 1, Scaled: 2, Blocked: 3, ByReason: in.Entries.ByReason}) {
		t.Errorf("entries %+v", out.Entries)
	}
	if out.Review.Limits != (advice.Budget{CallsPerDay: 3, TokensPerDay: 4, USDPerDay: 5}) {
		t.Errorf("review limits %+v", out.Review.Limits)
	}
	if out.Limits != (advice.Budget{CallsPerDay: 4, TokensPerDay: 5, USDPerDay: 6}) {
		t.Errorf("limits %+v", out.Limits)
	}
}
