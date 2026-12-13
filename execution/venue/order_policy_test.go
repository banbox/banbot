package venue

import (
	"testing"

	"github.com/banbox/banbot/execution/ledger"
)


func TestSubmissionPolicyDoesNotChangeMatching(t *testing.T) {
	for _, tc := range []struct {
		mode      ledger.OrderMode
		limit     string
		exclusive bool
		want      int64
	}{
		{"", "90", true, 0},
		{"", "99.95", true, 10},
		{"", "99.95", false, 0},
		{ledger.ExchangeFirst, "90", true, 10},
		{ledger.ExchangeFirst, "90", false, 0},
		{ledger.ExchangeFirst, "101", false, 10},
	} {
		i := testIntent(ledger.Buy)
		i.Conditions.Limit = intentPrice(tc.limit)
		policy := ledger.OrderPolicy{Mode: tc.mode}
		if err := policy.Admit(&i, intentPrice("100"), 10, 0, tc.exclusive); err != nil {
			t.Fatal(err)
		}
		got, err := i.AvailableForSubmission(intentPrice("100"), 10, 0)
		if err != nil || got != tc.want {
			t.Fatalf("%+v: got %d err %v", tc, got, err)
		}
		matched, err := i.Evaluate(intentPrice("100"), 10, 0)
		if err != nil {
			t.Fatal(err)
		}
		if tc.limit != "101" && matched != 0 {
			t.Fatal("venue admission fabricated a local fill")
		}
	}
}


func TestSubmissionPolicyCannotBypassTriggerOrExpiry(t *testing.T) {
	i := testIntent(ledger.Buy)
	i.Conditions.Limit, i.Conditions.Stop = intentPrice("110"), intentPrice("105")
	p := ledger.OrderPolicy{Mode: ledger.ExchangeFirst}
	if err := p.Admit(&i, intentPrice("100"), 10, 0, true); err != nil {
		t.Fatal(err)
	}
	if n, _ := i.AvailableForSubmission(intentPrice("100"), 10, 0); n != 0 {
		t.Fatal("unproven native trigger submitted")
	}
	i.Conditions.Stop = intentPrice("0")
	i.Conditions.ExpiresAtMS = 10
	if err := p.Admit(&i, intentPrice("100"), 10, 0, true); err != nil {
		t.Fatal(err)
	}
	if n, _ := i.AvailableForSubmission(intentPrice("100"), 10, 0); n != 0 {
		t.Fatal("expired order submitted")
	}
	if err := (ledger.OrderPolicy{Mode: "typo"}).Validate(); err == nil {
		t.Fatal("unknown mode accepted")
	}
}
