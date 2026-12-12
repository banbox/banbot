package report

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/banbox/banbot/factor/runner"
)

func TestFactorTimelineJoinsIncompleteEvents(t *testing.T) {
	events := strings.NewReader(`{"SnapshotID":"s1","DecisionTime":11,"SID":9,"Column":"arbitrary","Value":null,"Validity":"null"}
{"SnapshotID":"s1","DecisionTime":11,"SID":9,"Column":"zero","Value":0,"Validity":"valid"}
{"Kind":"decision","DecisionTime":11,"PortfolioID":"p1","Spec":{"StrategyID":"alpha","AccountID":"account","SnapshotID":"s1"},"Targets":{"9":0}}
{"Kind":"decision","DecisionTime":11,"PortfolioID":"other","Spec":{"StrategyID":"beta","AccountID":"account","SnapshotID":"s1"}}
{"Kind":"target-accepted","PortfolioID":"p1","AtMS":12}
{"Kind":"allocation-decision","DecisionTime":21,"Portfolio":{"id":"p2","spec":{"StrategyID":"alpha","AccountID":"account","SnapshotID":"s2"},"allocations":{"9":{"basis":"absolute-quantity","value":"0.000001"}}}}
{"Kind":"allocation-accepted","Portfolio":{"id":"p2"},"AtMS":22}
{"Kind":`)
	result := runner.Result{StrategyID: "alpha", AccountID: "account"}
	first, err := ReadFactorTimeline(t.Context(), events, result, 0, 3, false)
	if err != nil || !first.Partial || first.More || len(first.Decisions) != 2 || len(first.Panel) != 2 {
		t.Fatalf("unexpected timeline %+v, %v", first, err)
	}
	if got := first.Panel[0]; got.Column != "arbitrary" || string(got.Value) != "null" || got.Validity != "null" {
		t.Fatalf("unexpected panel row %+v", got)
	}
	if got := first.Panel[1]; string(got.Value) != "0" || got.Validity != "valid" {
		t.Fatalf("unexpected zero panel row %+v", got)
	}
	if !strings.Contains(string(first.Acceptance), `"AtMS":12`) || !strings.Contains(string(first.Decision), `"Targets":{"9":0}`) {
		t.Fatalf("decision and acceptance mismatch %s %s", first.Decision, first.Acceptance)
	}
	_, _ = events.Seek(0, 0)
	second, err := ReadFactorTimeline(t.Context(), events, result, 0, 6, false)
	if err != nil || !strings.Contains(string(second.Acceptance), `"AtMS":22`) || !strings.Contains(string(second.Decision), `"value":"0.000001"`) {
		t.Fatalf("allocation mismatch %+v, %v", second, err)
	}
	_, _ = events.Seek(0, 0)
	shared, err := ReadFactorTimeline(t.Context(), events, result, 0, 3, true)
	if err != nil || !shared.Ambiguous || len(shared.Panel) != 0 {
		t.Fatalf("shared panel must be omitted %+v, %v", shared, err)
	}
}

func TestFactorTimelinePaginatesDecisions(t *testing.T) {
	var events strings.Builder
	for i := 1; i <= FactorPageSize+1; i++ {
		fmt.Fprintf(&events, `{"Kind":"decision","PortfolioID":"p%d","Spec":{"StrategyID":"alpha","AccountID":"account"}}`+"\n", i)
	}
	result := runner.Result{StrategyID: "alpha", AccountID: "account"}
	first, err := ReadFactorTimeline(context.Background(), strings.NewReader(events.String()), result, 0, 0, false)
	if err != nil || !first.More || len(first.Decisions) != FactorPageSize {
		t.Fatalf("unexpected first page %+v, %v", first, err)
	}
	last, err := ReadFactorTimeline(t.Context(), strings.NewReader(events.String()), result, FactorPageSize, FactorPageSize+1, false)
	if err != nil || last.More || len(last.Decisions) != 1 || last.Decision == nil {
		t.Fatalf("unexpected final page %+v, %v", last, err)
	}
}
