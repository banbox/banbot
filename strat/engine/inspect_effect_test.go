package engine

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/strat"
)

func TestPlanJobInterceptsOrderMutationAPIs(t *testing.T) {
	plan := strat.NewPlanJob(nil, nil, nil, "", "")
	job := plan.Job
	_ = Of(job).SubmitEnter(nil)
	_ = Of(job).SubmitExit(nil)
	_ = job.Orders().SetStopLoss(0, nil)
	_ = job.Orders().SetTakeProfit(0, nil)
	want := []string{"OpenOrder", "CloseOrders", "SetAllStopLoss", "SetAllTakeProfit"}
	if effects := plan.Effects(); !slices.Equal(effects, want) {
		t.Fatalf("inspection effects = %v, want %v", effects, want)
	}
	if job.IsWarmUp() || Of(job).ExecutionSnapshot().MaxOpenLong != 0 || Of(job).ExecutionSnapshot().MaxOpenShort != 0 || Of(job).ExecutionSnapshot().OrderNum != 0 {
		t.Fatalf("effect hook changed real zero-value startup state: %+v", job)
	}
}
