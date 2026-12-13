package engine

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/orm/ormo"
)

func TestInspectionEffectHookInterceptsOrderMutationAPIs(t *testing.T) {
	var effects []string
	job := strat.NewInspectionJob(nil, nil, nil, "", "", func(name string) { effects = append(effects, name) })
	_ = job.Orders().Open(nil)
	_ = job.Orders().Close(nil)
	_ = job.Orders().SetStopLoss(0, nil)
	_ = job.Orders().SetTakeProfit(0, nil)
	Of(job).Eng().UpdateOrders([]*ormo.InOutOrder{{}})
	Of(job).Eng().InitBar(nil)
	want := []string{"OpenOrder", "CloseOrders", "SetAllStopLoss", "SetAllTakeProfit", "UpdateOrders", "InitBar"}
	if !slices.Equal(effects, want) {
		t.Fatalf("inspection effects = %v, want %v", effects, want)
	}
	if job.IsWarmUp || job.MaxOpenLong != 0 || job.MaxOpenShort != 0 || job.OrderNum != 0 {
		t.Fatalf("effect hook changed real zero-value startup state: %+v", job)
	}
}
