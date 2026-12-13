package ormo

import (
	"context"
	"testing"
)

func TestOrderStateTriggerAndDirtySaveAreScoped(t *testing.T) {
	first := NewOrderState()
	second := NewOrderState()
	order := &InOutOrder{
		IOrder: &IOrder{ID: 7, TaskID: 99, Status: InOutStatusFullEnter, Symbol: "STATE/USDT"},
	}
	order.DirtyMain = true
	first.SetTask("shared", &BotTask{ID: 99})
	firstOpen, firstOpenLock := first.GetOpenODs("shared")
	firstOpenLock.Lock()
	firstOpen[order.ID] = order
	firstOpenLock.Unlock()

	first.AddTriggerOd("shared", order)
	firstTriggers, firstTriggerLock := first.GetTriggerODs("shared")
	secondTriggers, secondTriggerLock := second.GetTriggerODs("shared")
	firstTriggerLock.Lock()
	_, firstHasTrigger := firstTriggers[int32(order.Sid)][order.ID]
	firstTriggerLock.Unlock()
	secondTriggerLock.Lock()
	_, secondHasTrigger := secondTriggers[int32(order.Sid)][order.ID]
	secondTriggerLock.Unlock()
	if !firstHasTrigger || secondHasTrigger {
		t.Fatalf("trigger registry leaked: first=%v second=%v", firstHasTrigger, secondHasTrigger)
	}
	if order.state != first {
		t.Fatal("trigger registration did not bind the order to its owning state")
	}

	if err := first.SaveDirtyODs(context.Background(), "shared"); err != nil {
		t.Fatalf("save dirty orders: %v", err)
	}
	if got := firstOpen[order.ID]; got != order {
		t.Fatalf("dirty save removed a live order: %#v", got)
	}
	secondOpen, _ := second.GetOpenODs("shared")
	if len(secondOpen) != 0 {
		t.Fatalf("dirty save leaked into second state: %#v", secondOpen)
	}
}
