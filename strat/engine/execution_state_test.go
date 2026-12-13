package engine

import (
	"sync"
	"testing"

	"github.com/banbox/banbot/strat"
)

func TestExecutionSnapshotMethodsAreConcurrentSafe(t *testing.T) {
	job := &strat.StratJob{}
	const rounds = 500
	var wg sync.WaitGroup
	wg.Add(4)
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			Of(job).SetWarmUp(i%2 == 0)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			Of(job).SetOpenLimits(i, -i)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			Of(job).SetPairRemovalPending(i%2 == 0)
			Of(job).AddOrderCount(1)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			_ = Of(job).ExecutionSnapshot()
			_ = Of(job).PairRemovalPending()
		}
	}()
	wg.Wait()
	snapshot := Of(job).ExecutionSnapshot()
	if snapshot.OrderNum != rounds {
		t.Fatalf("order count = %d, want %d", snapshot.OrderNum, rounds)
	}
}

func TestBeginOrderProcessingRejectsRecursiveDrain(t *testing.T) {
	job := &strat.StratJob{}
	if !Of(job).BeginOrderProcessing() {
		t.Fatal("first order drain did not start")
	}
	if Of(job).BeginOrderProcessing() {
		t.Fatal("recursive order drain started while one was active")
	}
	Of(job).EndOrderProcessing()
	if !Of(job).BeginOrderProcessing() {
		t.Fatal("order drain did not restart after release")
	}
	Of(job).EndOrderProcessing()
}

func TestFinishOrderProcessingKeepsOwnershipForQueuedWork(t *testing.T) {
	job := &strat.StratJob{}
	if !Of(job).BeginOrderProcessing() {
		t.Fatal("order drain did not start")
	}
	if !Of(job).Eng().EnqueueEntry(&strat.EnterReq{Tag: "queued"}) {
		t.Fatal("entry request was not queued")
	}
	if Of(job).FinishOrderProcessing() {
		t.Fatal("active drain released while work was queued")
	}
	// The current owner must retain the processing lease until it drains the
	// request; a second owner cannot take it over.
	if Of(job).BeginOrderProcessing() {
		t.Fatal("second order drain acquired active lease")
	}
	_, _ = Of(job).DrainOrderRequests()
	if !Of(job).FinishOrderProcessing() {
		t.Fatal("empty order drain did not release ownership")
	}
}
