package strat

import (
	"sync"
	"testing"
)

func TestExecutionSnapshotMethodsAreConcurrentSafe(t *testing.T) {
	job := &StratJob{}
	const rounds = 500
	var wg sync.WaitGroup
	wg.Add(4)
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			job.Eng().SetWarmUp(i%2 == 0)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			job.Eng().SetOpenLimits(i, -i)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			job.Eng().SetPairRemovalPending(i%2 == 0)
			job.Eng().AddOrderCount(1)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			_ = job.Eng().ExecutionSnapshot()
			_ = job.Eng().PairRemovalPending()
		}
	}()
	wg.Wait()
	snapshot := job.Eng().ExecutionSnapshot()
	if snapshot.OrderNum != rounds {
		t.Fatalf("order count = %d, want %d", snapshot.OrderNum, rounds)
	}
}

func TestBeginOrderProcessingRejectsRecursiveDrain(t *testing.T) {
	job := &StratJob{}
	if !job.Eng().BeginOrderProcessing() {
		t.Fatal("first order drain did not start")
	}
	if job.Eng().BeginOrderProcessing() {
		t.Fatal("recursive order drain started while one was active")
	}
	job.Eng().EndOrderProcessing()
	if !job.Eng().BeginOrderProcessing() {
		t.Fatal("order drain did not restart after release")
	}
	job.Eng().EndOrderProcessing()
}

func TestFinishOrderProcessingKeepsOwnershipForQueuedWork(t *testing.T) {
	job := &StratJob{}
	if !job.Eng().BeginOrderProcessing() {
		t.Fatal("order drain did not start")
	}
	if !job.enqueueEntry(&EnterReq{Tag: "queued"}) {
		t.Fatal("entry request was not queued")
	}
	if job.Eng().FinishOrderProcessing() {
		t.Fatal("active drain released while work was queued")
	}
	// The current owner must retain the processing lease until it drains the
	// request; a second owner cannot take it over.
	if job.Eng().BeginOrderProcessing() {
		t.Fatal("second order drain acquired active lease")
	}
	_, _ = job.Eng().DrainOrderRequests()
	if !job.Eng().FinishOrderProcessing() {
		t.Fatal("empty order drain did not release ownership")
	}
}
