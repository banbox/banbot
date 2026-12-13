package orders

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The delivery ownership tells its owner from every other goroutine: the owner nests without waiting, another
// goroutine waits until the owner has released every acquisition, and never takes the owner's re-entry for
// its own (the mistake of a shared "delivering" flag).
func TestHubDeliveryOwnershipIsPerGoroutine(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &HubOrderMgr{Ctx: ctx}

	if err := m.acquireDelivery(); err != nil {
		t.Fatal(err)
	}
	// Re-entry from the owner (a callback calling back into the manager) does not wait.
	if err := m.acquireDelivery(); err != nil {
		t.Fatal(err)
	}
	if m.delivery.depth != 2 || m.delivery.gid != hubGoroutineID() {
		t.Fatalf("owner state: %+v", m.delivery)
	}

	var entered atomic.Int32
	const others = 8
	var wg sync.WaitGroup
	for i := 0; i < others; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := m.acquireDelivery(); err != nil {
				t.Error(err)
				return
			}
			// Exclusive: nobody else is inside while this goroutine holds it.
			if n := entered.Add(1); n != 1 {
				t.Errorf("%d goroutines hold the delivery ownership", n)
			}
			m.Mu.Lock()
			gid, depth := m.delivery.gid, m.delivery.depth
			m.Mu.Unlock()
			if gid != hubGoroutineID() || depth != 1 {
				t.Errorf("holder sees gid=%d depth=%d", gid, depth)
			}
			entered.Add(-1)
			m.releaseDelivery()
		}()
	}
	// The others stay out while the owner holds it, also after the inner release.
	time.Sleep(20 * time.Millisecond)
	m.releaseDelivery()
	time.Sleep(20 * time.Millisecond)
	if n := entered.Load(); n != 0 {
		t.Fatalf("%d goroutines entered while the owner held the delivery ownership", n)
	}
	m.Mu.Lock()
	if m.delivery.depth != 1 {
		t.Fatalf("depth = %d after the inner release", m.delivery.depth)
	}
	m.Mu.Unlock()
	m.releaseDelivery()
	wg.Wait()
	if m.delivery.gid != 0 || m.delivery.depth != 0 {
		t.Fatalf("not released: %+v", m.delivery)
	}
}

// A goroutine waiting for the ownership is released by the manager's shutdown and does not take it.
func TestHubDeliveryWaitEndsOnShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	m := &HubOrderMgr{Ctx: ctx}
	if err := m.acquireDelivery(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- m.acquireDelivery() }()
	select {
	case err := <-done:
		t.Fatalf("a second goroutine got through while the owner held it: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("shutdown must fail the wait")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waiter not released by shutdown")
	}
	if m.delivery.depth != 1 {
		t.Fatalf("depth = %d: the failed waiter must not hold the ownership", m.delivery.depth)
	}
	m.releaseDelivery()
}

// Inside a poll the owner's nested poll returns at once and a drain nested in a drain is left to the outer one;
// a second goroutine that polls meanwhile runs its own poll after the owner, it is not waved through.
func TestHubPollReentryIsOwnerOnly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &HubOrderMgr{Ctx: ctx}
	if err := m.acquireDelivery(); err != nil {
		t.Fatal(err)
	}
	m.delivery.polling, m.delivery.draining = true, true
	if err := m.Poll(false); err != nil { // would dereference the nil client if it ran
		t.Fatal(err)
	}
	m.deliverDrops() // would loop over the journal if it ran; the flags must survive
	if !m.delivery.polling || !m.delivery.draining || m.delivery.depth != 1 {
		t.Fatalf("nested calls changed the owner's sections: %+v", m.delivery)
	}
	started, finished := make(chan struct{}), make(chan struct{})
	go func() {
		close(started)
		// Another goroutine: must wait for the owner. Shutdown ends the wait with an error, which shows it
		// was waiting and had not returned nil as a re-entrant call does.
		if err := m.Poll(false); err == nil {
			t.Error("a foreign poll returned as if it were the owner's re-entry")
		}
		close(finished)
	}()
	<-started
	select {
	case <-finished:
		t.Fatal("a foreign poll did not wait for the owner")
	case <-time.After(30 * time.Millisecond):
	}
	cancel()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("foreign poll still waiting after shutdown")
	}
	m.delivery.polling, m.delivery.draining = false, false
	m.releaseDelivery()
}
