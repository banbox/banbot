package lock

import (
	"sync"
	"testing"
)

func TestMutex(t *testing.T) {
	var mu Mutex
	var rw RWMutex
	n, m := 0, 0
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				mu.Lock()
				n++
				mu.Unlock()
				rw.Lock()
				m++
				rw.Unlock()
				rw.RLock()
				_ = m
				rw.RUnlock()
			}
		}()
	}
	wg.Wait()
	if n != 1600 {
		t.Fatalf("n=%d", n)
	}
	if m != 1600 {
		t.Fatalf("m=%d", m)
	}
	if !mu.TryLock() {
		t.Fatal("TryLock on free mutex")
	}
	mu.Unlock()
}
