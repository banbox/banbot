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

func TestKeyedMutex(t *testing.T) {
	type key struct {
		a string
		b int32
	}
	var km KeyedMutex[key]
	n := 0
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				unlock := km.Lock(key{"t", 1})
				n++
				unlock()
			}
		}()
	}
	wg.Wait()
	if n != 1600 {
		t.Fatalf("n=%d", n)
	}
	unlock := km.Lock(key{"t", 2})
	if _, ok := km.TryLock(key{"t", 2}); ok {
		t.Fatal("TryLock on a held key succeeded")
	}
	other, ok := km.TryLock(key{"t", 3})
	if !ok {
		t.Fatal("TryLock on another key failed")
	}
	other()
	unlock()
	if u, ok := km.TryLock(key{"t", 2}); !ok {
		t.Fatal("TryLock after unlock failed")
	} else {
		u()
	}
}

func TestLastSeen(t *testing.T) {
	var s LastSeen[string]
	if _, ok := s.Last("a"); ok {
		t.Fatal("unexpected record")
	}
	s.Mark("a", 5)
	if v, ok := s.Last("a"); !ok || v != 5 {
		t.Fatalf("got %d %v", v, ok)
	}
	s.Forget("a")
	if _, ok := s.Last("a"); ok {
		t.Fatal("record survived Forget")
	}
}
