package registry

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

func TestRegisterLookup(t *testing.T) {
	r := New[string, int]("t")
	if err := r.Register("b", 2); err != nil {
		t.Fatal(err)
	}
	r.MustRegister("a", 1)
	if err := r.Register("a", 9); err == nil {
		t.Fatal("duplicate must fail")
	}
	if v, ok := r.Lookup("a"); !ok || v != 1 {
		t.Fatalf("lookup a = %v %v", v, ok)
	}
	if v := r.Get("zz"); v != 0 {
		t.Fatalf("missing get = %v", v)
	}
	if got := Names(r); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("names = %v", got)
	}
	if k := r.Keys(); k[0] != "b" || k[1] != "a" {
		t.Fatalf("registration order = %v", k)
	}
	if r.Len() != 2 {
		t.Fatal("len")
	}
}

func TestMustRegisterPanics(t *testing.T) {
	r := New[int, int]("t")
	r.MustRegister(1, 1)
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	r.MustRegister(1, 2)
}

func TestFreeze(t *testing.T) {
	r := New[string, int]("t")
	r.MustRegister("a", 1)
	r.Freeze()
	r.Freeze()
	if !r.Frozen() {
		t.Fatal("not frozen")
	}
	if err := r.Register("b", 2); !errors.Is(err, ErrFrozen) {
		t.Fatalf("want ErrFrozen, got %v", err)
	}
	if v, ok := r.Lookup("a"); !ok || v != 1 {
		t.Fatal("frozen lookup")
	}
	snap := r.Snapshot()
	snap["x"] = 5
	if _, ok := r.Lookup("x"); ok {
		t.Fatal("snapshot must be a copy")
	}
	if r.Len() != 1 {
		t.Fatal("len after freeze")
	}
}

func TestCloneIndependent(t *testing.T) {
	r := New[string, int]("t")
	r.MustRegister("a", 1)
	r.Freeze()
	c := r.Clone()
	c.MustRegister("b", 2)
	if _, ok := r.Lookup("b"); ok {
		t.Fatal("clone leaked into original")
	}
	if c.Len() != 2 || c.Frozen() {
		t.Fatal("clone state")
	}
}

func TestConcurrent(t *testing.T) {
	r := New[int, int]("t")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				_ = r.Register(i*1000+j, j)
				r.Lookup(j)
				r.Snapshot()
			}
		}()
	}
	wg.Wait()
	r.Freeze()
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				if v, ok := r.Lookup(i*1000 + j); !ok || v != j {
					panic(fmt.Sprint("bad ", i, j))
				}
			}
		}()
	}
	wg.Wait()
	if r.Len() != 1600 {
		t.Fatalf("len=%d", r.Len())
	}
}

func BenchmarkLookupFrozen(b *testing.B) {
	r := New[string, int]("b")
	r.MustRegister("k", 1)
	r.Freeze()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			r.Lookup("k")
		}
	})
}

func TestUnregisterAndUpdate(t *testing.T) {
	r := New[string, int]("t")
	r.MustRegister("a", 1)
	r.MustRegister("b", 2)
	if err := r.Update("a", func(v int) (int, error) { return v + 10, nil }); err != nil || r.Get("a") != 11 {
		t.Fatalf("update: %v %d", err, r.Get("a"))
	}
	if err := r.Update("zz", func(v int) (int, error) { return v, nil }); err == nil {
		t.Fatal("update of a missing key must fail")
	}
	if err := r.Update("a", func(int) (int, error) { return 0, errors.New("no") }); err == nil || r.Get("a") != 11 {
		t.Fatal("failed update must keep the value")
	}
	if err := r.Unregister("a"); err != nil {
		t.Fatal(err)
	}
	if _, ok := r.Lookup("a"); ok || len(r.Keys()) != 1 || r.Len() != 1 {
		t.Fatal("unregister")
	}
	if err := r.Register("a", 3); err != nil {
		t.Fatalf("re-register after unregister: %v", err)
	}
	r.Freeze()
	if err := r.Unregister("a"); !errors.Is(err, ErrFrozen) {
		t.Fatalf("frozen unregister: %v", err)
	}
	if err := r.Update("a", func(v int) (int, error) { return v, nil }); !errors.Is(err, ErrFrozen) {
		t.Fatalf("frozen update: %v", err)
	}
}

func TestGetOrCreateRunsOnceUnderRace(t *testing.T) {
	r := New[string, *int]("t")
	var calls int
	var wg sync.WaitGroup
	got := make([]*int, 16)
	for i := range got {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got[i], _ = r.GetOrCreate("k", func() *int { calls++; n := 7; return &n })
		}()
	}
	wg.Wait()
	if calls != 1 || r.Len() != 1 {
		t.Fatalf("create ran %d times", calls)
	}
	for _, p := range got {
		if p != got[0] {
			t.Fatal("callers saw different values")
		}
	}
	r.Freeze()
	if _, err := r.GetOrCreate("other", func() *int { return nil }); !errors.Is(err, ErrFrozen) {
		t.Fatalf("frozen create: %v", err)
	}
	if v, err := r.GetOrCreate("k", func() *int { return nil }); err != nil || v != got[0] {
		t.Fatal("frozen lookup of an existing key must still work")
	}
}
