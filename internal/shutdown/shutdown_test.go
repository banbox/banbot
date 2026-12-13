package shutdown

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
)

func TestRunIsLIFO(t *testing.T) {
	var s Stack
	var order []int
	for i := range 4 {
		_ = s.AddFunc(func() { order = append(order, i) })
	}
	if err := s.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(order, []int{3, 2, 1, 0}) {
		t.Fatalf("order = %v", order)
	}
}

func TestRunIdempotentAndLateAddRunsNow(t *testing.T) {
	var s Stack
	n := 0
	_ = s.AddFunc(func() { n++ })
	_ = s.Run(context.Background())
	_ = s.Run(context.Background())
	if n != 1 {
		t.Fatalf("hook ran %d times", n)
	}
	_ = s.AddFunc(func() { n++ })
	if n != 2 {
		t.Fatalf("late hook did not run immediately: %d", n)
	}
	if err := s.Add(func(context.Context) error { return errors.New("late") }); err == nil {
		t.Fatal("late hook error lost")
	}
}

func TestFailureAndPanicDoNotSkipLaterHooks(t *testing.T) {
	var s Stack
	var ran []string
	_ = s.Add(func(context.Context) error { ran = append(ran, "first"); return nil })
	_ = s.Add(func(context.Context) error { ran = append(ran, "err"); return errors.New("boom") })
	_ = s.Add(func(context.Context) error { ran = append(ran, "panic"); panic("bad") })
	_ = s.Add(func(context.Context) error { ran = append(ran, "last"); return nil })
	err := s.Run(context.Background())
	if !slices.Equal(ran, []string{"last", "panic", "err", "first"}) {
		t.Fatalf("ran = %v", ran)
	}
	if err == nil || len(err.(interface{ Unwrap() []error }).Unwrap()) != 2 {
		t.Fatalf("err = %v, want two joined errors", err)
	}
}

func TestContextPassedAndReentrantAddJoinsDrain(t *testing.T) {
	var s Stack
	type key struct{}
	ctx := context.WithValue(context.Background(), key{}, 7)
	var got any
	var inner bool
	_ = s.Add(func(c context.Context) error {
		got = c.Value(key{})
		return s.AddFunc(func() { inner = true })
	})
	if err := s.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if got != 7 || !inner {
		t.Fatalf("ctx value = %v, inner = %v", got, inner)
	}
}

func TestConcurrentRunRunsOnce(t *testing.T) {
	var s Stack
	var mu sync.Mutex
	n := 0
	for range 8 {
		_ = s.AddFunc(func() { mu.Lock(); n++; mu.Unlock() })
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() { defer wg.Done(); _ = s.Run(context.Background()) }()
	}
	wg.Wait()
	if n != 8 {
		t.Fatalf("hooks ran %d times, want 8", n)
	}
}
