package goroutine

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

type reported struct {
	name string
	err  error
}

func TestGoReportsPanicToSink(t *testing.T) {
	got := make(chan reported, 1)
	ctx := WithSink(context.Background(), func(name string, err error) { got <- reported{name, err} })
	Go(ctx, "unit.worker", func() { panic("boom") })
	select {
	case r := <-got:
		var pe *PanicError
		if !errors.As(r.err, &pe) || pe.Name != "unit.worker" || pe.Value != "boom" || r.name != "unit.worker" {
			t.Fatalf("report = %+v", r)
		}
		if !strings.Contains(string(pe.Stack), "TestGoReportsPanicToSink") || !IsPanic(r.err) {
			t.Fatalf("stack lacks the panicking frame:\n%s", pe.Stack)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("panic was not reported")
	}
}

func TestGoWithoutSinkSurvivesAndNormalReturnReportsNothing(t *testing.T) {
	var wg sync.WaitGroup
	wg.Add(2)
	Go(context.Background(), "unit.nosink", func() { defer wg.Done(); panic("logged only") })
	Detached("unit.detached", func() { defer wg.Done(); panic(errors.New("logged only")) })
	wg.Wait()
	called := make(chan struct{}, 1)
	ctx := WithSink(context.Background(), func(string, error) { called <- struct{}{} })
	done := make(chan struct{})
	Go(ctx, "unit.ok", func() { close(done) })
	<-done
	time.Sleep(10 * time.Millisecond)
	select {
	case <-called:
		t.Fatal("sink called without a panic")
	default:
	}
}

func TestSinkOfNilContextAndUnwrap(t *testing.T) {
	if SinkOf(nil) != nil {
		t.Fatal("nil ctx has a sink")
	}
	root := errors.New("root")
	if !errors.Is(&PanicError{Value: root}, root) {
		t.Fatal("PanicError does not unwrap an error value")
	}
}

func TestCaptureTurnsPanicIntoError(t *testing.T) {
	var err error
	func() {
		defer Capture("unit.capture", &err)
		panic("fork-join")
	}()
	if !IsPanic(err) {
		t.Fatalf("Capture left err = %v", err)
	}
}

var sinkBench int

// BenchmarkGo and BenchmarkBareGo compare the launcher with a bare `go func` doing the same work: the launcher adds
// no allocation beyond the goroutine's own closure on the steady state.
func BenchmarkGo(b *testing.B) {
	ctx := WithSink(context.Background(), func(string, error) {})
	var wg sync.WaitGroup
	fn := func() { sinkBench++; wg.Done() }
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		wg.Add(1)
		Go(ctx, "bench", fn)
		wg.Wait()
	}
}

func BenchmarkBareGo(b *testing.B) {
	var wg sync.WaitGroup
	fn := func() { sinkBench++; wg.Done() }
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		wg.Add(1)
		go func() { fn() }()
		wg.Wait()
	}
}

func TestGoSteadyStateAllocations(t *testing.T) {
	ctx := WithSink(context.Background(), func(string, error) {})
	var wg sync.WaitGroup
	fn := func() { wg.Done() }
	allocs := testing.AllocsPerRun(200, func() {
		wg.Add(1)
		Go(ctx, "alloc", fn)
		wg.Wait()
	})
	if allocs > 1 {
		t.Fatalf("Go allocates %.1f times per launch, want at most the goroutine closure (1)", allocs)
	}
}
