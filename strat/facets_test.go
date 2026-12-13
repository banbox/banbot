package strat

import (
	"reflect"
	"testing"
)

var facetSink int

// The facet accessors are value views: calling through them must not allocate.
func TestFacetsDoNotAllocate(t *testing.T) {
	job := &StratJob{}
	allocs := testing.AllocsPerRun(1000, func() {
		facetSink += job.Orders().Count(0)
		facetSink += int(job.Wallet().Equity())
		if job.Facts().Continuous() {
			facetSink++
		}
		if job.Feeds().Env("", "") != nil {
			facetSink++
		}
	})
	if allocs != 0 {
		t.Fatalf("facet calls allocate %v times per run", allocs)
	}
}

// StratJob keeps its direct author surface small; everything else is reached through a facet.
func TestStratJobMethodSurface(t *testing.T) {
	typ := reflect.TypeOf(&StratJob{})
	if n := typ.NumMethod(); n > 12 {
		names := make([]string, 0, n)
		for i := 0; i < n; i++ {
			names = append(names, typ.Method(i).Name)
		}
		t.Fatalf("StratJob exports %d methods (limit 12): %v", n, names)
	}
	if _, ok := typ.MethodByName("Eng"); ok {
		t.Fatal("the engine kernel must not be a StratJob method")
	}
}

func BenchmarkFacetOrdersCount(b *testing.B) {
	job := &StratJob{}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		facetSink += job.Orders().Count(0)
	}
}

func BenchmarkDirectCount(b *testing.B) {
	job := &StratJob{}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		facetSink += JobOrders{job}.Count(0)
	}
}
