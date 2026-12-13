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
	want := []string{"Data", "Enter", "Exit", "Facts", "Feeds", "IsBacktest", "IsLive", "IsRealLive", "IsWarmUp", "NowMS",
		"Orders", "Position", "Wallet"}
	typ := reflect.TypeOf(&StratJob{})
	got := make([]string, 0, typ.NumMethod())
	for i := 0; i < typ.NumMethod(); i++ {
		got = append(got, typ.Method(i).Name)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("StratJob exported methods = %v, want %v", got, want)
	}
	if _, ok := typ.MethodByName("Eng"); ok {
		t.Fatal("the engine kernel must not be a StratJob method")
	}
}

// StratJob exports its identity (the job is bound to one strategy, bar environment, instrument, timeframe and
// account), the data hub handle the engine configures, and More for the strategy's own per-job state. Every other
// piece of job state is private and reached through methods, so strategy code has one way to read or change it.
func TestStratJobExportsNoMutableState(t *testing.T) {
	allowed := map[string]bool{"Strat": true, "Env": true, "DataHub": true, "Ins": true, "TimeFrame": true, "Account": true, "More": true}
	typ := reflect.TypeOf(StratJob{})
	for i := 0; i < typ.NumField(); i++ {
		if f := typ.Field(i); f.IsExported() && !allowed[f.Name] {
			t.Errorf("StratJob exports field %s: keep job state private and add a method if authors need it", f.Name)
		}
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
