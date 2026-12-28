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
		facetSink += job.Orders().PendingEntries() + job.Orders().PendingExits()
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
	want := []string{"Data", "Enter", "EnterProposal", "Exit", "Facts", "Feeds", "IsBacktest", "IsLive", "IsRealLive", "IsWarmUp", "NowMS",
		"Orders", "Position", "Propose", "Wallet"}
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

// The queued-request view counts what Enter/Exit queued and the engine has not submitted yet.
func TestPendingRequestCounts(t *testing.T) {
	job := &StratJob{}
	if job.Orders().PendingEntries() != 0 || job.Orders().PendingExits() != 0 {
		t.Fatal("a fresh job has queued requests")
	}
	job.entrys = append(job.entrys, &EnterReq{}, &EnterReq{})
	job.exits = append(job.exits, &ExitReq{})
	if got := job.Orders().PendingEntries(); got != 2 {
		t.Fatalf("PendingEntries = %d, want 2", got)
	}
	if got := job.Orders().PendingExits(); got != 1 {
		t.Fatalf("PendingExits = %d, want 1", got)
	}
}
