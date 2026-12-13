package live

import (
	"context"
	"reflect"
	"testing"

	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
)

func TestGenericSubscriptionsUnionAndCoverageWithoutJobs(t *testing.T) {
	catalog := source.NewDataSourceCatalog()
	src := newStubRegistrySource("generic_macro")
	src.info.Binding.Fields = []orm.SeriesField{{Name: "value", Type: "float"}, {Name: "label", Type: "string"}}
	src.rows = []*orm.DataRecord{{TimeMS: 100, EndMS: 200, Values: map[string]any{"value": nil, "label": "CPI"}}}
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatal(err)
	}
	exs := &orm.Instrument{ID: 7, Symbol: "CPI"}
	subs := []source.Subscription{
		{Source: src.info.Name, Ins: exs, TimeFrame: "1d", Fields: []string{"value"}, WarmupNum: 2},
		{Source: src.info.Name, Ins: exs, TimeFrame: "1d", Fields: []string{"label"}, WarmupNum: 5},
	}
	got, err := catalog.NormalizeSubscriptions(subs)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].WarmupNum != 5 || !reflect.DeepEqual(got[0].Fields, []string{"value", "label"}) {
		t.Fatalf("merged subscriptions: %+v", got)
	}
	if !reflect.DeepEqual(subs[0].Fields, []string{"value"}) {
		t.Fatal("mutated input")
	}
	repo := &stubSeriesRepo{}
	for range 2 {
		if err := catalog.EnsureSubscriptionsRange(context.Background(), repo, subs, 100, 200); err != nil {
			t.Fatal(err)
		}
	}
	if src.fetchCount != 1 {
		t.Fatalf("coverage did not deduplicate fetches: %d", src.fetchCount)
	}
	// A known-empty range is covered as well; distinct SID/source keys aren't.
	if err := repo.UpdateSeriesCoverage(context.Background(), src.info, 8, 100, 200, nil); err != nil {
		t.Fatal(err)
	}
	missing, err2 := repo.MissingSeriesRanges(context.Background(), src.info, 8, 100, 200)
	if err2 != nil || len(missing) != 0 {
		t.Fatalf("known empty coverage: %v %v", missing, err2)
	}
	missing, _ = repo.MissingSeriesRanges(context.Background(), src.info, 9, 100, 200)
	if len(missing) != 1 {
		t.Fatal("coverage leaked across SID")
	}
	other := *src.info
	other.Name = "other"
	missing, _ = repo.MissingSeriesRanges(context.Background(), &other, 8, 100, 200)
	if len(missing) != 1 {
		t.Fatal("coverage leaked across sources")
	}
}
