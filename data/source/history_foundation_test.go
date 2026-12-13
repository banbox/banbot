package source

import (
	"context"
	"testing"

	"github.com/banbox/banbot/series"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

type pageTrackingRepo struct {
	stubSeriesRepo
	limits []int
}

func (r *pageTrackingRepo) QuerySeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, start, end int64, limit int) ([]*orm.DataRecord, *errs.Error) {
	r.limits = append(r.limits, limit)
	return r.stubSeriesRepo.QuerySeriesRange(ctx, info, sid, start, end, limit)
}

func TestSeriesPrefetchBudgetAcross500Streams(t *testing.T) {
	catalog := NewDataSourceCatalog()
	src := newStubRegistrySource("budget_macro")
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatal(err)
	}
	p := newHistTestProvider(t, histTestDeps(catalog, &config.TimeTuple{StartMS: 100, EndMS: 1000}, 100), nil)
	repo := &pageTrackingRepo{}
	for i := 0; i < 10; i++ {
		repo.queryRows = append(repo.queryRows, &orm.DataRecord{TimeMS: 100 + int64(i)*10, EndMS: 110 + int64(i)*10, Values: map[string]any{"value": float64(i)}})
	}
	p.seriesRepo = repo
	if err := p.SetSeriesPrefetch(20_000, 1000); err != nil {
		t.Fatal(err)
	}
	var subs []Subscription
	for sid := int32(1); sid <= 500; sid++ {
		subs = append(subs, Subscription{Source: src.info.Name, Ins: &orm.Instrument{ID: sid}, TimeFrame: "1d"})
	}
	if err := p.SetSubscriptions(subs); err != nil {
		t.Fatal(err)
	}
	if err := p.SetSubscriptions(subs); err == nil {
		t.Fatal("generic plan replaced after initialization")
	}
	retained := 0
	for _, f := range p.series {
		retained += len(f.rows)
	}
	if len(p.series) != 500 || retained != 1000 {
		t.Fatalf("streams=%d retained=%d", len(p.series), retained)
	}
	for _, limit := range repo.limits {
		if limit != 2 {
			t.Fatalf("unbounded page: %d", limit)
		}
	}
	if err := p.SetSeriesPrefetch(2, 5); err == nil {
		t.Fatal("changed budget after subscription")
	}
	q := newHistTestProvider(t, histTestDeps(catalog, &config.TimeTuple{StartMS: 100, EndMS: 1000}, 100), nil)
	if err := q.SetSeriesPrefetch(2, 499); err != nil {
		t.Fatal(err)
	}
	if err := q.SetSubscriptions(subs); err == nil {
		t.Fatal("insufficient budget admitted")
	}
}

func TestGenericSubscriptionInitializationFailureCannotReplay(t *testing.T) {
	catalog := NewDataSourceCatalog()
	src := newStubRegistrySource("invalid_projection")
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatal(err)
	}
	p := newHistTestProvider(t, histTestDeps(catalog, &config.TimeTuple{StartMS: 100, EndMS: 1000}, 100), nil)
	p.seriesRepo = &stubSeriesRepo{queryErr: testErr("read failure")}
	subs := []Subscription{{Source: src.info.Name, Ins: &orm.Instrument{ID: 1}, TimeFrame: "1d"}}
	if err := p.SetSubscriptions(subs); err == nil {
		t.Fatal("source failure not returned")
	}
	if err := p.LoopMain(); err == nil {
		t.Fatal("partial generic plan was replayed")
	}
	if err := p.SetSubscriptions(subs); err == nil {
		t.Fatal("failed provider was reused")
	}
}

func TestLegacySeriesSubsUnionRetainsDefaultProjection(t *testing.T) {
	catalog := NewDataSourceCatalog()
	src := newStubRegistrySource("legacy_union")
	src.info.Binding.Fields = append(src.info.Binding.Fields, orm.SeriesField{Name: "label", Type: "string"})
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatal(err)
	}
	p := newHistTestProvider(t, histTestDeps(catalog, &config.TimeTuple{StartMS: 100, EndMS: 1000}, 100), nil)
	p.seriesRepo = &stubSeriesRepo{}
	exs := &orm.Instrument{ID: 1}
	if err := p.SetSeriesSubs([]*series.DataSub{{Source: src.info.Name, Ins: exs, TimeFrame: "1d"}, {Source: src.info.Name, Ins: exs, TimeFrame: "1d", Fields: []string{"value"}}}); err != nil {
		t.Fatal(err)
	}
	if len(p.series) != 1 {
		t.Fatalf("duplicate feeds: %d", len(p.series))
	}
	for _, f := range p.series {
		if len(f.info.Binding.Fields) != 2 {
			t.Fatalf("default projection narrowed: %+v", f.info.Binding.Fields)
		}
	}
}
