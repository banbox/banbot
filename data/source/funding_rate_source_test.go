package source

import (
	"sort"
	"testing"

	"github.com/banbox/banbot/orm"
)

func mergeMemRanges(items []orm.MSRange) []orm.MSRange {
	if len(items) == 0 {
		return nil
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Start < items[j].Start })
	out := []orm.MSRange{items[0]}
	for _, cur := range items[1:] {
		last := &out[len(out)-1]
		if cur.Start <= last.Stop {
			if cur.Stop > last.Stop {
				last.Stop = cur.Stop
			}
			continue
		}
		out = append(out, cur)
	}
	return out
}

func TestBuiltinFundingRateRegisteredAndRuntimeIsolated(t *testing.T) {
	names := registeredDataSourceNamesForTest()
	found := false
	for _, name := range names {
		if name == orm.SeriesSourceFundingRate {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected built-in %q in registeredDataSourceNamesForTest(), got %v", orm.SeriesSourceFundingRate, names)
	}

	cat1, err := RuntimeCatalogFromRegisteredSources()
	if err != nil {
		t.Fatalf("RuntimeCatalogFromRegisteredSources failed: %v", err)
	}
	cat2, err := RuntimeCatalogFromRegisteredSources()
	if err != nil {
		t.Fatalf("second RuntimeCatalogFromRegisteredSources failed: %v", err)
	}
	src1 := cat1.GetDataSource(orm.SeriesSourceFundingRate)
	src2 := cat2.GetDataSource(orm.SeriesSourceFundingRate)
	if src1 == nil || src2 == nil || src1 == src2 {
		t.Fatalf("expected distinct runtime funding_rate instances, got %p vs %p", src1, src2)
	}
	info := src1.Info()
	if info.Name != "funding_rate" || info.TimeFrame != "8h" || info.Binding.Table != "funding_rate_8h" {
		t.Fatalf("unexpected funding_rate SeriesInfo: %+v", info)
	}
}
