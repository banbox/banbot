package seriestest

import (
	"context"
	"testing"

	"github.com/banbox/banbot/orm"
)

func memInfo() *orm.SeriesInfo {
	return &orm.SeriesInfo{Name: "macro", TimeFrame: "1d", Binding: orm.SeriesBinding{
		Table: "mem_macro", TimeColumn: "ts", EndColumn: "end_ms", SIDColumn: "sid",
		Fields: []orm.SeriesField{{Name: "value", Type: "float", Role: "value"}, {Name: "label", Type: "string", Role: "custom"}},
	}}
}

func TestMemRepoKeepsCustomValuesAndNulls(t *testing.T) {
	ctx, info, repo := context.Background(), memInfo(), NewMemRepo()
	rows := []*orm.DataRecord{
		{Sid: 7, TimeMS: 1000, EndMS: 2000, Values: map[string]any{"value": 1.5, "label": "a"}},
		{Sid: 7, TimeMS: 2000, EndMS: 3000, Values: map[string]any{"value": nil, "label": "b"}},
	}
	if err := repo.InsertSeriesBatch(ctx, info, rows); err != nil {
		t.Fatal(err)
	}
	if err := repo.UpdateSeriesCoverage(ctx, info, 7, 1000, 3000, rows); err != nil {
		t.Fatal(err)
	}
	rows[0].Values["label"] = "mutated" // the repo must not alias caller maps
	got, err := repo.QuerySeriesRange(ctx, info, 7, 0, 5000, 0)
	if err != nil || len(got) != 2 {
		t.Fatalf("rows=%v err=%v", got, err)
	}
	if got[0].Values["label"] != "a" || got[0].Values["value"] != 1.5 {
		t.Fatalf("custom values lost: %v", got[0].Values)
	}
	if v, ok := got[1].Values["value"]; !ok || v != nil {
		t.Fatalf("NULL must stay a present nil value: %v", got[1].Values)
	}
	if start, stop, _ := repo.GetSeriesRange(ctx, info, 7); start != 1000 || stop != 3000 {
		t.Fatalf("range=%d..%d", start, stop)
	}
}

func TestMemRepoCoverageAndDelete(t *testing.T) {
	ctx, info, repo := context.Background(), memInfo(), NewMemRepo()
	// a known-empty span is answered: nothing is missing, but no row and no data range exist
	if err := repo.UpdateSeriesCoverage(ctx, info, 7, 1000, 2000, nil); err != nil {
		t.Fatal(err)
	}
	miss, _ := repo.MissingSeriesRanges(ctx, info, 7, 1000, 4000)
	if len(miss) != 1 || miss[0] != (orm.MSRange{Start: 2000, Stop: 4000}) {
		t.Fatalf("missing=%v", miss)
	}
	if start, stop, _ := repo.GetSeriesRange(ctx, info, 7); start != 0 || stop != 0 {
		t.Fatalf("an empty span holds no data: %d..%d", start, stop)
	}
	if err := repo.DeleteSeriesRange(ctx, info, 7, 1000, 2000); err != nil {
		t.Fatal(err)
	}
	if miss, _ = repo.MissingSeriesRanges(ctx, info, 7, 1000, 2000); len(miss) != 1 {
		t.Fatalf("deleted coverage must be missing again: %v", miss)
	}
}
