package base

import (
	"reflect"
	"testing"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
)

func TestDiagnosticCoverageDistinguishesConfirmedAndUnverifiedGaps(t *testing.T) {
	ranges := []orm.SRange{
		{StartMs: 0, StopMs: 9, HasData: true},
		{StartMs: 8, StopMs: 14, HasData: true},
		{StartMs: 14, StopMs: 21},
		{StartMs: 23, StopMs: 29, HasData: true},
	}
	got, err := diagnosticCoverageSpans(ranges, 10, 30, false)
	want := []DiagnosticCoverageSpan{
		{10, 14, "covered"}, {14, 21, "known_empty"}, {21, 23, "unverified"},
		{23, 29, "covered"}, {29, 30, "unverified"},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("coverage = %+v, %v, want %+v", got, err, want)
	}
	got, err = diagnosticCoverageSpans(ranges, 10, 30, true)
	if err != nil || !reflect.DeepEqual(got, want[:4]) {
		t.Fatalf("truncated coverage = %+v, %v", got, err)
	}
	ranges[3].StartMs = 20
	if _, err := diagnosticCoverageSpans(ranges, 10, 30, false); err == nil {
		t.Fatal("overlapping snapshot was accepted")
	}
}

func TestResolveDiagnosticSeriesUsesCatalogTimeframeBinding(t *testing.T) {
	catalog := data.NewDataSourceCatalog()
	if err := catalog.RegisterDataSource(data.NewOpenInterestDataSource(nil)); err != nil {
		t.Fatal(err)
	}
	info, tf, err := ResolveDiagnosticSeries(catalog, "open_interest", "30m")
	if err != nil || tf != "30m" || info.Binding.Table != "open_interest_30m" {
		t.Fatalf("resolved series = %+v, %q, %v", info, tf, err)
	}
	for _, input := range []struct{ source, tf string }{
		{"open_interest", "11m"}, {"../open_interest", "30m"}, {"kline", "1m;--"},
	} {
		if _, _, err := ResolveDiagnosticSeries(catalog, input.source, input.tf); err == nil {
			t.Fatalf("accepted unresolved binding %+v", input)
		}
	}
}

func TestDiagnosticValueFieldsPreserveDeclaredProjection(t *testing.T) {
	schema := &DiagnosticSeriesSchema{Source: "kline", Fields: []DiagnosticSeriesField{
		{Name: "sid", Type: "integer", Role: "key"},
		{Name: "custom", Type: "bigint", Nullability: "nullable"},
		{Name: "risk", Type: "jsonb", Nullability: "nullable"},
	}}
	got, err := DiagnosticValueFields(schema, "")
	if err != nil || !reflect.DeepEqual(got, []string{"custom", "risk"}) {
		t.Fatalf("default value fields = %v, %v", got, err)
	}
	if _, err := DiagnosticValueFields(schema, `risk", close --`); err == nil {
		t.Fatal("accepted undeclared field")
	}
}
