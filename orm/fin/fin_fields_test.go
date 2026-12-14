package fin

import "testing"

// TestFinFieldCatalogCoversEveryStandardField: the metadata table and the standard field lists are the same set.
func TestFinFieldCatalogCoversEveryStandardField(t *testing.T) {
	want := 0
	for _, statement := range FinStatements() {
		want += len(FinStdFields(statement))
	}
	got := FinFieldCatalog()
	if len(got) != want || len(finFieldMeta) != want {
		t.Fatalf("catalog has %d entries (table %d), standard fields %d", len(got), len(finFieldMeta), want)
	}
	units := map[string]bool{"currency": true, "currency_per_share": true, "shares": true, "ratio": true, "multiple": true}
	signs := map[string]bool{"positive": true, "signed": true, "outflow_negative": true}
	for _, m := range got {
		if !IsFinStdField(m.Statement, m.Name) || !units[m.Unit] || !signs[m.Sign] || m.Description == "" {
			t.Errorf("bad entry %+v", m)
		}
	}
}
