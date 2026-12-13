package readmodel

import (
	"encoding/json"
	"flag"
	"os"
	"slices"
	"testing"

	"github.com/banbox/banbot/orm/calendarstore"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/orm/storage"
)

var update = flag.Bool("update", false, "rewrite the golden files")

func table(t *testing.T, name string) Table {
	t.Helper()
	for _, tb := range Tables() {
		if tb.Name == name {
			return tb
		}
	}
	t.Fatalf("table %s is not in the contract", name)
	return Table{}
}

func names(columns []Column) []string {
	out := make([]string, len(columns))
	for i, c := range columns {
		out[i] = c.Name
	}
	return out
}

func keys(columns []Column) []string {
	var out []string
	for _, c := range columns {
		if c.Key {
			out = append(out, c.Name)
		}
	}
	return out
}

func logicalType(c storage.ColType) string {
	switch c {
	case storage.ColInt32:
		return "int"
	case storage.ColInt64:
		return "long"
	case storage.ColFloat64:
		return "double"
	case storage.ColBool:
		return "bool"
	case storage.ColSymbol:
		return "symbol"
	case storage.ColString:
		return "string"
	}
	return "timestamp"
}

// checkSpec compares a contract table with the TableSpec the writers create the table from. A column the
// contract does not list, a different type, key or physical name fails the test: the contract is changed on
// purpose or not at all. The json logical type is a string column that holds JSON.
func checkSpec(t *testing.T, tb Table, spec *storage.TableSpec) {
	t.Helper()
	if tb.Timescale != spec.Pg || tb.QuestDB != spec.Quest {
		t.Errorf("%s: tables %s/%s, spec %s/%s", tb.Name, tb.Timescale, tb.QuestDB, spec.Pg, spec.Quest)
	}
	if got, want := names(tb.Columns), spec.ColNames(); !slices.Equal(got, want) {
		t.Fatalf("%s: columns %v, spec %v", tb.Name, got, want)
	}
	if got, want := keys(tb.Columns), spec.KeyCols(); !slices.Equal(got, want) {
		t.Errorf("%s: key %v, spec %v", tb.Name, got, want)
	}
	for i, col := range spec.Cols {
		got := tb.Columns[i].Type
		if got == "json" {
			got = "string"
		}
		if want := logicalType(col.Type); got != want {
			t.Errorf("%s.%s: type %s, spec %s", tb.Name, col.Name, got, want)
		}
	}
}

func TestContractMatchesTableSpecs(t *testing.T) {
	checkSpec(t, table(t, TableAlias), catalog.AliasSpec)
	checkSpec(t, table(t, TableInstrumentName), catalog.NameSpec)
	checkSpec(t, table(t, TableCalendarDay), calendarstore.CalendarDaySpec)
	checkSpec(t, table(t, TableCalendarCov), calendarstore.CalendarCovSpec)
	members, sync := refdata.MembershipSpecs()
	checkSpec(t, table(t, TableMembership), members)
	checkSpec(t, table(t, TableMembershipSync), sync)
}

func TestContractInstrumentColumns(t *testing.T) {
	tb := table(t, TableInstrument)
	if got, want := names(tb.Columns), instrumentColumns(); !slices.Equal(got, want) {
		t.Fatalf("instrument columns %v, orm.InstrumentColumns %v", got, want)
	}
}

func TestContractTablesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, tb := range Tables() {
		if seen[tb.Name] || tb.Timescale == "" || tb.QuestDB == "" || len(tb.Columns) == 0 || tb.Description == "" {
			t.Errorf("table %q is duplicated or incomplete: %+v", tb.Name, tb)
		}
		seen[tb.Name] = true
	}
	for _, name := range []string{"fin_income", "fin_balance", "fin_cashflow", "fin_valuation", TableFXRate} {
		if !seen[name] {
			t.Errorf("contract lacks %s", name)
		}
	}
}

// TestContractGolden pins the published contract: any change of a table, column or type shows up as a diff of
// testdata/tables.golden.json and needs a deliberate review (and a SchemaVersion decision).
func TestContractGolden(t *testing.T) {
	raw, err := json.MarshalIndent(map[string]any{"schema_version": SchemaVersion, "tables": Tables()}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	path := "testdata/tables.golden.json"
	if *update {
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != string(raw) {
		t.Fatalf("the table contract changed; review the diff and run go test ./orm/readmodel -run TestContractGolden -update\n%s", raw)
	}
}
