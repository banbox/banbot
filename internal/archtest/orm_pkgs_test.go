package archtest

import (
	"path"
	"strings"
	"testing"
)

// ormLayers lists the packages the former monolithic package orm was split into, lowest first. Imports go from
// a later package to an earlier one only: the root package orm (model types and small interfaces) imports none
// of its sub-packages, storage knows no domain, and the domains stack as
//
//	orm < storage < calendarstore < catalog < roll < adjust < series < download < refdata < fin < archive < schemas
//
// orm/qdbx, orm/sqlitex, orm/ormo and orm/ormu are not part of the stack.
var ormLayers = []string{
	"orm", "orm/storage", "orm/calendarstore", "orm/catalog", "orm/roll", "orm/adjust", "orm/series",
	"orm/download", "orm/refdata", "orm/fin", "orm/archive", "orm/schemas",
}

func TestOrmPackageDirection(t *testing.T) {
	index := map[string]int{}
	for i, p := range ormLayers {
		index[p] = i
	}
	for e := range loadEdges(t) {
		from, okf := index[e.from]
		to, okt := index[e.to]
		if okf && okt && to >= from {
			t.Errorf("%s must not import %s (stack: %s)", e.from, e.to, strings.Join(ormLayers, " < "))
		}
	}
	// the stack imports the foundation helpers of orm, never the other way round
	for e := range loadEdges(t) {
		if _, ok := index[e.to]; ok && (e.from == "orm/qdbx" || e.from == "orm/sqlitex") {
			t.Errorf("%s must not import %s", e.from, e.to)
		}
	}
}

// isTestSupport reports the packages that exist only to serve tests: the orm test-support packages (ormtest,
// storagetest, catalogtest, adjusttest, seriestest) and the shared test environment helpers.
func isTestSupport(pkg string) bool {
	if pkg == "internal/testenv" || pkg == "internal/testutil" {
		return true
	}
	return strings.HasPrefix(pkg, "orm/") && strings.HasSuffix(path.Base(pkg), "test")
}

// TestTestSupportOnlyImportedByTests keeps test doubles out of production binaries: no non-test file of a
// package imports a test-support package (test files and the support packages themselves may).
func TestTestSupportOnlyImportedByTests(t *testing.T) {
	for e := range loadEdges(t) {
		if isTestSupport(e.to) && !isTestSupport(e.from) {
			t.Errorf("%s imports the test-support package %s from non-test code", e.from, e.to)
		}
	}
}
