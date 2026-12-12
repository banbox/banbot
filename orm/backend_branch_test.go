package orm

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// backendBranchAllowance is the number of engine branches (isQuestDB(), IsQuestDB(), Kind() comparisons,
// BackendQuest/BackendPg references) each non-backend file may still contain. Dialect differences belong to the
// Backend implementations (backend*.go); the budget only shrinks. Lower a number when a branch is removed, and
// delete the entry at zero.
var backendBranchAllowance = map[string]int{
	"adj_factor_store.go": 6,
	"db.go":               1,
	"fin_asof.go":         3,
	"fin_store.go":        4,
	"instrument_store.go": 9,
	"pg_queries.go":       1,
	"pub_meta_queries.go": 6,
	"rule_import.go":      2,
	"symbol_state.go":     2,
}

var backendBranchRe = regexp.MustCompile(`isQuestDB\(\)|IsQuestDB\(\)|Kind\(\) *[!=]=|\bBackendQuest\b|\bBackendPg\b`)

func isBackendFile(name string) bool {
	return strings.HasPrefix(name, "backend") || name == "storage.go"
}

// TestEngineBranchesLiveInBackends keeps engine branches inside the Backend implementations: every other file
// stays within its (shrinking) allowance.
func TestEngineBranchesLiveInBackends(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(files)
	seen := map[string]bool{}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") || isBackendFile(name) {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		n := len(backendBranchRe.FindAllIndex(src, -1))
		seen[name] = true
		if limit := backendBranchAllowance[name]; n > limit {
			t.Errorf("%s has %d engine branches, allowed %d: move the dialect difference into a Backend method", name, n, limit)
		} else if n < limit {
			t.Errorf("%s has %d engine branches, allowance is %d: lower it", name, n, limit)
		}
	}
	for name := range backendBranchAllowance {
		if !seen[name] {
			t.Errorf("allowance for %s, which no longer exists: delete the entry", name)
		}
	}
}
