package orm

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// backendBranchAllowance is the number of engine branches (isQuestDB(), IsQuestDB(), Kind() comparisons,
// BackendQuest/BackendPg references) each non-backend file of the orm packages may still contain, keyed by its
// path relative to this directory. Dialect differences belong to the Backend implementations (backend*.go); the
// budget only shrinks. Lower a number when a branch is removed, and delete the entry at zero.
var backendBranchAllowance = map[string]int{}

var backendBranchRe = regexp.MustCompile(`isQuestDB\(\)|IsQuestDB\(\)|Kind\(\) *[!=]=|\bBackendQuest\b|\bBackendPg\b`)

func isBackendFile(name string) bool {
	return strings.HasPrefix(filepath.Base(name), "backend") || name == filepath.Join("storage", "storage.go")
}

// ormSubtrees holds SQLite stores and the QuestDB toolbox: they have their own engine and are not scanned.
var ormSubtrees = map[string]bool{"ormo": true, "ormu": true, "sqlitex": true, "qdbx": true}

// TestEngineBranchesLiveInBackends keeps engine branches inside the Backend implementations: every other file
// of the orm packages stays within its (shrinking) allowance. The test-support packages (ormtest, storagetest, ...)
// hold database doubles that emulate both engines and are exempt.
func TestEngineBranchesLiveInBackends(t *testing.T) {
	var files []string
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if ormSubtrees[d.Name()] || strings.HasSuffix(d.Name(), "test") {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(path, ".go") {
			files = append(files, path)
		}
		return nil
	})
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
