package archtest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// webPackageLineLimit caps the non-test lines of one web adapter package: web/dev and web/live are split
// into domain packages so that the directory tree names the domain and no package grows into a god object.
const webPackageLineLimit = 3000

// webDevTreeLineLimit caps the whole web/dev tree: the developer Web adapter keeps only op wiring, guards and
// glue, and the business logic lives in web/workspace/*. The per-package cap for web/dev is webDevPackageLineLimit.
const (
	webDevTreeLineLimit    = 5000
	webDevPackageLineLimit = 1000
)

func TestWebAdapterPackagesStaySmall(t *testing.T) {
	total := map[string]int{}
	for _, root := range []string{"../../web/dev", "../../web/live"} {
		err := filepath.WalkDir(root, func(dir string, d os.DirEntry, err error) error {
			if err != nil || !d.IsDir() {
				return err
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				return err
			}
			lines := 0
			for _, e := range entries {
				name := e.Name()
				if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
					continue
				}
				raw, err := os.ReadFile(filepath.Join(dir, name))
				if err != nil {
					return err
				}
				lines += strings.Count(string(raw), "\n")
			}
			total[root] += lines
			limit := webPackageLineLimit
			if root == "../../web/dev" {
				limit = webDevPackageLineLimit
			}
			if lines > limit {
				t.Errorf("%s has %d non-test lines, limit %d: split it by domain", filepath.ToSlash(dir), lines, limit)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if lines := total["../../web/dev"]; lines > webDevTreeLineLimit {
		t.Errorf("web/dev has %d non-test lines, limit %d: move business logic into web/workspace", lines, webDevTreeLineLimit)
	}
}
