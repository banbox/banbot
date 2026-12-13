package archtest

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The runtime dependency structs (biz/data/goods RuntimeDeps, engine.State) embed a shared *rtenv.Env, so a
// value copy still points at the same Env: `c := *deps; c.Core = x` silently rewrites the original's Core
// too. A copy that overrides an Env field must first derive its own Env (`c.Env = deps.Env.With(nil)`).
var (
	envCopyStmt  = regexp.MustCompile(`^\s*(\w+)\s*:?=\s*\*\w+(?:\.\w+)*\s*$`)
	envFieldName = `(Core|Clock|Config|Symbols|Storage|Markets)`
)

// Value copies of these types have their own fields of the same names (no embedded Env).
var envCopyExempt = map[string]bool{
	"config/universe.go": true,
	"config/biz.go":      true,
}

func TestNoEnvMutationThroughValueCopies(t *testing.T) {
	root := "../.."
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		if d.IsDir() {
			if path != root && (strings.HasPrefix(d.Name(), ".") || rel == "web/ui" || rel == "tmp") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") || envCopyExempt[filepath.ToSlash(rel)] {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		lines := strings.Split(string(raw), "\n")
		for i, line := range lines {
			m := envCopyStmt.FindStringSubmatch(line)
			if m == nil {
				continue
			}
			v := regexp.QuoteMeta(m[1])
			derive := regexp.MustCompile(`\b` + v + `\.Env\s*=`)
			write := regexp.MustCompile(`\b` + v + `\.` + envFieldName + `\s*=[^=]`)
			for j := i + 1; j < len(lines) && j < i+40; j++ {
				if derive.MatchString(lines[j]) {
					break
				}
				if write.MatchString(lines[j]) {
					t.Errorf("%s:%d: %q overrides an Env field on a value copy (line %d) without deriving its own Env",
						filepath.ToSlash(rel), j+1, strings.TrimSpace(lines[j]), i+1)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
