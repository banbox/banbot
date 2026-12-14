package archtest

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const modulePrefix = "github.com/banbox/banbot/"

// sdkDataTypePackages are packages whose data types appear in the signatures of the SDK (orm.Instrument of
// StratJob.Ins, ormo.InOutOrder of the order callbacks, errs.Error of Enter/Exit, ...). Strategy code names these
// types and reads their fields and methods; it does not call the engine functions of those packages. They carry
// no surface snapshot of their own: the types are the engine's data model and change with its migration notes.
var sdkDataTypePackages = []string{"orm", "orm/ormo", "orm/fin", "orm/catalog"}

// sdkExternalModules are imports of other modules a strategy may use next to the SDK: the indicator library, the
// logging pair of every banbot component (banexg/log writes through zap fields) and the shared error and venue
// types of banexg. They are versioned by go.mod, not by the surface snapshot.
var sdkExternalModules = []string{
	"github.com/banbox/banta", "github.com/banbox/banta/tav",
	"github.com/banbox/banexg", "github.com/banbox/banexg/errs",
	"github.com/banbox/banexg/log", "go.uber.org/zap",
}

// sdkDocFiles are the strategy-author documents whose Go code blocks may only import the stable set.
var sdkDocFiles = []string{
	"kb/kb_ts_cn.md", "kb/kb_ts_en.md", "kb/kb_factor_cn.md", "kb/kb_factor_en.md",
	"kb/kb_statarb_cn.md", "kb/kb_statarb_en.md",
	"bandoc/zh-CN/guide/strat_custom.md", "bandoc/en-US/guide/strat_custom.md",
	"bandoc/zh-CN/guide/factor.md", "bandoc/en-US/guide/factor.md",
	"bandoc/zh-CN/guide/statarb.md", "bandoc/en-US/guide/statarb.md",
	"bandoc/zh-CN/api/strat.md", "bandoc/en-US/api/strat.md",
	"bandoc/zh-CN/api/factor.md", "bandoc/en-US/api/factor.md",
	"bandoc/zh-CN/guide/init_project.md", "bandoc/en-US/guide/init_project.md",
}

// sdkImportAllowed reports whether a strategy source may import path: the standard library, the stable set, the
// data-type packages, the external modules, and the author's own packages (anything outside banbot and its
// sibling modules).
func sdkImportAllowed(path string) bool {
	first, _, _ := strings.Cut(path, "/")
	if !strings.Contains(first, ".") {
		return true // standard library
	}
	for _, m := range sdkExternalModules {
		if path == m {
			return true
		}
	}
	if !strings.HasPrefix(path, modulePrefix) {
		// banbot itself is "github.com/banbox/banbot"; other banbox modules are listed above, anything else is
		// the author's (or a third party's) package
		return !strings.HasPrefix(path, "github.com/banbox/banexg") && !strings.HasPrefix(path, "github.com/banbox/banta") &&
			path != strings.TrimSuffix(modulePrefix, "/")
	}
	rel := strings.TrimPrefix(path, modulePrefix)
	if _, ok := sdkPackages[rel]; ok {
		return true
	}
	for _, p := range sdkDataTypePackages {
		if rel == p {
			return true
		}
	}
	return false
}

func TestSDKExamplesUseStableImports(t *testing.T) {
	files, _ := filepath.Glob(filepath.Join("..", "..", "strat", "examples", "*.go"))
	if len(files) == 0 {
		t.Fatal("strat/examples has no Go files")
	}
	fset := token.NewFileSet()
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, f, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range file.Imports {
			path, _ := strconv.Unquote(imp.Path.Value)
			if !sdkImportAllowed(path) {
				t.Errorf("%s imports %s, outside the stable import set", filepath.Base(f), path)
			}
		}
	}
}

var importLine = regexp.MustCompile(`^\s*(?:import\s+)?(?:[A-Za-z_.][A-Za-z0-9_]*\s+)?"([^"]+)"\s*$`)

// goImports returns the import paths of the ```go blocks of a markdown file.
func goImports(src string) []string {
	var out []string
	inGo, inImports := false, false
	for _, line := range strings.Split(src, "\n") {
		trim := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trim, "```go"):
			inGo = true
		case strings.HasPrefix(trim, "```"):
			inGo, inImports = false, false
		case !inGo:
		case strings.HasPrefix(trim, "import ("):
			inImports = true
		case inImports && trim == ")":
			inImports = false
		case inImports || strings.HasPrefix(trim, "import "):
			if m := importLine.FindStringSubmatch(line); m != nil {
				out = append(out, m[1])
			}
		}
	}
	return out
}

func TestSDKDocsUseStableImports(t *testing.T) {
	for _, rel := range sdkDocFiles {
		raw, err := os.ReadFile(filepath.Join("..", "..", filepath.FromSlash(rel)))
		if err != nil {
			t.Fatal(err)
		}
		bad := map[string]bool{}
		for _, path := range goImports(string(raw)) {
			if !sdkImportAllowed(path) {
				bad[path] = true
			}
		}
		var list []string
		for p := range bad {
			list = append(list, p)
		}
		sort.Strings(list)
		if len(list) > 0 {
			t.Errorf("%s: Go examples import packages outside the stable import set: %v", rel, list)
		}
	}
}

// The import-set table of the SDK docs names every package of the guard, so the page and the guard agree.
func TestSDKImportTableMatchesGuard(t *testing.T) {
	for _, rel := range []string{"bandoc/zh-CN/guide/strat_custom.md", "bandoc/en-US/guide/strat_custom.md"} {
		raw, err := os.ReadFile(filepath.Join("..", "..", filepath.FromSlash(rel)))
		if err != nil {
			t.Fatal(err)
		}
		doc := string(raw)
		var want []string
		for p := range sdkPackages {
			want = append(want, modulePrefix+p)
		}
		want = append(want, sdkExternalModules...)
		sort.Strings(want)
		for _, p := range want {
			if !strings.Contains(doc, "`"+p+"`") {
				t.Errorf("%s: the stable import set table does not list %s", rel, p)
			}
		}
		// the type-only packages share one row, the later ones by their path below orm
		for _, p := range sdkDataTypePackages {
			if !strings.Contains(doc, "`"+modulePrefix+p+"`") && !strings.Contains(doc, "`"+p+"`") {
				t.Errorf("%s: the stable import set table does not list %s", rel, p)
			}
		}
	}
}
