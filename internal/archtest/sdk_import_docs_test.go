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

func sdkImportAllowed(path string) bool { return sdkImportAllowedFunc(path) }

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
