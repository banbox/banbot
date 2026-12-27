package archtest

import (
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"sort"
	"strings"
	"testing"
)

// pkgBaseAllowed are the only non-pkg banbot packages a pkg/ package may import (production and test files):
// the layer-0 foundation. Every entry must still be imported by some pkg/ package; delete it once unused.
var pkgBaseAllowed = map[string]string{
	"btime":              "clock facade (btime.Now/UTC), layer 0",
	"core":               "shared constants, error codes and log helpers, layer 0",
	"internal/goroutine": "supervised goroutine launcher, layer 0",
	"internal/registry":  "generic registry primitive, layer 0",
	"internal/testutil":  "test-only helper (ephemeral ports, temp dirs)",
	"testguard":          "test-only network and credential guard, standard library only",
}

// pkgThirdParty are the approved third-party modules (path prefixes) for pkg/ packages. Anything else must
// not be imported there; entries without an importer are reported as stale.
var pkgThirdParty = []string{
	"github.com/banbox/banexg", "github.com/banbox/bntp", "github.com/banbox/cron/v3",
	"github.com/felixge/fgprof", "github.com/flopp/go-findfont", "github.com/fogleman/gg",
	"github.com/google/uuid", "github.com/jackc/pgx/v5/pgconn", "github.com/sasha-s/go-deadlock",
	"github.com/schollz/progressbar/v3", "github.com/shopspring/decimal", "go.uber.org/zap",
	"golang.org/x/image", "golang.org/x/text", "gonum.org/v1/gonum", "gopkg.in/yaml.v3",
}

// TestPkgImportGuard keeps pkg/ a set of generic libraries: stdlib, other pkg/ packages, the layer-0
// foundation in pkgBaseAllowed and approved third-party modules only.
func TestPkgImportGuard(t *testing.T) {
	cmd := exec.Command("go", "list", "-e", "-json=ImportPath,Imports,TestImports,XTestImports", "./pkg/...")
	cmd.Dir = "../.."
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	var pkgs []listedPkg
	for dec := json.NewDecoder(strings.NewReader(string(out))); ; {
		var p listedPkg
		if err := dec.Decode(&p); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		pkgs = append(pkgs, p)
	}
	usedBase := map[string]bool{}
	usedThird := map[string]bool{}
	var bad []string
	for _, p := range pkgs {
		from, _ := rel(p.ImportPath)
		all := append(append(append([]string{}, p.Imports...), p.TestImports...), p.XTestImports...)
		for _, imp := range all {
			if to, ok := rel(imp); ok {
				if hasPrefixPkg(to, "pkg") {
					continue
				}
				if _, ok := pkgBaseAllowed[to]; ok {
					usedBase[to] = true
					continue
				}
				bad = append(bad, fmt.Sprintf("%s imports banbot package %s (pkg/ may only use pkgBaseAllowed)", from, to))
				continue
			}
			if !strings.Contains(strings.SplitN(imp, "/", 2)[0], ".") {
				continue // stdlib
			}
			ok := false
			for _, tp := range pkgThirdParty {
				if hasPrefixPkg(imp, tp) {
					usedThird[tp] = true
					ok = true
				}
			}
			if !ok {
				bad = append(bad, fmt.Sprintf("%s imports unapproved module %s (add to pkgThirdParty if justified)", from, imp))
			}
		}
	}
	for to := range pkgBaseAllowed {
		if !usedBase[to] {
			bad = append(bad, "stale pkgBaseAllowed entry, delete it: "+to)
		}
	}
	for _, tp := range pkgThirdParty {
		if !usedThird[tp] {
			bad = append(bad, "stale pkgThirdParty entry, delete it: "+tp)
		}
	}
	sort.Strings(bad)
	for _, s := range bad {
		t.Error(s)
	}
}
