package archtest

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// sdkPackages is the stable import set for strategy authors (documented in bandoc, guide "strategy import set").
// The value narrows a package to the listed top-level names; nil means the whole exported surface. banta
// (github.com/banbox/banta) is the indicator library of its own module and is not part of this list.
//
// Changing an exported name of these packages breaks every strategy project: the surface is snapshotted in
// testdata/sdk_import_set.txt, and a diff fails the test until the snapshot is regenerated on purpose:
//
//	UPDATE_SDK_SURFACE=1 go test ./internal/archtest/ -run TestSDKImportSetSurface
//
// Commit the regenerated file together with the migration note (bandoc strat_api_migration) of the change.
var sdkPackages = map[string][]string{
	"strat":                     nil,                    // TradeStrat, Spec, Handlers, StratJob, DataEvent, order options, AddStratGroup
	"strat/kit":                 nil,                    // job / session helpers of time-series strategies
	"factor/core":               nil,                    // fcore: Plan, Session, Batch, indicator graph
	"factor/runner":             nil,                    // Registry, Default, Config, Params, Run
	"factor/stat":               nil,                    // BandConfig and spread statistics used by specs
	"factor/strategies/statarb": nil,                    // fstatarb: RegisterPairs / RegisterRollingPairs / RegisterBaskets...
	"factor/research":           {"ComboSpec", "Equal"}, // the return type of a custom factor definition
	"config":                    {"RunPolicyConfig"},
	"cli":                       {"RunCmd"},
	// core: the hyperparameter distributions of RunPolicyConfig.Def/DefInt
	"core": {"PNorm", "PNormF", "PUniform", "Param"},
	// market/calendar: the session and calendar helpers (the btime helpers moved here, strat/migrate rewrites to them)
	"market/calendar": {
		"InUTCWindow", "SessionDayIndex", "SessionStartMS", "MinutesIntoSession", "IsNearSessionEnd", "BarInUTCWindow",
		"BarTouchesUTCWeekdays", "NormalizeDayMinutes", "UTCSessionWindow", "NamedSession", "MinuteMS", "HourMS", "DayMS",
		"MinutesPerDay", "DayOfWeekUTC", "ISODayOfWeekUTC", "DaysInMonthUTC", "DaysFromMonthStartUTC",
		"DaysBeforeMonthEndUTC", "WeekOfMonthUTC", "InMonthRangeUTC", "IsFirstBarOfPeriodUTC", "IsLeapYearUTC",
		"IsMonthlyExpiryDayUTC", "IsNthWeekdayOfMonthUTC", "IsTurnOfMonthUTC", "LastWeekdayOfMonthUTC",
		"NthWeekdayOfMonthUTC", "UTCCalendarParts", "Calendar", "FullDay",
	},
}

func TestSDKImportSetSurface(t *testing.T) {
	var lines []string
	pkgs := make([]string, 0, len(sdkPackages))
	for pkg := range sdkPackages {
		pkgs = append(pkgs, pkg)
	}
	sort.Strings(pkgs)
	for _, pkg := range pkgs {
		names, err := exportedSurface(filepath.Join("..", "..", filepath.FromSlash(pkg)), sdkPackages[pkg])
		if err != nil {
			t.Fatalf("%s: %v", pkg, err)
		}
		if len(names) == 0 {
			t.Fatalf("%s: SDK package exports nothing", pkg)
		}
		for _, n := range names {
			lines = append(lines, pkg+" "+n)
		}
	}
	got := strings.Join(lines, "\n") + "\n"
	path := filepath.Join("testdata", "sdk_import_set.txt")
	if os.Getenv("UPDATE_SDK_SURFACE") != "" {
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (generate with UPDATE_SDK_SURFACE=1)", err)
	}
	if string(want) != got {
		wantSet, gotSet := toSet(string(want)), toSet(got)
		var added, removed []string
		for l := range gotSet {
			if !wantSet[l] {
				added = append(added, l)
			}
		}
		for l := range wantSet {
			if !gotSet[l] {
				removed = append(removed, l)
			}
		}
		sort.Strings(added)
		sort.Strings(removed)
		t.Fatalf("the strategy SDK surface changed deliberately or not: added %v, removed %v\n"+
			"if intended, regenerate with UPDATE_SDK_SURFACE=1 and update bandoc strat_api_migration", added, removed)
	}
}

func toSet(s string) map[string]bool {
	m := map[string]bool{}
	for _, l := range strings.Split(strings.TrimSpace(s), "\n") {
		m[l] = true
	}
	return m
}

// exportedSurface lists the exported top-level declarations of a package directory (tests excluded): funcs,
// methods of exported types as "Type.Method", types, consts and vars. only narrows to the named top-level names
// (and their methods).
func exportedSurface(dir string, only []string) ([]string, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		return nil, err
	}
	keep := func(name string) bool {
		if len(only) == 0 {
			return true
		}
		for _, o := range only {
			if o == name {
				return true
			}
		}
		return false
	}
	set := map[string]bool{}
	fset := token.NewFileSet()
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, f, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if !d.Name.IsExported() {
					continue
				}
				if d.Recv == nil {
					if keep(d.Name.Name) {
						set["func "+d.Name.Name] = true
					}
					continue
				}
				if recv := recvName(d.Recv.List[0].Type); ast.IsExported(recv) && keep(recv) {
					set["method "+recv+"."+d.Name.Name] = true
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch s := spec.(type) {
					case *ast.TypeSpec:
						if s.Name.IsExported() && keep(s.Name.Name) {
							set["type "+s.Name.Name] = true
						}
					case *ast.ValueSpec:
						for _, n := range s.Names {
							if n.IsExported() && keep(n.Name) {
								set[strings.ToLower(d.Tok.String())+" "+n.Name] = true
							}
						}
					}
				}
			}
		}
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	if len(only) > 0 {
		for _, o := range only {
			found := false
			for _, k := range out {
				if strings.HasSuffix(k, " "+o) {
					found = true
				}
			}
			if !found {
				return nil, fmt.Errorf("listed SDK symbol %s does not exist", o)
			}
		}
	}
	return out, nil
}

func recvName(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.StarExpr:
		return recvName(e.X)
	case *ast.IndexExpr:
		return recvName(e.X)
	case *ast.IndexListExpr:
		return recvName(e.X)
	case *ast.Ident:
		return e.Name
	}
	return ""
}
