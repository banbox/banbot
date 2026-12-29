// Package archtest holds architecture guard tests: the package layer rules
// (this file) and the package-level mutable state guard (globals_test.go).
//
// Run: go test ./internal/archtest/
package archtest

import (
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"sort"
	"strings"
	"testing"
)

const modPath = "github.com/banbox/banbot"

// layerOf maps a package path (relative to the module root, "" is the root
// package) to its layer. Imports may only go to the same or a lower layer.
// Longest-prefix match applies, so "web/live" falls back to the "web" entry
// unless listed explicitly.
//
// rule and market/rule/profile are layer-0 pure packages (stdlib and the YAML parser only): config validates the
// markets section through them directly, so they must not sit above config.
//
//	L0 foundation  L1 market facts  L2 data base  L3 data/execution
//	L4 factor      L5 trading biz   L6 runtime    L7 cli/entry/web
//	L8 lab (research toolbox, never imported by production packages)
var layerOf = map[string]int{
	"": 7, "cmd": 7, "cli": 7, "entry": 7, "web": 7, "research": 7, "packaging": 7, "scripts": 7,
	"runtime":   6,
	"biz/audit": 5, "biz": 5, "entry/preflight": 5, "biz/control": 5, "biz/dataio": 5, "goods": 5, "opt": 5, "notify/channel": 5, "runtime/plan": 5,
	"script": 5, "script/signal": 5, "script/stratjs": 5, "strat": 5, "strat/engine": 5, "strat/kit": 5, "strat/perf": 5,
	"factor": 4,
	"lab":    8,
	"data":   3, "execution": 3,
	"orm/derive": 2, "orm/odvalue": 2, "orm": 2, "orm/sqlitex": 0, "rtenv": 2, "series": 2, "execution/dnum": 2, "execution/wireclone": 2,
	"opt/metrics": 2, "opt/report": 2, "opt/tools": 2,
	"market/calendar": 1, "exg": 1, "exg/venue": 1, "exg/market": 1, "exg/calendarsync": 1, "exg/rulemap": 1, "market/pricing": 1,
	"marketstate": 2,
	"llm/advice":  1,
	"pkg/banio":   0, "pkg/childenv": 0, "pkg/cite": 0, "market/rule": 0, "btime": 0, "pkg/cliui": 0, "pkg/colls": 0, "config": 0, "core": 0, "pkg/fsx": 0, "internal": 0, "internal/testenv": 8, "testguard": 0, "notify": 0,
	"llm": 1,
	"kb":  0, "pkg/exprlang": 0, "pkg/sched": 0, "pkg/stats": 0, "pkg/sysx": 0, "pkg/textx": 0, "cli/tool/offline": 0,
}

// sidewaysForbidden lists same-layer edges that must not exist (plan §4).
var sidewaysForbidden = map[edge]bool{
	{"entry", "cli"}:            true, // the command line sits above the composition root: cli imports entry, never the reverse
	{"web", "cli"}:              true, // the Web server is started by the command line, it never reaches back into it
	{"biz", "notify/channel"}:   true, // business layer goes through a notify port
	{"script/hosts", "opt"}:     true,
	{"script/hosts", "web"}:     true, // prefix: script/hosts must not import web/*
	{"data", "strat"}:           true,
	{"execution", "strat"}:      true,
	{"factor/runner", "script"}: true,
	{"strat", "script"}:         true, // the JS strategy adapter lives in script/stratjs and registers itself with strat
	{"strat", "strat/engine"}:   true, // the strategy SDK (strat, kit, perf, examples) never imports the engine that runs it; the engine imports strat
}

// bizDirection is the dependency order inside the business layer (lowest first). A biz package must not
// import a package listed after it: dashboard < account < biz (shared runtime state) < control < rolls <
// orders < trader. control and orders are independent of each other, as are biz/dataio and the rest above biz.
var bizDirection = [][]string{
	{"biz/dashboard"},
	{"biz/account"},
	{"biz"},
	{"biz/control", "biz/dataio"},
	{"biz/rolls"},
	{"biz/orders"},
	{"biz/trader"},
}

// bizUpward reports the forbidden edges of bizDirection: a package importing one of a higher rank, and the
// pairs of the same rank (control, biz/dataio) importing each other.
func bizUpward(from, to string) bool {
	rank := func(p string) int {
		for i, group := range bizDirection {
			for _, q := range group {
				if p == q {
					return i
				}
			}
		}
		return -1
	}
	rf, rt := rank(from), rank(to)
	if rf < 0 || rt < 0 || from == to {
		return false
	}
	if rf < rt {
		return true
	}
	// control and orders do not know each other either way
	return rf == rt || from == "biz/control" && to == "biz/orders" || from == "biz/orders" && to == "biz/control"
}

type edge struct{ from, to string }

// allowedViolations are known violating edges (UP or forbidden sideways).
// Every entry must still exist; delete the entry once the edge is fixed.
var allowedViolations = map[edge]string{}

type listedPkg struct {
	ImportPath   string
	Imports      []string
	TestImports  []string
	XTestImports []string
}

func rel(p string) (string, bool) {
	if p == modPath {
		return "", true
	}
	if strings.HasPrefix(p, modPath+"/") {
		return strings.TrimPrefix(p, modPath+"/"), true
	}
	return "", false
}

func layer(p string) (int, bool) {
	for q := p; ; {
		if l, ok := layerOf[q]; ok {
			return l, true
		}
		i := strings.LastIndex(q, "/")
		if i < 0 {
			return 0, false
		}
		q = q[:i]
	}
}

func hasPrefixPkg(p, prefix string) bool {
	return p == prefix || strings.HasPrefix(p, prefix+"/")
}

// forbiddenSideways reports whether from->to matches a forbidden sideways rule
// (prefix match on both ends).
func forbiddenSideways(from, to string) (edge, bool) {
	for e := range sidewaysForbidden {
		if hasPrefixPkg(from, e.from) && hasPrefixPkg(to, e.to) {
			return e, true
		}
	}
	return edge{}, false
}

func loadEdges(t *testing.T) map[edge]bool {
	t.Helper()
	cmd := exec.Command("go", "list", "-e", "-json=ImportPath,Imports", "./...")
	cmd.Dir = "../.."
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	edges := map[edge]bool{}
	dec := json.NewDecoder(strings.NewReader(string(out)))
	for {
		var p listedPkg
		if err := dec.Decode(&p); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		from, ok := rel(p.ImportPath)
		if !ok {
			continue
		}
		for _, imp := range p.Imports {
			if to, ok := rel(imp); ok {
				edges[edge{from, to}] = true
			}
		}
	}
	return edges
}

func TestLayerRules(t *testing.T) {
	edges := loadEdges(t)
	found := map[edge]string{}
	for e := range edges {
		lf, okf := layer(e.from)
		lt, okt := layer(e.to)
		if !okf || !okt {
			t.Errorf("package without layer: %s or %s; add it to layerOf", e.from, e.to)
			continue
		}
		switch {
		case bizUpward(e.from, e.to):
			found[e] = "biz direction: " + e.from + " must not import " + e.to
		case lt > lf:
			found[e] = fmt.Sprintf("UP L%d -> L%d", lf, lt)
		default:
			if r, ok := forbiddenSideways(e.from, e.to); ok {
				found[e] = fmt.Sprintf("forbidden sideways rule %s -> %s", r.from, r.to)
			}
		}
	}
	// An allowlist entry also covers sub-packages on both ends (live -> web/base).
	matched := map[edge]bool{}
	var fresh []string
	for e, why := range found {
		ok := false
		for a := range allowedViolations {
			if hasPrefixPkg(e.from, a.from) && hasPrefixPkg(e.to, a.to) {
				matched[a] = true
				ok = true
			}
		}
		if !ok {
			fresh = append(fresh, fmt.Sprintf("%s -> %s (%s)", e.from, e.to, why))
		}
	}
	sort.Strings(fresh)
	for _, s := range fresh {
		t.Errorf("new layer violation: %s", s)
	}
	var stale []string
	for a := range allowedViolations {
		if !matched[a] {
			stale = append(stale, a.from+" -> "+a.to)
		}
	}
	sort.Strings(stale)
	for _, s := range stale {
		t.Errorf("allowlisted edge no longer exists, delete it from allowedViolations: %s", s)
	}
}

// dataAllowed is the import DAG inside the data tree (the compiler enforces the split of `data`):
//
//	source        the data source catalog and built-in sources: the extension point, imports no other data package
//	pipeline      the bar assembler shared by replay and live, imports no other data package
//	data          the shared runtime deps and feeder core, imports source and pipeline only
//	fundamentals  fin_* sync, on the deps
//	spider        the collector process (LiveSpider, Miner) and its wire types, on the deps; never on live
//	replay        back-test provider, heap driver and series/trade feeders
//	live          live provider, watcher, ingress, subscription install; reads the spider wire types
//	feaserver     the gRPC feature server, on the deps; nothing imports it but entry
var dataAllowed = map[string][]string{
	"data":              {"data/source", "data/pipeline"},
	"data/source":       {},
	"data/pipeline":     {},
	"data/fundamentals": {"data"},
	"data/spider":       {"data"},
	"data/replay":       {"data", "data/source", "data/fundamentals", "data/pipeline"},
	"data/live":         {"data", "data/source", "data/fundamentals", "data/pipeline", "data/spider"},
	"data/sector":       {},
	"data/feaserver":    {"data"},
}

// TestDataSubpackageDependencies keeps the data sub-packages layered: source/spider never import replay or live,
// replay and live never import each other.
func TestDataSubpackageDependencies(t *testing.T) {
	edges := loadEdges(t)
	for e := range edges {
		if !hasPrefixPkg(e.from, "data") || !hasPrefixPkg(e.to, "data") || e.from == e.to {
			continue
		}
		allowed, ok := dataAllowed[e.from]
		if !ok {
			t.Errorf("data package %s has no entry in dataAllowed; add it", e.from)
			continue
		}
		found := false
		for _, a := range allowed {
			if a == e.to {
				found = true
			}
		}
		if !found {
			t.Errorf("data package %s must not import %s (allowed: %v)", e.from, e.to, allowed)
		}
	}
}

// TestLabIsolated keeps the research toolbox out of production binaries: no
// package outside lab/ may import a lab package.
func TestLabIsolated(t *testing.T) {
	for e := range loadEdges(t) {
		if hasPrefixPkg(e.to, "lab") && !hasPrefixPkg(e.from, "lab") {
			t.Errorf("production package %s imports research package %s", e.from, e.to)
		}
	}
}

// executionPkgs are the live execution packages (everything under execution/ except sim and dnum).
var executionPkgs = []string{"ledger", "store", "account", "hub", "venue"}

// The live execution packages must not (transitively) depend on orm: the bar-driven
// backtest matcher lives in execution/sim, which may import both.
func TestExecutionDoesNotDependOnORM(t *testing.T) {
	args := []string{"list", "-deps"}
	for _, p := range executionPkgs {
		args = append(args, "./execution/"+p)
	}
	cmd := exec.Command("go", args...)
	cmd.Dir = "../.."
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list -deps: %v", err)
	}
	for _, dep := range strings.Fields(string(out)) {
		if hasPrefixPkg(dep, modPath+"/orm") || hasPrefixPkg(dep, modPath+"/execution/sim") {
			t.Errorf("execution depends on %s; backtest-only code belongs in execution/sim", dep)
		}
	}
}

// executionMayImport is the one-way dependency order inside execution/:
//
//	dnum <- {ledger, wireclone} <- store <- account <- {hub, venue}      sim sits beside them and may import all of them
//
// hub and venue are siblings and never import each other; nothing below sim imports it.
var executionMayImport = map[string][]string{
	"execution/dnum":      {},
	"execution/wireclone": {"execution/dnum"},
	"execution/ledger":    {"execution/dnum"},
	"execution/store":     {"execution/dnum", "execution/wireclone", "execution/ledger"},
	"execution/account":   {"execution/dnum", "execution/ledger", "execution/store"},
	"execution/hub":       {"execution/dnum", "execution/wireclone", "execution/ledger", "execution/store", "execution/account"},
	"execution/venue":     {"execution/dnum", "execution/ledger", "execution/store", "execution/account"},
	"execution/sim":       {"execution/dnum", "execution/ledger", "execution/store", "execution/account", "execution/hub", "execution/venue"},
	"execution/testkit":   {"execution/dnum", "execution/ledger", "execution/store", "execution/account", "execution/hub", "execution/venue"},
}

func TestExecutionLayering(t *testing.T) {
	for e := range loadEdges(t) {
		allowed, ok := executionMayImport[e.from]
		if !ok || !hasPrefixPkg(e.to, "execution") {
			continue
		}
		fine := false
		for _, a := range allowed {
			if e.to == a {
				fine = true
			}
		}
		if !fine {
			t.Errorf("%s imports %s; execution packages only import downward (dnum <- ledger <- store <- account <- hub|venue)", e.from, e.to)
		}
	}
	// every package directly under execution/ must be registered above
	cmd := exec.Command("go", "list", "./execution/...")
	cmd.Dir = "../.."
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	for _, p := range strings.Fields(string(out)) {
		r, _ := rel(p)
		if _, ok := executionMayImport[r]; !ok {
			t.Errorf("package %s is not registered in executionMayImport", r)
		}
	}
}

// factorMayImport is the one-way import order inside factor/ for the packages split out of the former
// factor and factor/runner packages (the rest of the tree is unconstrained except that only runner, its
// fixtures and statarb sit above the engine):
//
//	store <- core <- {inputs, portfolio, input} ; panel on inputs ; account on portfolio/research/backtest
//	runner on everything below ; strategies/statarb on runner
//
// portfolio and inputs never import each other or runner, and core imports nothing but store.
var factorMayImport = map[string][]string{
	"factor/store":              {},
	"factor/core":               {"factor/store"},
	"factor/core/coretest":      {"factor/core", "factor/store"},
	"factor/inputs":             {"factor/core", "factor/store"},
	"factor/input":              {"factor/core", "factor/store"},
	"factor/portfolio":          {"factor/core", "factor/store"},
	"factor/panel":              {"factor/core", "factor/store", "factor/inputs"},
	"factor/backtest":           {"factor/core", "factor/store", "factor/portfolio"},
	"factor/account":            {"factor/core", "factor/store", "factor/portfolio", "factor/research", "factor/backtest"},
	"factor/stat":               {},
	"factor/strategies/statarb": {"factor/core", "factor/store", "factor/portfolio", "factor/research", "factor/expr", "factor/stat", "factor/runner", "factor/inputs"},
}

func TestFactorLayering(t *testing.T) {
	for e := range loadEdges(t) {
		allowed, ok := factorMayImport[e.from]
		if !ok || !hasPrefixPkg(e.to, "factor") {
			continue
		}
		fine := false
		for _, a := range allowed {
			if e.to == a {
				fine = true
			}
		}
		if !fine {
			t.Errorf("%s imports %s; factor packages only import downward (see factorMayImport)", e.from, e.to)
		}
	}
	for e := range loadEdges(t) {
		if e.to == "factor/runner" && hasPrefixPkg(e.from, "factor") && e.from != "factor/strategies/statarb" && e.from != "factor/runner/runnertest" && e.from != "factor/runner" {
			t.Errorf("%s imports factor/runner; only statarb sits above the engine", e.from)
		}
	}
}

// pureAllowed lists the only non-standard-library imports of the pure market packages: calendar, rule and
// pricing import the standard library alone (the compiler verifies "pure"), and the packages that bridge them to
// the outside world carry the external dependencies.
//
//	calendar          trading calendars and bar grids: stdlib only (market/calendar/ohlcv builds banexg klines on top)
//	rule              the market rule engine on plain Go structures: stdlib only (market/rule/profile reads YAML for it)
//	pricing           pricing models: stdlib only
//	market/rule/profile      the YAML reader and embedded profiles of rule: rule and the YAML parser
//	market/calendar/ohlcv    kline aggregation: calendar and banexg
var pureAllowed = map[string][]string{
	"market/calendar":       {},
	"market/rule":           {},
	"market/pricing":        {},
	"market/rule/profile":   {modPath + "/market/rule", "gopkg.in/yaml.v3"},
	"market/calendar/ohlcv": {modPath + "/market/calendar", "github.com/banbox/banexg", "github.com/banbox/banexg/utils"},
}

// exgMayImport is the dependency order inside exg/: venue (capability access over banexg.Venue) is the base,
// market (Markets/MarketCtx) builds on it, and calendarsync and rulemap are leaves that import no exg package.
// venue/venuetest holds test stand-ins of banexg venues and imports none either.
var exgMayImport = map[string][]string{
	"exg/venue":           {},
	"exg/venue/venuetest": {},
	"exg/market":          {"exg/venue"},
	"exg/calendarsync":    {},
	"exg/rulemap":         {},
}

func TestExgLayering(t *testing.T) {
	for e := range loadEdges(t) {
		allowed, ok := exgMayImport[e.from]
		if !ok || !hasPrefixPkg(e.to, "exg") {
			continue
		}
		if !slices.Contains(allowed, e.to) {
			t.Errorf("%s imports %s; exg packages only import venue <- market, calendarsync and rulemap are leaves", e.from, e.to)
		}
	}
	cmd := exec.Command("go", "list", "./exg/...")
	cmd.Dir = "../.."
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	for _, p := range strings.Fields(string(out)) {
		r, _ := rel(p)
		if _, ok := exgMayImport[r]; !ok {
			t.Errorf("package %s is not registered in exgMayImport", r)
		}
	}
}

func TestPurePackagesImportStdlibOnly(t *testing.T) {
	cmd := exec.Command("go", "list", "-e", "-json=ImportPath,Imports", "./market/calendar/...", "./market/rule/...", "./market/pricing/...")
	cmd.Dir = "../.."
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	dec := json.NewDecoder(strings.NewReader(string(out)))
	seen := map[string]bool{}
	for {
		var p listedPkg
		if err := dec.Decode(&p); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		pkg, _ := rel(p.ImportPath)
		allowed, ok := pureAllowed[pkg]
		if !ok {
			t.Errorf("package %s has no entry in pureAllowed; list what it may import", pkg)
			continue
		}
		seen[pkg] = true
		for _, imp := range p.Imports {
			if first, _, _ := strings.Cut(imp, "/"); !strings.Contains(first, ".") {
				continue // standard library
			}
			if !slices.Contains(allowed, imp) {
				t.Errorf("%s imports %s; only the standard library%s is allowed", pkg, imp, allowedHint(allowed))
			}
		}
	}
	for pkg := range pureAllowed {
		if !seen[pkg] {
			t.Errorf("pureAllowed lists %s, which no longer exists", pkg)
		}
	}
}

func allowedHint(allowed []string) string {
	if len(allowed) == 0 {
		return ""
	}
	return " and " + strings.Join(allowed, ", ")
}

// bizForbiddenExecution are the execution packages the business layer (biz/**) must not import: the persistence
// types (store), the Hub transport and the venue adapters are reached through the capability interfaces and the
// record vocabulary of execution/account (ports.go, records.go, settle_host.go). The composition roots (runtime,
// entry) wire the concrete types.
var bizForbiddenExecution = []string{"execution/store", "execution/hub", "execution/venue"}

func TestBizDoesNotImportExecutionInternals(t *testing.T) {
	for e := range loadEdges(t) {
		if !hasPrefixPkg(e.from, "biz") {
			continue
		}
		for _, banned := range bizForbiddenExecution {
			if hasPrefixPkg(e.to, banned) {
				t.Errorf("%s imports %s; biz depends on the capability interfaces of execution/account only", e.from, e.to)
			}
		}
	}
}

// executionInternalsAllowed are the roots that may import the concrete execution packages (store, hub, venue):
// the composition roots wire them, execution/** is the domain itself. Everything else (biz, factor, audit, web,
// opt, research, ...) uses the capability interfaces and record vocabulary of execution/account, and a test that
// needs a real stack as a fixture builds it through execution/testkit. The rule covers test files too.
var executionInternalsAllowed = []string{"runtime", "entry", "cmd", "execution"}

func TestExecutionInternalsOnlyImportedByRootsAndDomain(t *testing.T) {
	cmd := exec.Command("go", "list", "-e", "-json=ImportPath,Imports,TestImports,XTestImports", "./...")
	cmd.Dir = "../.."
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	dec := json.NewDecoder(strings.NewReader(string(out)))
	for {
		var p listedPkg
		if err := dec.Decode(&p); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		from, ok := rel(p.ImportPath)
		if !ok {
			continue
		}
		allowed := false
		for _, root := range executionInternalsAllowed {
			if hasPrefixPkg(from, root) {
				allowed = true
			}
		}
		check := func(imports []string, test bool) {
			for _, imp := range imports {
				to, ok := rel(imp)
				if !ok {
					continue
				}
				if !allowed {
					for _, banned := range bizForbiddenExecution {
						if hasPrefixPkg(to, banned) {
							t.Errorf("%s imports %s (test=%v); only runtime, entry, cmd and execution/** may import execution/store|hub|venue, use execution/account (or execution/testkit in tests)", from, to, test)
						}
					}
				}
				if to == "execution/testkit" && !test && !hasPrefixPkg(from, "execution") {
					t.Errorf("%s imports execution/testkit from non-test code", from)
				}
			}
		}
		check(p.Imports, false)
		check(p.TestImports, true)
		check(p.XTestImports, true)
	}
}
