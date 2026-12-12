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
//	L0 foundation  L1 market facts  L2 data base  L3 data/execution
//	L4 factor      L5 trading biz   L6 runtime    L7 entry/web
var layerOf = map[string]int{
	"": 7, "cmd": 7, "entry": 7, "web": 7, "research": 7, "packaging": 7, "scripts": 7,
	"runtime": 6,
	"biz":     5, "goods": 5, "live": 5, "opt": 5, "rpc": 5, "runtimeplan": 5,
	"script": 5, "strat": 5,
	"factor": 4,
	"data":   3, "execution": 3,
	"derive": 2, "orm": 2, "execution/dnum": 2,
	"calendar": 1, "exg": 1, "pricing": 1, "rule": 1,
	"audit": 0, "btime": 0, "com": 0, "config": 0, "core": 0, "internal": 0,
	"kb": 0, "llm": 0, "utils": 0,
}

// sidewaysForbidden lists same-layer edges that must not exist (plan §4).
var sidewaysForbidden = map[edge]bool{
	{"config", "llm"}:           true, // config types must not depend on the LLM package
	{"biz", "rpc"}:              true, // business layer goes through a notify port
	{"script/hosts", "opt"}:     true,
	{"script/hosts", "web"}:     true, // prefix: script/hosts must not import web/*
	{"data", "strat"}:           true,
	{"execution", "strat"}:      true,
	{"factor/runner", "script"}: true,
}

type edge struct{ from, to string }

// allowedViolations are known violating edges (UP or forbidden sideways).
// Every entry must still exist; delete the entry once the edge is fixed.
var allowedViolations = map[edge]string{
	{"audit", "execution"}:       "audit is business-level auditing but sits in L0; to move above execution",
	{"audit", "factor"}:          "same as audit -> execution",
	{"audit", "orm"}:             "same as audit -> execution",
	{"com", "orm"}:               "price state (com/price_state.go) depends on orm types; to move into market/series",
	{"config", "rule"}:           "market rule validation (config/market_rules.go, markets.go) references rule; to go through an upper-layer port",
	{"utils", "calendar"}:        "tf_utils.go depends on calendar; to move the timeframe helpers up",
	{"data", "strat"}:            "DataSub/DataSubKey/FinDemand/DataEvent live in strat; to move to a series contract package with a JobSink port",
	{"kb", "script"}:             "kb embeds the script API list; script should register entries into kb",
	{"factor/runner", "script"}:  "runner calls script hooks; to be injected via a port",
	{"live", "web"}:              "live starts the web server; entry should start it",
	{"script/hosts", "web/base"}: "QuerySeries lives in web/base; to move to data",
	{"script/hosts", "opt"}:      "pairpicker uses opt; to be injected",
	{"biz", "rpc"}:               "biz notifies via rpc package-level hooks; to become a notify.Notifier port",
}

type listedPkg struct {
	ImportPath string
	Imports    []string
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

// The live execution package must not (transitively) depend on orm: the bar-driven
// backtest matcher lives in execution/sim, which may import both.
func TestExecutionDoesNotDependOnORM(t *testing.T) {
	cmd := exec.Command("go", "list", "-deps", "./execution")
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
