package migrate

import (
	"sort"
	"strings"
	"testing"
)

// The name tables of factor_names.go list exactly the exported symbols of the packages they point to.
func TestFactorNameTablesMatchPackages(t *testing.T) {
	for _, c := range []struct {
		dir   string
		names map[string]bool
	}{
		{"factor/core", factorCoreNames},
		{"factor/stat", factorStatNames},
		{"factor/strategies/statarb", statarbNames},
	} {
		info := loadPkg(t, c.dir)
		var missing, stale []string
		for n := range c.names {
			if !info.top[n] {
				stale = append(stale, n)
			}
		}
		if c.dir != "factor/strategies/statarb" { // statarb only lists the builders that moved from runner
			for n := range info.top {
				if n != "" && n[0] >= 'A' && n[0] <= 'Z' && !c.names[n] {
					missing = append(missing, n)
				}
			}
		}
		sort.Strings(missing)
		sort.Strings(stale)
		if len(missing) > 0 || len(stale) > 0 {
			t.Errorf("%s: names not in the table: %s; table names not in the package: %s", c.dir, strings.Join(missing, " "), strings.Join(stale, " "))
		}
	}
}

// Real shapes of the v0.9 factor strategies (pairs builder, cross-sectional factor).
func TestFactorPackageMoves(t *testing.T) {
	out, res := migrateOnce(t, `package main

import (
	"github.com/banbox/banbot/factor"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/factor/statistics"
)

func init() {
	_ = runner.RegisterPairs("demo", func(p *runner.Params) (runner.PairsSpec, error) {
		return runner.PairsSpec{
			Pairs: []runner.Pair{{Y: "A", X: "B"}},
			Band:  statistics.BandConfig{},
			ExtraFeatures: func(c runner.FactorContext) map[string]*factor.Node {
				return map[string]*factor.Node{"m": factor.SMA(nil, 3)}
			},
			EntryFilter: func(ctx runner.PairFilterContext) bool { return true },
		}, nil
	})
	_ = runner.RegisterFactor("f", nil)
}
`)
	wantAll(t, string(out),
		`fcore "github.com/banbox/banbot/factor/core"`, `fstat "github.com/banbox/banbot/factor/stat"`,
		`fstatarb "github.com/banbox/banbot/factor/strategies/statarb"`, `fstatarb.RegisterPairs(runner.Default(), "demo"`,
		"fstatarb.PairsSpec{", "[]fstatarb.Pair{", "fstat.BandConfig{", "*fcore.Node", "fcore.SMA(nil, 3)",
		"fstatarb.PairFilterContext", "runner.RegisterFactor(", "runner.Params", "runner.FactorContext")
	if strings.Contains(string(out), `"github.com/banbox/banbot/factor"`) || strings.Contains(string(out), "factor/statistics") {
		t.Errorf("the old imports must go:\n%s", out)
	}
	if len(res.Skipped) != 0 {
		t.Errorf("skipped: %+v", res.Skipped)
	}
}
