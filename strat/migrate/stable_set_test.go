package migrate

import (
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"
)

// corpusOutsideCeiling is the number of distinct symbols outside the stable set that the migrated corpus still
// references. Each of them is a site the migrator reports (a manual site) or an engine-side API the author must
// replace; the number only goes down.
const corpusOutsideCeiling = 15

// TestCorpusStaysInStableSet migrates the corpus and lists every symbol of the output that a host checking
// imports by symbol (`banbot tool sdk-imports --json`) rejects, by frequency. A file whose output still names
// such a symbol must carry a report entry (manual site or review note), so the author is told.
func TestCorpusStaysInStableSet(t *testing.T) {
	files := loadCorpus(t)
	count := map[string]int{}
	inFiles := map[string]int{}
	var silent []string
	for _, f := range files {
		out, res, err := MigrateSource(f.Name, f.Src)
		if err != nil {
			continue // unparsable input: reported as Failed
		}
		refs, err := OutsideStableSet(f.Name, out)
		if err != nil {
			t.Errorf("%s: migrated output does not parse: %v", f.Name, err)
			continue
		}
		var syms []string
		for _, ref := range refs {
			syms = append(syms, ref.Symbol)
		}
		seen := map[string]bool{}
		for _, s := range syms {
			count[s]++
			if !seen[s] {
				seen[s] = true
				inFiles[s]++
			}
		}
		if len(syms) > 0 && len(res.Skipped)+len(res.Review) == 0 {
			silent = append(silent, f.Name+": "+strings.Join(slices.Sorted(func(yield func(string) bool) {
				for s := range seen {
					if !yield(s) {
						return
					}
				}
			}), ", "))
		}
	}
	var keys []string
	for k := range count {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		return count[a] > count[b] || count[a] == count[b] && a < b
	})
	var rep strings.Builder
	fmt.Fprintf(&rep, "%d symbols outside the stable set in the migrated corpus (uses / files)\n", len(keys))
	for _, k := range keys {
		fmt.Fprintf(&rep, "  %4d %3d  %s\n", count[k], inFiles[k], k)
	}
	t.Log("\n" + rep.String())
	if os.Getenv("CORPUS_FILES") == "1" {
		t.Log("silent:\n" + strings.Join(silent, "\n"))
	}
	if len(keys) > corpusOutsideCeiling {
		t.Errorf("%d symbols outside the stable set in the migrated corpus, the ceiling is %d", len(keys), corpusOutsideCeiling)
	}
}

// A direction constant wrapped in a numeric conversion is the side itself; a name that stays outside the stable
// set is reported per occurrence on every run (the report of a second run is the same).
func TestOutsideStableSetIsReportedPerOccurrence(t *testing.T) {
	src := `package p

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
)

func f(s *strat.StratJob) {
	if s.GetOrderNum(float64(core.OdDirtShort)) == 0 {
		s.OpenOrder(&strat.EnterReq{Tag: "a", OrderType: core.OrderTypeLimit, Limit: 1})
	}
	base, _, _, _ := core.SplitSymbol("BTC/USDT")
	_ = base
	_ = core.DefaultDateFmt
	_, _, _ = biz.ProcessJobOrders(s)
}
`
	out, res, err := MigrateSource("x.go", []byte(src))
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	for _, want := range []string{"s.Orders().Count(strat.Short)", "strat.OrderType(core.OrderTypeLimit)", "core.SplitSymbol(", "orders.ProcessJobOrders(s)"} {
		if !strings.Contains(text, want) {
			t.Errorf("migrated source lacks %q:\n%s", want, text)
		}
	}
	var got []string
	for _, it := range res.Skipped {
		if it.Rule == RuleOutsideSet {
			got = append(got, fmt.Sprintf("%d %s", it.Line, it.Reason))
		}
	}
	if len(got) != 2 || !strings.Contains(got[0], "core.DefaultDateFmt") || !strings.Contains(got[1], "orders.ProcessJobOrders") {
		t.Fatalf("outside-set items: %q", got)
	}
	for _, it := range res.Review {
		if strings.Contains(it.Reason, "strat.Side(") {
			t.Errorf("a constant direction needs no review note: %+v", it)
		}
	}
	again, res2, err := MigrateSource("x.go", out)
	if err != nil || res2.Changed || string(again) != text {
		t.Fatalf("second run changed the file: %v", err)
	}
	var got2 []string
	for _, it := range res2.Skipped {
		if it.Rule == RuleOutsideSet {
			got2 = append(got2, fmt.Sprintf("%d %s", it.Line, it.Reason))
		}
	}
	if !slices.Equal(got, got2) {
		t.Errorf("second run reports %q, first %q", got2, got)
	}
}

// The four names the integrator asked about: the two that exist are in the stable set, the two that are gone are
// manual sites with a hint that stays inside the set.
func TestIntegratorSymbolDecisions(t *testing.T) {
	for _, name := range []string{"OdDirtShort", "OdDirtLong", "OdDirtBoth", "SplitSymbol", "OrderTypeMarket", "AmtDust"} {
		if !StableName(corePath, name) {
			t.Errorf("core.%s is not in the stable set", name)
		}
	}
	for _, sym := range []string{"NewPrinter", "Printer"} {
		if StableName("gonum.org/v1/gonum/optimize", sym) {
			t.Errorf("optimize.%s is in the stable set: it holds a write handle", sym)
		}
	}
	if !StableName("gonum.org/v1/gonum/optimize", "Minimize") {
		t.Error("optimize.Minimize left the stable set")
	}
	src := `package p

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

func g(cost float64) bool { return cost < core.MinStakeAmount }

func f(s *strat.StratJob, cost float64) {
	if cost < core.MinStakeAmount {
		return
	}
}

func h() {
	if _, err := orm.GetExSymbolCur("BTC/USDT"); err != nil {
		return
	}
}
`
	out, res, err := MigrateSource("x.go", []byte(src))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "cost < s.Facts().Rules().MinNotional") || !strings.Contains(string(out), "return cost < core.MinStakeAmount") {
		t.Errorf("core.MinStakeAmount is rewritten inside the function with a job only:\n%s", out)
	}
	if len(res.Skipped) != 2 {
		t.Fatalf("skipped: %+v", res.Skipped)
	}
	for i, want := range []string{"s.Facts().Rules().MinNotional", "s.Feeds().Ref(symbol, tf, warmup)"} {
		if it := res.Skipped[i]; it.Rule != RuleManualSite || !strings.Contains(it.Reason, want) {
			t.Errorf("item %d: %+v, want a manual site naming %s", i, it, want)
		}
	}
}
