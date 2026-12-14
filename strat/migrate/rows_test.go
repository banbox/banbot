package migrate

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

type tableRow struct {
	section  string
	old, new string
	line     int
}

func (r tableRow) kind() string {
	switch {
	case strings.HasPrefix(r.new, "manual:"):
		return "manual"
	case strings.HasPrefix(r.new, "info:"):
		return "info"
	}
	return "mechanical"
}

// readRows parses the two-column `| Old | New |` tables of a migration guide; the end-to-end table (header
// `| v0.9.6 | Current |`) is a summary of the others and is skipped.
func readRows(t *testing.T, path string) []tableRow {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var rows []tableRow
	section, inOld := "", false
	for i, line := range strings.Split(string(raw), "\n") {
		switch {
		case strings.HasPrefix(line, "#"):
			section, inOld = line, false
		case strings.HasPrefix(line, "| Old | New |"), strings.HasPrefix(line, "| 旧 | 新 |"):
			inOld = true
		case strings.HasPrefix(line, "| v0.9.6 |"):
			inOld = false
		case strings.HasPrefix(line, "| ---"):
		case inOld && strings.HasPrefix(line, "| "):
			cells := strings.SplitN(strings.TrimSuffix(strings.TrimPrefix(line, "| "), " |"), " | ", 2)
			if len(cells) != 2 {
				t.Fatalf("%s:%d: a row must have exactly two columns", path, i+1)
			}
			rows = append(rows, tableRow{section, strings.TrimSpace(cells[0]), strings.TrimSpace(cells[1]), i + 1})
		case !strings.HasPrefix(line, "|"):
			inOld = false
		}
	}
	return rows
}

const enGuide = "../../bandoc/en-US/guide/strat_api_migration.md"
const zhGuide = "../../bandoc/zh-CN/guide/strat_api_migration.md"

func isFieldSection(section string) bool {
	return strings.Contains(section, "3.2") || strings.Contains(section, "3.3")
}

var fieldRow = regexp.MustCompile("^`[A-Z][A-Za-z]*: ")

// Every row of the tables has a rule: either an entry of RowRules, or (3.2/3.3 field rows) it is run through the
// migrator in TestFieldRowsMigrate.
func TestEveryTableRowHasARule(t *testing.T) {
	rows := readRows(t, enGuide)
	if len(rows) < 100 {
		t.Fatalf("parsed only %d rows: the table format changed", len(rows))
	}
	known := map[string]bool{}
	for _, r := range Rules() {
		known[r.ID] = true
	}
	used := map[string]bool{}
	for _, row := range rows {
		if isFieldSection(row.section) && fieldRow.MatchString(row.old) && row.kind() == "mechanical" {
			continue
		}
		var rule string
		for prefix, id := range RowRules {
			if strings.HasPrefix(row.old, prefix) {
				rule, used[prefix] = id, true
				break
			}
		}
		switch {
		case rule == "":
			t.Errorf("%s:%d has no rule: %s", enGuide, row.line, row.old)
		case !known[rule]:
			t.Errorf("row %q maps to unknown rule %s", row.old, rule)
		case row.kind() == "mechanical" && rule == RuleManualSite:
			t.Errorf("row %q is mechanical but only reported as manual", row.old)
		case row.kind() != "mechanical" && rule != RuleManualSite:
			// a manual row may be implemented for the detectable shapes and reported otherwise
			if row.kind() == "manual" && rule == RuleSide || rule == RuleWsSubs || rule == RuleOnPairInfos {
				continue
			}
		}
	}
	for prefix := range RowRules {
		if !used[prefix] {
			t.Errorf("RowRules entry %q matches no row of the guide", prefix)
		}
	}
}

// The Chinese guide keeps the same rows, in the same order, with the same manual/info/mechanical kind.
func TestGuideLanguagesAgree(t *testing.T) {
	en, zh := readRows(t, enGuide), readRows(t, zhGuide)
	if len(en) != len(zh) {
		t.Fatalf("en has %d rows, zh %d", len(en), len(zh))
	}
	for i := range en {
		if en[i].kind() != zh[i].kind() {
			t.Errorf("row %d (%s): en is %s, zh is %s", i, en[i].old, en[i].kind(), zh[i].kind())
		}
	}
}

// Each `Field: x` row of tables 3.2 and 3.3 is run through the migrator: the New column's option must be what
// the migrator writes.
func TestFieldRowsMigrate(t *testing.T) {
	n := 0
	for _, row := range readRows(t, enGuide) {
		if !isFieldSection(row.section) || !fieldRow.MatchString(row.old) || row.kind() != "mechanical" {
			continue
		}
		fields := strings.Trim(row.old, "`")
		if strings.Contains(fields, "...") || strings.Contains(fields, " / ") || strings.Contains(fields, "OdDirt") {
			continue // variadic or multi-form rows are covered by the sample tests
		}
		call, lit := "Open", "EnterReq"
		if strings.Contains(row.section, "3.3") {
			call, lit = "Close", "ExitReq"
		}
		src := "package p\nimport \"github.com/banbox/banbot/strat\"\nfunc f(s *strat.StratJob) { s.Orders()." + call +
			"(&strat." + lit + "{" + fields + "}) }\n"
		out, res, err := MigrateSource("row.go", []byte(src))
		if err != nil || !res.Changed || len(res.Skipped) > 0 {
			t.Errorf("row %q: err %v result %+v\n%s", row.old, err, res, out)
			continue
		}
		n++
		if want := regexp.MustCompile("^`(strat\\.[A-Za-z]+\\([^`]*\\))`").FindStringSubmatch(row.new); want != nil {
			if !strings.Contains(string(out), want[1]) {
				t.Errorf("row %q: migrator wrote\n%s\nwant it to contain %s", row.old, out, want[1])
			}
		}
	}
	if n < 40 {
		t.Fatalf("only %d field rows were exercised", n)
	}
}

// Migrating the end-to-end table's v0.9.6 column gives its Current column for the order calls.
func TestEndToEndOrderRows(t *testing.T) {
	src := `package p
import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
)
func f(s *strat.StratJob, d float64) {
	s.OpenOrder(&strat.EnterReq{Tag: "x", CostRate: 1.5, StopLossVal: d})
	s.OpenOrder(&strat.EnterReq{Tag: "x", Short: true})
	s.CloseOrders(&strat.ExitReq{Tag: "y", Dirt: core.OdDirtLong})
	_ = s.GetOrders(1)
	_ = s.AccountEquity()
	_ = s.RefKlineSub("BTC/USDT", "1h")
	_ = len(s.LongOrders) == 0
	if s.IsWarmUp {
	}
}
`
	out, res, err := MigrateSource("e2e.go", []byte(src))
	if err != nil || len(res.Skipped) > 0 {
		t.Fatalf("%v %+v", err, res)
	}
	for _, want := range []string{
		`s.Enter(strat.Long, strat.Tag("x"), strat.Cost(1.5), strat.StopLossDist(d), strat.Quiet())`,
		`s.Enter(strat.Short, strat.Tag("x"), strat.Quiet())`,
		`s.Exit(strat.Tag("y"), strat.OnSide(strat.Long), strat.Quiet())`,
		`s.Orders().List(strat.Long)`, `s.Wallet().Equity()`, `s.Feeds().Ref("BTC/USDT", "1h")`,
		`s.Orders().Count(strat.Long) == 0`, `s.IsWarmUp()`,
	} {
		if !strings.Contains(string(out), want) {
			t.Errorf("output lacks %s:\n%s", want, out)
		}
	}
	if strings.Contains(string(out), `"github.com/banbox/banbot/core"`) {
		t.Errorf("unused core import kept:\n%s", out)
	}
}

// A member read off an indexed job slice is rewritten like the plain form: `jobs[0].IsWarmUp` used to be left
// as it was, unreported, and the migrated file did not compile.
func TestIndexedJobMembersAreMigrated(t *testing.T) {
	src := `package x

import "github.com/banbox/banbot/strat"

func f(jobs []*strat.StratJob, grid [][]*strat.StratJob, other []int) {
	list := make([]*strat.StratJob, 0, 4)
	lit := []*strat.StratJob{}
	var declared []*strat.StratJob
	_ = jobs[0].IsWarmUp
	_ = list[1].IsWarmUp
	_ = lit[0].OrderNum
	_ = declared[2].LongOrders
	_ = grid[0][1].IsWarmUp
	_ = (jobs[0]).IsWarmUp
	_ = other[0].IsWarmUp
}
`
	out, res, err := MigrateSource("indexed.go", []byte(src))
	if err != nil || len(res.Skipped) > 0 {
		t.Fatalf("%v %+v", err, res)
	}
	for _, want := range []string{
		"_ = jobs[0].IsWarmUp()", "_ = list[1].IsWarmUp()", "_ = lit[0].Orders().Count(strat.Both)",
		"_ = declared[2].Orders().List(strat.Long)", "_ = grid[0][1].IsWarmUp()", "_ = (jobs[0]).IsWarmUp()",
	} {
		if !strings.Contains(string(out), want) {
			t.Errorf("output lacks %s:\n%s", want, out)
		}
	}
	if !strings.Contains(string(out), "_ = other[0].IsWarmUp\n") {
		t.Errorf("a slice that is not of jobs must stay as it is:\n%s", out)
	}
}
