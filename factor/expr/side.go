package expr

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	fcore "github.com/banbox/banbot/factor/core"
	ormFin "github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/pkg/exprlang"
)

// Fundamentals, group membership and staleness in the expression language.
//
//	fin_income.net_income              figure of the latest published report (default view of the statement)
//	fin_income.ttm.revenue             the same through a named view: report, annual, quarter, ttm, daily
//	fin_valuation.pe_ttm               daily valuation snapshot
//	fin_income.period_end / .pub_ms / .age_ms   the report itself: period end, publication time, age at the grid
//	fin.prev(x) fin.yoy(x) fin.growth(x) fin.yoy_growth(x)   derived views of a fundamentals leaf x
//	fin.asof(x, "120d")                the plain leaf with a staleness limit; every fin.* function takes the
//	                                   limit as an optional last argument ("90d", "36h", "30m", "45s", "2w" or ms)
//	fin.field("fin_income.ttm", "any key")      a figure whose name is not an identifier
//
//	member("index:000300.SH") in_index("000300.SH") has_flag("risk_warning")   1/0 as of the grid time
//	                                   member takes the canonical group id "<kind>:<id>"; in_index and has_flag take
//	                                   the bare code or the same canonical id ("index:000300.SH", "flag:risk_warning")
//	group.demean(x, sector("SW2021")) group.zscore(..) group.rank(..) group.pct_rank(..)
//	stale(alias)                       1 when the as-of binding carries an observation older than one decision bar
//	fresh(x, alias)                    x, invalid (stale) while stale(alias) is set

// reservedSideAlias reports binding aliases that would shadow the fundamentals namespace.
func reservedSideAlias(name string) bool {
	if name == "fin" {
		return true
	}
	_, isTable := ormFin.FinStatementOfTable(name)
	return isTable
}

type finLeaf struct {
	statement, period, field string
}

// finReference resolves a dotted name whose first part is a fundamentals table.
func finReference(parts []string) (finLeaf, bool, string) {
	statement, isTable := ormFin.FinStatementOfTable(parts[0])
	if !isTable {
		return finLeaf{}, false, ""
	}
	switch len(parts) {
	case 2:
		return finLeaf{statement: statement, field: parts[1]}, true, ""
	case 3:
		if _, period, ok := ormFin.ParseFinSource(parts[0] + "." + parts[1]); ok {
			return finLeaf{statement: statement, period: period, field: parts[2]}, true, ""
		}
		return finLeaf{}, true, "statement " + parts[0] + " has no view \"" + parts[1] + "\""
	}
	return finLeaf{}, true, "expected " + parts[0] + ".field or " + parts[0] + ".view.field"
}

func (c *compiler) finNode(path string, e *exprlang.Node, leaf finLeaf, view string, maxAge int64) (*fcore.Node, error) {
	if c.tfOverride != "" {
		return nil, c.error(path, e, "fundamentals are sampled on the decision grid and cannot be used inside mtf.asof")
	}
	field := leaf.field
	if view != "" {
		field += "@" + view
	}
	if _, err := ormFin.ParseFinFieldRef(field); err != nil || strings.Contains(leaf.field, "@") {
		return nil, c.error(path, e, "invalid fundamentals field %q", leaf.field)
	}
	return fcore.Fin(leaf.statement, leaf.period, field, c.currentTF(), maxAge), nil
}

// finArgument resolves the fundamentals leaf a fin.* function is applied to.
func (c *compiler) finArgument(path string, e *exprlang.Node) (finLeaf, error) {
	if e != nil && e.Kind == exprlang.Ref {
		if _, shadowed := c.spec.Bindings[strings.Split(e.Name, ".")[0]]; !shadowed {
			leaf, isFin, problem := finReference(strings.Split(e.Name, "."))
			if isFin && problem == "" {
				return leaf, nil
			}
			if isFin {
				return leaf, c.error(path, e, "%s", problem)
			}
		}
	}
	if e != nil && e.Kind == exprlang.Call && e.Name == "fin.field" && (len(e.Args) == 2) && e.Args[0].Kind == exprlang.Str && e.Args[1].Kind == exprlang.Str {
		statement, period, ok := ormFin.ParseFinSource(strings.TrimSpace(e.Args[0].Name))
		if !ok {
			return finLeaf{}, c.error(path, e.Args[0], "unknown fundamentals view %q", e.Args[0].Name)
		}
		if e.Args[1].Name == "" {
			return finLeaf{}, c.error(path, e.Args[1], "field name must not be empty")
		}
		return finLeaf{statement: statement, period: period, field: e.Args[1].Name}, nil
	}
	return finLeaf{}, c.error(path, e, "expected a fundamentals leaf such as fin_income.net_income or fin.field(\"fin_income.ttm\", \"name\")")
}

// duration reads a staleness limit: a string with a unit or a number of milliseconds.
func (c *compiler) duration(path string, e *exprlang.Node) (int64, error) {
	if e.Kind != exprlang.Str {
		v, err := c.number(path, e)
		if err != nil {
			return 0, err
		}
		if v <= 0 || v != math.Trunc(v) || v > float64(math.MaxInt64/2) {
			return 0, c.error(path, e, "staleness limit must be a positive integer of milliseconds")
		}
		return int64(v), nil
	}
	text := strings.TrimSpace(e.Name)
	units := []struct {
		suffix string
		ms     int64
	}{{"ms", 1}, {"w", 7 * 86_400_000}, {"d", 86_400_000}, {"h", 3_600_000}, {"m", 60_000}, {"s", 1000}}
	for _, unit := range units {
		if !strings.HasSuffix(text, unit.suffix) {
			continue
		}
		count, err := strconv.ParseInt(strings.TrimSuffix(text, unit.suffix), 10, 64)
		if err != nil || count <= 0 || count > math.MaxInt64/2/unit.ms {
			break
		}
		return count * unit.ms, nil
	}
	return 0, c.error(path, e, "invalid duration %q: want a positive integer with unit ms, s, m, h, d or w", e.Name)
}

func (c *compiler) stringArg(path string, e *exprlang.Node, what string) (string, error) {
	if e.Kind != exprlang.Str || strings.TrimSpace(e.Name) == "" {
		return "", c.error(path, e, "%s must be a non-empty string literal", what)
	}
	return strings.TrimSpace(e.Name), nil
}

// staleFlag builds the staleness flag of a binding.
func (c *compiler) staleFlag(path string, e *exprlang.Node) (*fcore.Node, error) {
	alias := ""
	if e.Kind == exprlang.Ref && !e.Quoted || e.Kind == exprlang.Str {
		alias = e.Name
	}
	b, ok := c.spec.Bindings[alias]
	if !ok {
		return nil, c.error(path, e, "expected a binding alias, got %q", e.Name)
	}
	if c.tfOverride != "" {
		return nil, c.error(path, e, "staleness is sampled on the decision grid and cannot be used inside mtf.asof")
	}
	if b.Sampling == "asof" || b.Sampling == "asof-latest" {
		return fcore.StaleFlag(b.Source, b.TimeFrame, c.currentTF(), b.MaxAgeMS), nil
	}
	return fcore.StaleFlag(b.Source, b.TimeFrame, c.currentTF(), 0), nil
}

func (c *compiler) sideCall(path string, e *exprlang.Node) (*fcore.Node, bool, error) {
	switch e.Name {
	case "fin.prev", "fin.yoy", "fin.growth", "fin.yoy_growth", "fin.asof":
		n, err := c.finViewCall(path, e)
		return n, true, err
	case "fin.field":
		n, err := c.finFieldCall(path, e)
		return n, true, err
	case "member", "in_index", "has_flag":
		n, err := c.membershipCall(path, e)
		return n, true, err
	case "stale":
		if len(e.Args) != 1 {
			return nil, true, c.error(path, e, "stale expects a binding alias")
		}
		n, err := c.staleFlag(path, e.Args[0])
		return n, true, err
	case "fresh":
		n, err := c.freshCall(path, e)
		return n, true, err
	case "group.demean", "group.zscore", "group.rank", "group.pct_rank":
		return c.groupCall(path, e)
	}
	return nil, false, nil
}

func (c *compiler) finViewCall(path string, e *exprlang.Node) (*fcore.Node, error) {
	if len(e.Args) != 1 && len(e.Args) != 2 {
		return nil, c.error(path, e, "%s expects a fundamentals leaf and an optional staleness limit, got %d arguments", e.Name, len(e.Args))
	}
	leaf, err := c.finArgument(path, e.Args[0])
	if err != nil {
		return nil, err
	}
	var maxAge int64
	if len(e.Args) == 2 {
		if maxAge, err = c.duration(path, e.Args[1]); err != nil {
			return nil, err
		}
	} else if e.Name == "fin.asof" {
		return nil, c.error(path, e, "fin.asof expects a staleness limit such as \"120d\"")
	}
	view := strings.TrimPrefix(e.Name, "fin.")
	if view == "asof" {
		view = ""
	}
	return c.finNode(path, e, leaf, view, maxAge)
}

func (c *compiler) finFieldCall(path string, e *exprlang.Node) (*fcore.Node, error) {
	if len(e.Args) != 2 && len(e.Args) != 3 {
		return nil, c.error(path, e, "fin.field expects (view, field) and an optional staleness limit")
	}
	head := *e
	head.Args = e.Args[:2]
	leaf, err := c.finArgument(path, &head)
	if err != nil {
		return nil, err
	}
	var maxAge int64
	if len(e.Args) == 3 {
		if maxAge, err = c.duration(path, e.Args[2]); err != nil {
			return nil, err
		}
	}
	return c.finNode(path, e, leaf, "", maxAge)
}

func (c *compiler) membershipCall(path string, e *exprlang.Node) (*fcore.Node, error) {
	if len(e.Args) != 1 {
		return nil, c.error(path, e, "%s expects 1 string argument, got %d", e.Name, len(e.Args))
	}
	name, err := c.stringArg(path, e.Args[0], e.Name+" argument")
	if err != nil {
		return nil, err
	}
	if c.tfOverride != "" {
		return nil, c.error(path, e, "membership is sampled on the decision grid and cannot be used inside mtf.asof")
	}
	switch e.Name {
	case "in_index":
		code, err := groupArg(refdata.GroupKindIndex, name)
		if err != nil {
			return nil, c.error(path, e.Args[0], "in_index: %v", err)
		}
		return fcore.IndexMember(code, c.currentTF()), nil
	case "has_flag":
		code, err := groupArg(refdata.GroupKindFlag, name)
		if err != nil {
			return nil, c.error(path, e.Args[0], "has_flag: %v", err)
		}
		return fcore.FlagMember(code, c.currentTF()), nil
	}
	if err := membershipGroupArg(name); err != nil {
		return nil, c.error(path, e.Args[0], "member: %v", err)
	}
	return fcore.Member(name, c.currentTF()), nil
}

func (c *compiler) freshCall(path string, e *exprlang.Node) (*fcore.Node, error) {
	if len(e.Args) != 2 {
		return nil, c.error(path, e, "fresh expects (x, alias), got %d arguments", len(e.Args))
	}
	x, err := c.lower(path, e.Args[0])
	if err != nil {
		return nil, err
	}
	flag, err := c.staleFlag(path, e.Args[1])
	if err != nil {
		return nil, err
	}
	return fcore.Fresh(x, flag), nil
}

func (c *compiler) groupCall(path string, e *exprlang.Node) (*fcore.Node, bool, error) {
	ranked := e.Name == "group.rank" || e.Name == "group.pct_rank"
	if len(e.Args) != 2 {
		if ranked {
			return nil, true, c.error(path, e, "%s expects (x, sector) or (x, sector(\"scheme\"))", e.Name)
		}
		return nil, false, nil
	}
	arg := e.Args[1]
	scheme, builtIn := "", (arg.Kind == exprlang.Ref || arg.Kind == exprlang.Str) && arg.Name == "sector"
	if arg.Kind == exprlang.Call && arg.Name == "sector" {
		if len(arg.Args) != 1 {
			return nil, true, c.error(path, arg, "sector expects one classification scheme name")
		}
		var err error
		if scheme, err = c.stringArg(path, arg.Args[0], "sector scheme"); err != nil {
			return nil, true, err
		}
	} else if !ranked || !builtIn {
		if ranked {
			return nil, true, c.error(path, arg, "%s expects sector or sector(\"scheme\") as its group", e.Name)
		}
		return nil, false, nil // built-in sector forms are lowered by sectorOrQuantileCall
	}
	if c.tfOverride != "" && scheme != "" {
		return nil, true, c.error(path, e, "membership sectors are sampled on the decision grid and cannot be used inside mtf.asof")
	}
	x, err := c.lower(path, e.Args[0])
	if err != nil {
		return nil, true, err
	}
	switch e.Name {
	case "group.demean":
		return fcore.SectorDemeanBy(x, scheme), true, nil
	case "group.zscore":
		return fcore.SectorZScoreBy(x, scheme), true, nil
	case "group.rank":
		return fcore.SectorRankBy(x, scheme), true, nil
	}
	return fcore.SectorPctRankBy(x, scheme), true, nil
}

// groupArg validates the argument of in_index (kind refdata.GroupKindIndex) and has_flag (refdata.GroupKindFlag) and
// returns the bare code. One rule: the argument is the bare code ("000300.SH") or the canonical group id of that
// kind ("index:000300.SH"), the form the membership tables, member() and the universe `group` use. Any other
// "<kind>:" prefix, an empty code, a code holding ":" or surrounding blanks are errors.
func groupArg(kind, arg string) (string, error) {
	code := arg
	if head, rest, ok := strings.Cut(arg, ":"); ok {
		if head != kind {
			return "", fmt.Errorf("group %q is not a %s group: write the bare code or %q", arg, kind, kind+":<code>")
		}
		code = rest
	}
	if code == "" || strings.TrimSpace(code) != code || strings.Contains(code, ":") {
		return "", fmt.Errorf("group %q has no %s code", arg, kind)
	}
	return code, nil
}

// membershipGroupArg validates the argument of member(): the canonical group id "<kind>:<id>".
func membershipGroupArg(arg string) error {
	kind, id, ok := strings.Cut(arg, ":")
	if !ok || kind == "" || id == "" || strings.TrimSpace(arg) != arg {
		return fmt.Errorf("group %q is not a canonical group id such as %q (in_index and has_flag take the bare code)", arg, refdata.IndexGroup("000300.SH"))
	}
	return nil
}
