package expr

import (
	"fmt"
	"strings"

	fcore "github.com/banbox/banbot/factor/core"
)

// Forms lowered by this package itself (string-literal, variadic and sampling arguments). They are registered
// beside the operator-declared forms so the name whitelist and the generated help cover the whole language.
func init() {
	fcore.RegisterExprForm("field", "data", `field("alias", "name")`, "Reads a raw field of a binding.")
	fcore.RegisterExprForm("mtf.asof", "data", `mtf.asof("1d", expr[, max_stale_ms])`, "Advances the inner indicators on closed source bars of a slower timeframe and aligns the result causally.", "asof_tf")
	fcore.RegisterExprForm("ref.field", "data", `ref.field("symbol", "alias"[, "name"])`, "Reads a field of a fixed reference instrument for every asset.")
	fcore.RegisterExprForm("fin.field", "fundamentals", `fin.field("view", "name"[, "120d"])`, "Fundamentals field whose name is not an identifier.")
	fcore.RegisterExprForm("fin.prev", "fundamentals", `fin.prev(x[, "120d"])`, "Previous report value of a fundamentals leaf.")
	fcore.RegisterExprForm("fin.yoy", "fundamentals", `fin.yoy(x[, "120d"])`, "Same-period-last-year value of a fundamentals leaf.")
	fcore.RegisterExprForm("fin.growth", "fundamentals", `fin.growth(x[, "120d"])`, "Period-over-period growth of a fundamentals leaf.")
	fcore.RegisterExprForm("fin.yoy_growth", "fundamentals", `fin.yoy_growth(x[, "120d"])`, "Year-over-year growth of a fundamentals leaf.")
	fcore.RegisterExprForm("fin.asof", "fundamentals", `fin.asof(x, "120d")`, "Adds a staleness limit to a fundamentals leaf.")
	fcore.RegisterExprForm("member", "membership", `member("kind:id")`, "1 when the asset belongs to the group (canonical group id such as \"index:000300.SH\") at the grid time, else 0.")
	fcore.RegisterExprForm("in_index", "membership", `in_index("000300.SH")`, "member of an index: the bare code or the canonical \"index:\" id; 1 when a constituent at the grid time, else 0.")
	fcore.RegisterExprForm("has_flag", "membership", `has_flag("risk_warning")`, "member of a flag group: the bare flag or the canonical \"flag:\" id; 1 when flagged at the grid time, else 0.")
	fcore.RegisterExprForm("stale", "sampling", `stale(alias)`, "1 when the asof binding has no new bar in the current decision interval.")
	fcore.RegisterExprForm("fresh", "sampling", `fresh(x, alias)`, "Marks x stale when stale(alias) is 1.")
	fcore.RegisterExprForm("sector_code", "group", `sector_code()`, "Numeric built-in sector code 0..7.")
	fcore.RegisterExprForm("cs.sector_demean", "group", `cs.sector_demean(x)`, "Subtracts the built-in sector mean.", "cs.sector_zscore", "group.sector_demean", "group.sector_zscore")
	fcore.RegisterExprForm("group.demean", "group", `group.demean(x, "alias", "field") | group.demean(x, sector[("scheme")])`, "Subtracts the group mean of a classification field.", "group.zscore", "group.rank", "group.pct_rank")
	fcore.RegisterExprForm("group.quantile_demean", "group", `group.quantile_demean(x, metric, n)`, "Demeans within quantile buckets of a metric.", "group.quantile_zscore", "group.quantile_rank", "group.quantile_pct_rank")
	fcore.RegisterExprForm("group.ols", "group", `group.ols(y, x1, ...)`, "Residual of y on an intercept and the exposures.")
	fcore.RegisterExprForm("group.wls", "group", `group.wls(y, weights, x1, ...)`, "Weighted least-squares residual of y on the exposures.")
}

// Catalog lists every expression function with its signature and meaning, generated from the operator registry.
func Catalog() []fcore.ExprHelp { return fcore.ExprCatalog() }

// HelpMarkdown renders the catalog as one Markdown table per family.
func HelpMarkdown() string {
	var b strings.Builder
	family := ""
	for _, h := range Catalog() {
		if h.Family != family {
			family = h.Family
			fmt.Fprintf(&b, "\n### %s\n\n| Function | Aliases | Meaning |\n| --- | --- | --- |\n", family)
		}
		fmt.Fprintf(&b, "| `%s` | %s | %s |\n", h.Signature, strings.Join(h.Aliases, ", "), h.Doc)
	}
	return b.String()
}
