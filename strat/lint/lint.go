// Package lint is the static check of a strategy source (`banbot tool strat-lint`, and the review sites of
// `tool migrate-strategy`). It reads syntax only (go/parser, no type information) and reports patterns that the
// recheck audit of several thousand converted strategies found to make a backtest meaningless: orders dropped in
// auxiliary callbacks, a window that always excludes the signal, stops fed with the wrong kind of number, state that
// latches forever, indicators left at a constant, entries without any exit. Every rule is one-sided (it reports only
// when the pattern is unambiguous in the file) and advisory: a finding never changes the source, because most of
// them change what the strategy means and need a human decision.
package lint

import (
	"go/ast"
	"go/parser"
	"go/token"
	"regexp"
	"sort"
	"strings"
)

// Rule ids of Finding.Rule.
const (
	RuleInfoCallbackOrder = "info-callback-order"
	RuleOdChgNew          = "od-chg-new"
	RulePureStopNoBars    = "pure-stop-no-bars"
	RuleStopPriceMixup    = "stop-price-vs-distance"
	RuleHighestCurrent    = "highest-includes-current"
	RuleConstantIndicator = "constant-zero-variable"
	RuleLatchNeverReset   = "latch-never-reset"
	RuleNoExitPath        = "no-exit-path"
	RuleStopSignTest      = "stop-sign-test"
	RulePointPipUnit      = "point-pip-unit"
	SevHigh               = "high"
	SevMedium             = "medium"
	SevLow                = "low"
	maxFindingsPerRule    = 3
)

// Finding is one reported site.
type Finding struct {
	Rule     string `json:"rule"`
	Severity string `json:"severity"`
	Line     int    `json:"line"`
	Message  string `json:"message"`
	Suggest  string `json:"suggest,omitempty"`
}

// Check lints a Go strategy source. A source that does not parse yields no finding (the compiler reports it).
// Findings are ordered by line.
func Check(name string, src []byte) []Finding {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, name, src, parser.SkipObjectResolution)
	if err != nil || file == nil {
		return nil
	}
	c := &checker{fset: fset, file: file, count: map[string]int{}}
	c.infoCallbackOrders()
	c.odChgNew()
	c.entryCalls()
	c.stopOptions()
	c.highestWindows()
	c.constantVariables()
	c.noExitPath()
	sort.SliceStable(c.out, func(i, j int) bool { return c.out[i].Line < c.out[j].Line })
	return c.out
}

type checker struct {
	fset  *token.FileSet
	file  *ast.File
	out   []Finding
	count map[string]int
}

func (c *checker) add(rule, sev string, pos token.Pos, msg, suggest string) {
	if c.count[rule] >= maxFindingsPerRule {
		return
	}
	c.count[rule]++
	c.out = append(c.out, Finding{Rule: rule, Severity: sev, Line: c.fset.Position(pos).Line, Message: msg, Suggest: suggest})
}

// calleeName is the last name of a call: `f(...)` -> f, `x.y.Name(...)` -> Name.
func calleeName(call *ast.CallExpr) string {
	switch f := call.Fun.(type) {
	case *ast.Ident:
		return f.Name
	case *ast.SelectorExpr:
		return f.Sel.Name
	}
	return ""
}

func isIdent(e ast.Expr, name string) bool {
	id, ok := e.(*ast.Ident)
	return ok && id.Name == name
}

func keyName(kv *ast.KeyValueExpr) string {
	if id, ok := kv.Key.(*ast.Ident); ok {
		return id.Name
	}
	return ""
}

var orderCalls = map[string]bool{"Enter": true, "Exit": true, "OpenOrder": true, "CloseOrders": true}

// auxHandlers are the callbacks that run outside the main-timeframe bar: the job's queued orders are only processed
// after them when the callback itself calls ProcessJobOrders.
var auxHandlers = map[string]bool{"Info": true, "Trades": true, "Depth": true, "Live": true, "OnInfoBar": true,
	"OnBatchInfos": true, "OnWsTrades": true, "OnWsDepth": true, "OnWsKline": true}

func (c *checker) infoCallbackOrders() {
	ast.Inspect(c.file, func(n ast.Node) bool {
		kv, ok := n.(*ast.KeyValueExpr)
		if !ok || !auxHandlers[keyName(kv)] {
			return true
		}
		lit, ok := kv.Value.(*ast.FuncLit)
		if !ok {
			return true
		}
		var first *ast.CallExpr
		processes := false
		ast.Inspect(lit.Body, func(m ast.Node) bool {
			call, ok := m.(*ast.CallExpr)
			if !ok {
				return true
			}
			switch name := calleeName(call); {
			case name == "ProcessJobOrders":
				processes = true
			case orderCalls[name] && first == nil:
				if _, isSel := call.Fun.(*ast.SelectorExpr); isSel {
					first = call
				}
			}
			return true
		})
		if first != nil && !processes {
			c.add(RuleInfoCallbackOrder, SevHigh, first.Pos(),
				"an order is placed in the "+keyName(kv)+" callback, which never calls ProcessJobOrders: the queued order is dropped (the strategy trades far less than written)",
				"call orders.ProcessJobOrders(s) in the callback (defer it at the top), or place the order in the main-timeframe handler from state this callback stored")
		}
		return true
	})
}

func (c *checker) odChgNew() {
	ast.Inspect(c.file, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "OdChgNew" {
			c.add(RuleOdChgNew, SevMedium, sel.Pos(), "OdChgNew is never dispatched by the engine: a branch that waits for it never runs",
				"use OdChgEnter (entry order created), OdChgEnterFill or OdChgExitFill")
		}
		return true
	})
}

// entryCalls: pure Stop entries.
func (c *checker) entryCalls() {
	ast.Inspect(c.file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || (calleeName(call) != "Enter" && calleeName(call) != "OpenOrder") {
			return true
		}
		stop, other := false, false
		for _, a := range call.Args {
			if ac, ok := a.(*ast.CallExpr); ok {
				switch calleeName(ac) {
				case "Stop":
					stop = true
				case "Limit", "StopBars":
					other = true
				}
			}
		}
		if stop && !other {
			c.add(RulePureStopNoBars, SevLow, call.Pos(), "a pure Stop entry without StopBars: the pending order is re-placed every bar while the condition holds and never expires on its own",
				"add strat.StopBars(n), and do not stack a second pending order for a signal that is still pending")
		}
		return true
	})
}

var camelWord = regexp.MustCompile(`[A-Z]+[a-z0-9]*|[a-z0-9]+`)

func isPriceWord(w string) bool {
	switch w {
	case "close", "open", "high", "low", "price", "px", "entry", "hl2", "hlc3", "ohlc4", "mid", "c", "o", "h", "l":
		return true
	}
	return false
}

func isDistWord(w string) bool {
	switch w {
	case "atr", "dist", "distance", "range", "width", "pip", "pips", "point", "points", "offset", "buffer", "std":
		return true
	}
	return false
}

// nameHas reports whether a camelCase / snake_case identifier has a word of the set (closePrice -> close, price).
func nameHas(name string, is func(string) bool) bool {
	for _, w := range camelWord.FindAllString(name, -1) {
		if is(strings.ToLower(w)) {
			return true
		}
	}
	return false
}

// hasPrice reports whether the expression reads a price series or variable by name.
func hasPrice(e ast.Expr) bool {
	found := false
	ast.Inspect(e, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.Ident:
			if nameHas(x.Name, isPriceWord) {
				found = true
			}
		case *ast.SelectorExpr:
			if nameHas(x.Sel.Name, isPriceWord) && x.Sel.Name != "c" {
				found = true
			}
		}
		return !found
	})
	return found
}

func hasDist(e ast.Expr) bool {
	found := false
	ast.Inspect(e, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.Ident:
			found = found || nameHas(x.Name, isDistWord)
		case *ast.SelectorExpr:
			found = found || nameHas(x.Sel.Name, isDistWord)
		}
		return !found
	})
	return found
}

func unparen(e ast.Expr) ast.Expr {
	for {
		p, ok := e.(*ast.ParenExpr)
		if !ok {
			return e
		}
		e = p.X
	}
}

// priceAsDistance: the expression is a price level (close, close*(1-x), close - atr*k), not a distance.
func priceAsDistance(e ast.Expr) bool {
	e = unparen(e)
	if !hasPrice(e) {
		return false
	}
	switch x := e.(type) {
	case *ast.Ident, *ast.SelectorExpr:
		return true
	case *ast.CallExpr: // c.Get(0)
		return calleeName(x) == "Get"
	case *ast.BinaryExpr:
		switch x.Op {
		case token.ADD, token.SUB:
			return hasPrice(x.X) && hasDist(x.Y) && !hasPrice(x.Y) || hasPrice(x.Y) && hasDist(x.X) && !hasPrice(x.X)
		case token.MUL, token.QUO:
			for _, side := range []ast.Expr{x.X, x.Y} {
				if p, ok := unparen(side).(*ast.BinaryExpr); ok && (p.Op == token.ADD || p.Op == token.SUB) && !hasPrice(p) {
					if lit, ok := unparen(p.X).(*ast.BasicLit); ok && (lit.Value == "1" || lit.Value == "1.0") {
						return true
					}
				}
			}
		}
	}
	return false
}

// distanceAsPrice: the expression is a pure distance product (atr*k, range/2) where a price level is required.
func distanceAsPrice(e ast.Expr) bool {
	b, ok := unparen(e).(*ast.BinaryExpr)
	return ok && (b.Op == token.MUL || b.Op == token.QUO) && hasDist(b) && !hasPrice(b)
}

var distOpts = map[string]bool{"StopLossDist": true, "TakeProfitDist": true}
var priceOpts = map[string]bool{"StopLoss": true, "TakeProfit": true}
var distFields = map[string]bool{"StopLossVal": true, "TakeProfitVal": true}

// definitions maps a local variable to the expression of its only `:=` definition (names defined twice are left out).
func (c *checker) definitions() map[string]ast.Expr {
	defs, dup := map[string]ast.Expr{}, map[string]bool{}
	ast.Inspect(c.file, func(n ast.Node) bool {
		if as, ok := n.(*ast.AssignStmt); ok && as.Tok == token.DEFINE && len(as.Lhs) == len(as.Rhs) {
			for i, l := range as.Lhs {
				if id, ok := l.(*ast.Ident); ok {
					if _, seen := defs[id.Name]; seen {
						dup[id.Name] = true
					}
					defs[id.Name] = as.Rhs[i]
				}
			}
		}
		return true
	})
	for name := range dup {
		delete(defs, name)
	}
	return defs
}

func (c *checker) stopOptions() {
	defs := c.definitions()
	resolve := func(e ast.Expr) ast.Expr {
		if id, ok := unparen(e).(*ast.Ident); ok && !nameHas(id.Name, isPriceWord) {
			if d, ok := defs[id.Name]; ok {
				if _, arith := unparen(d).(*ast.BinaryExpr); arith { // a series read (atr := ta.ATR(high, low, close).Get(0)) is no price expression
					return d
				}
			}
		}
		return e
	}
	ast.Inspect(c.file, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.CompositeLit:
			if sel, ok := x.Type.(*ast.SelectorExpr); ok && sel.Sel.Name == "ExitTrigger" || isIdent(x.Type, "ExitTrigger") {
				for _, el := range x.Elts {
					if kv, ok := el.(*ast.KeyValueExpr); ok && keyName(kv) == "Price" && distanceAsPrice(kv.Value) {
						c.add(RuleStopPriceMixup, SevHigh, kv.Pos(), "ExitTrigger.Price is an absolute price but the value looks like a distance (atr*k): the level sits near 0 and never triggers",
							"pass entry±distance")
					}
				}
			}
		case *ast.CallExpr:
			name := calleeName(x)
			if len(x.Args) != 1 {
				return true
			}
			if distOpts[name] && priceAsDistance(resolve(x.Args[0])) {
				c.add(RuleStopPriceMixup, SevHigh, x.Pos(), name+" takes a distance but the argument is a price level: the stop lands near the price itself (practically no stop)",
					"pass the distance (close*pct, atr*k or entry-stop), or use the price option with the level")
			}
			if priceOpts[name] {
				if _, isSel := x.Fun.(*ast.SelectorExpr); isSel && distanceAsPrice(x.Args[0]) {
					c.add(RuleStopPriceMixup, SevHigh, x.Pos(), name+" takes an absolute price but the argument looks like a distance: the level sits near 0 and never triggers",
						"pass entry±distance, or use the Dist option")
				}
			}
		case *ast.KeyValueExpr:
			if distFields[keyName(x)] && priceAsDistance(x.Value) {
				c.add(RuleStopPriceMixup, SevHigh, x.Pos(), keyName(x)+" is a distance but the value is a price level: the stop lands near the price itself (practically no stop)",
					"pass the distance, or use StopLoss / TakeProfit for a level")
			}
		}
		return true
	})
}

// windowCall: a Highest/Lowest chain read at the current bar (no Back / Get(n>0)).
func windowCall(e ast.Expr) bool {
	found := false
	ast.Inspect(e, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		name := calleeName(call)
		if name == "Highest" || name == "Lowest" || name == "HighestBar" || name == "LowestBar" {
			found = true
		}
		return true
	})
	if !found {
		return false
	}
	stale := false
	ast.Inspect(e, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		switch calleeName(call) {
		case "Back", "Shift":
			stale = true
		case "Get":
			if len(call.Args) == 1 {
				if lit, ok := call.Args[0].(*ast.BasicLit); !ok || lit.Value != "0" {
					stale = true
				}
			}
		}
		return true
	})
	return !stale
}

func (c *checker) highestWindows() {
	ast.Inspect(c.file, func(n ast.Node) bool {
		b, ok := n.(*ast.BinaryExpr)
		if !ok {
			return true
		}
		switch b.Op {
		case token.GTR, token.GEQ, token.LSS, token.LEQ:
		default:
			return true
		}
		for i, side := range []ast.Expr{b.X, b.Y} {
			other := []ast.Expr{b.Y, b.X}[i]
			if !windowCall(side) || !hasPrice(other) {
				continue
			}
			buffered := false
			ast.Inspect(side, func(m ast.Node) bool {
				if bb, ok := m.(*ast.BinaryExpr); ok && (bb.Op == token.ADD || bb.Op == token.SUB) {
					buffered = true
				}
				return true
			})
			if buffered || b.Op == token.GTR || b.Op == token.LSS {
				c.add(RuleHighestCurrent, SevMedium, b.Pos(), "Highest/Lowest window includes the current bar and is compared with the current price: a breakout beyond it can never be true",
					"read the previous window: ta.Highest(x, n).Back(1).Get(0)")
				return true
			}
		}
		return true
	})
}

// constantVariables: a variable initialised with 0 that is never reassigned yet read (a placeholder indicator).
func (c *checker) constantVariables() {
	inits := map[string]token.Pos{}
	assigned := map[string]bool{}
	reads := map[string]int{}
	isZero := func(e ast.Expr) bool {
		lit, ok := e.(*ast.BasicLit)
		return ok && (lit.Value == "0" || lit.Value == "0.0" || lit.Value == "0.")
	}
	ast.Inspect(c.file, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.AssignStmt:
			for i, l := range x.Lhs {
				id, ok := l.(*ast.Ident)
				if !ok {
					continue
				}
				if x.Tok == token.DEFINE && len(x.Lhs) == len(x.Rhs) && isZero(x.Rhs[i]) {
					if _, seen := inits[id.Name]; seen {
						assigned[id.Name] = true
					}
					inits[id.Name] = id.Pos()
				} else {
					assigned[id.Name] = true
				}
			}
		case *ast.ValueSpec:
			for i, id := range x.Names {
				if i < len(x.Values) && isZero(x.Values[i]) {
					if _, seen := inits[id.Name]; seen {
						assigned[id.Name] = true
					}
					inits[id.Name] = id.Pos()
				} else if i < len(x.Values) {
					assigned[id.Name] = true
				}
			}
		case *ast.IncDecStmt:
			if id, ok := x.X.(*ast.Ident); ok {
				assigned[id.Name] = true
			}
		case *ast.UnaryExpr:
			if id, ok := x.X.(*ast.Ident); ok && x.Op == token.AND {
				assigned[id.Name] = true
			}
		case *ast.RangeStmt:
			for _, e := range []ast.Expr{x.Key, x.Value} {
				if id, ok := e.(*ast.Ident); ok {
					assigned[id.Name] = true
				}
			}
		case *ast.FuncDecl:
			markParams(x.Type, assigned)
		case *ast.FuncLit:
			markParams(x.Type, assigned)
		case *ast.BinaryExpr:
			for _, e := range []ast.Expr{x.X, x.Y} {
				if id, ok := e.(*ast.Ident); ok {
					reads[id.Name]++
				}
			}
		}
		return true
	})
	names := make([]string, 0, len(inits))
	for name := range inits {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if !assigned[name] && reads[name] > 0 && indicatorName.MatchString(name) && !paramName.MatchString(name) {
			c.add(RuleConstantIndicator, SevMedium, inits[name], name+" is initialised with 0, never updated and then used in expressions: a placeholder (dead indicator) that makes the conditions constant",
				"compute it from the indicator it stands for (ta.Supertrend, ta.ATR, ...) or delete the dependent branch")
		}
	}
}

// indicatorName names the placeholders the audit found (stLine := 0.0 standing for a Supertrend); parameters that
// default to 0 (minVol, adxMin, mode...) are legitimate and excluded.
var indicatorName = regexp.MustCompile(`(?i)(supertrend|line$|band$|trend$|upper$|lower$|^sar$|vwap|^(ema|sma|ma|atr|rsi|adx|macd|signal|st)\d*$)`)
var paramName = regexp.MustCompile(`(?i)(^min|^max|^inp|^use|mode|thresh|pct|filter|^zero|^dir)`)

func markParams(t *ast.FuncType, assigned map[string]bool) {
	if t == nil || t.Params == nil {
		return
	}
	for _, f := range t.Params.List {
		for _, id := range f.Names {
			assigned[id.Name] = true
		}
	}
}

func exprKey(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.SelectorExpr:
		if base := exprKey(x.X); base != "" {
			return base + "." + x.Sel.Name
		}
	case *ast.StarExpr:
		return exprKey(x.X)
	}
	return ""
}

var entryNames = map[string]bool{"Enter": true, "OpenOrder": true, "EnterReq": true}
var exitNames = map[string]bool{"Exit": true, "CloseOrders": true, "ExitReq": true, "OnCheckExit": true, "StopLoss": true, "StopLossDist": true,
	"StopLossRate": true, "StopLossLimit": true, "StopLossVal": true, "TakeProfit": true, "TakeProfitDist": true, "TakeProfitRate": true,
	"TakeProfitVal": true, "TakeProfitLimit": true, "TakeProfitLadder": true, "Trail": true, "RebalanceBatchWeights": true,
	"InverseVolWeights": true, "OnBatchJobs": true, "SetStopLoss": true, "SetTakeProfit": true, "ExitAfter": true, "MaxHold": true}

// noExitPath: the file opens positions but names no way to leave them (a buy-and-hold stub).
func (c *checker) noExitPath() {
	var firstEntry token.Pos
	hasExit := false
	ast.Inspect(c.file, func(n ast.Node) bool {
		var name string
		switch x := n.(type) {
		case *ast.CallExpr:
			name = calleeName(x)
		case *ast.KeyValueExpr:
			name = keyName(x)
		case *ast.SelectorExpr:
			name = x.Sel.Name
		case *ast.Ident:
			name = x.Name
		}
		if entryNames[name] && firstEntry == token.NoPos {
			if call, ok := n.(*ast.CallExpr); ok {
				firstEntry = call.Pos()
			}
		}
		if exitNames[name] {
			hasExit = true
		}
		return !hasExit
	})
	if firstEntry != token.NoPos && !hasExit {
		c.add(RuleNoExitPath, SevHigh, firstEntry, "the strategy opens positions but has no exit, stop-loss or take-profit anywhere: it is a buy-and-hold stub, not the described strategy",
			"implement the source's exit conditions (opposite signal, trailing/time stop) before trusting the result")
	}
}
