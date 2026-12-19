package migrate

import (
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"sort"
	"strings"
)

// Step 2 facet methods: old StratJob method -> facet call.
var facetMethods = map[string]string{
	"OpenOrder": "Orders().Open", "CloseOrders": "Orders().Close", "CanOpen": "Orders().CanOpen",
	"GetOrders": "Orders().List", "GetOrderNum": "Orders().Count", "PositionAvgPrice": "Orders().AvgPrice",
	"GetAvgCostPrice": "Orders().AvgCost", "SetAllStopLoss": "Orders().SetStopLoss",
	"SetAllTakeProfit": "Orders().SetTakeProfit", "OrderLists": "Orders().Lists", "OrdersOn": "Orders().On",
	"RollEntry":   "Orders().RollEntry",
	"RefKlineSub": "Feeds().Ref", "RefEnv": "Feeds().Env", "DeriveSub": "Feeds().Derive", "Fin": "Feeds().Fin",
	"RefFinSub": "Feeds().RefFin", "GetTmpEnv": "Feeds().TmpEnv",
	"Rules": "Facts().Rules", "Cal": "Facts().Cal", "TradingDay": "Facts().TradingDay", "IsOpen": "Facts().IsOpen",
	"Exposure": "Facts().Exposure", "Option": "Facts().Option", "OptionChain": "Facts().OptionChain",
	"Bond": "Facts().Bond", "YieldCurve": "Facts().YieldCurve", "Continuous": "Facts().Continuous",
	"Mapped": "Facts().Mapped", "RollPolicy": "Facts().RollPolicy", "ContractSymbols": "Facts().ContractSymbols",
	"AccountEquity": "Wallet().Equity", "AvailableBalance": "Wallet().Available",
	"AccountDrawdown": "Wallet().Drawdown", "MarginMode": "Wallet().MarginMode",
	"IsWarmUpState": "IsWarmUp",
}

// methods whose first argument became a strat.Side (3.6), by old and new name
var sideOld = map[string]bool{"GetOrders": true, "GetOrderNum": true, "PositionAvgPrice": true, "SetAllStopLoss": true, "SetAllTakeProfit": true}
var sideNew = map[string]bool{"List": true, "Count": true, "AvgPrice": true, "SetStopLoss": true, "SetTakeProfit": true}

var kitFuncs = map[string]bool{
	"OpeningRange": true, "OpeningRangeWithOpts": true, "SessionRange": true, "PrevDayOHLC": true, "PrevNDaysStats": true, "DualThrustBands": true,
	"RBreakerLevels": true, "RBreakerLevelsBy": true, "MinutesSinceOpen": true, "MinutesToClose": true,
}

var engineMethods = map[string]bool{
	"BeginOrderProcessing": true, "JobKey": true, "LastBarEndMS": true, "OrderCounts": true,
}

// engineKernelMethods live on the job kernel (strat.JobEngine), reached by engine.Of(job).Eng().
var engineKernelMethods = map[string]bool{"SetData": true, "InitBar": true}

var engineIdents = map[string]bool{
	"State": true, "NewState": true, "NewBatchState": true, "FinalizePairRotation": true, "CheckPolicy": true, "DataJobs": true,
}

var manualJobFields = map[string]string{
	"EnteredNum":    "count od.Enter != nil && od.Enter.Filled > 0 over s.Orders().List(strat.Both)",
	"Entrys":        "the queue is engine-owned: len(s.Entrys) is s.Orders().PendingEntries(); to inspect or edit the queued requests keep your own list of what you submitted (s.More)",
	"Exits":         "the queue is engine-owned: len(s.Exits) is s.Orders().PendingExits(); to inspect or edit the queued requests keep your own list of what you submitted (s.More)",
	"TPMaxs":        "engine-owned bookkeeping, no author equivalent",
	"MaxOpenLong":   "use Spec.EachMaxLong (or Orders().CanOpen(false) to test a disabled direction)",
	"MaxOpenShort":  "use Spec.EachMaxShort (or Orders().CanOpen(true) to test a disabled direction)",
	"LongSLPrice":   "use Spec.StopLoss or pass strat.StopLoss(p) to each Enter",
	"ShortSLPrice":  "use Spec.StopLoss or pass strat.StopLoss(p) to each Enter",
	"LongTPPrice":   "use Spec.TakeProfit or pass strat.TakeProfit(p) to each Enter",
	"ShortTPPrice":  "use Spec.TakeProfit or pass strat.TakeProfit(p) to each Enter",
	"CloseLong":     "closing cannot be switched off per job; guard the Exit calls",
	"CloseShort":    "closing cannot be switched off per job; guard the Exit calls",
	"ExgStopLoss":   "set Spec.LocalStopLoss: true in the strategy declaration",
	"ExgTakeProfit": "set Spec.LocalTakeProfit: true in the strategy declaration",
}

// manualFieldSuggest is the replacement offered with a removed StratJob field (`s` is the job).
var manualFieldSuggest = map[string]string{
	"MaxOpenLong": "s.Orders().CanOpen(false)", "MaxOpenShort": "s.Orders().CanOpen(true)",
	"EnteredNum": "s.Orders().List(strat.Both) filtered by od.Enter != nil && od.Enter.Filled > 0",
	"Entrys":     "s.Orders().PendingEntries()", "Exits": "s.Orders().PendingExits()",
	"LongSLPrice": "strat.StopLoss(p) on Enter", "ShortSLPrice": "strat.StopLoss(p) on Enter",
	"LongTPPrice": "strat.TakeProfit(p) on Enter", "ShortTPPrice": "strat.TakeProfit(p) on Enter",
	"ExgStopLoss": "Spec.LocalStopLoss: true", "ExgTakeProfit": "Spec.LocalTakeProfit: true",
}

// ExSymbol fields that Instrument does not have under the same name (ID and Symbol are unchanged).
var exSymbolMoved = map[string]string{
	"Exchange": "use Instrument.Scope", "ExgReal": "use Instrument.Scope",
	"Market": "use Instrument.Asset, Kind, Inverse (and Quote, Settle)",
}

func (p *pass) need(path string) { p.imports[path] = true }

// pkg queues the import of path and returns the name the code must use for it: the package name, or an alias
// (`<name>pkg`) when the file declares a local variable, parameter or constant of that name that would shadow it.
// An alias is carried in the import key as "alias path".
func (p *pass) pkg(path string) (name, key string) {
	base := pathBase(path)
	if p.shadowed(base) {
		return base + "pkg", base + "pkg " + path
	}
	return base, path
}

func pathBase(path string) string {
	if i := strings.LastIndex(path, "/"); i >= 0 {
		return path[i+1:]
	}
	return path
}

// shadowed reports whether a local declaration in the file is named name.
func (p *pass) shadowed(name string) bool {
	if p.localNames == nil {
		p.localNames = map[string]bool{}
		ast.Inspect(p.file, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && id.Obj != nil && id.Obj.Decl != nil && id.Obj.Kind != ast.Pkg {
				p.localNames[id.Name] = true
			}
			return true
		})
	}
	return p.localNames[name]
}

// orderCall matches `J.<old>(…)` or `J.Orders().<new>(…)` and returns the job expression.
func (p *pass) orderCall(sel *ast.SelectorExpr, old, now string) (ast.Expr, bool) {
	if p.isJob(sel.X) && sel.Sel.Name == old {
		return sel.X, true
	}
	if call, ok := sel.X.(*ast.CallExpr); ok && sel.Sel.Name == now {
		if inner, ok := call.Fun.(*ast.SelectorExpr); ok && inner.Sel.Name == "Orders" && p.isJob(inner.X) {
			return inner.X, true
		}
	}
	return nil, false
}

func (p *pass) requestLit(arg ast.Expr, name string) *ast.CompositeLit {
	u, ok := arg.(*ast.UnaryExpr)
	if !ok || u.Op != token.AND {
		return nil
	}
	lit, ok := u.X.(*ast.CompositeLit)
	if !ok || !p.isLit(lit, name) {
		return nil
	}
	return lit
}

func (p *pass) callExpr(x *ast.CallExpr) {
	p.packageCall(x)
	if id, ok := x.Fun.(*ast.Ident); ok && id.Name == "len" && len(x.Args) == 1 {
		if sel, ok := x.Args[0].(*ast.SelectorExpr); ok && p.isJob(sel.X) && (sel.Sel.Name == "LongOrders" || sel.Sel.Name == "ShortOrders") {
			side := "Long"
			if sel.Sel.Name == "ShortOrders" {
				side = "Short"
			}
			p.replace(RuleJobFields, x.Pos(), x.End(), p.text(sel.X)+".Orders().Count("+p.sel(side)+")")
		}
		if sel, ok := x.Args[0].(*ast.SelectorExpr); ok && p.isJob(sel.X) && (sel.Sel.Name == "Entrys" || sel.Sel.Name == "Exits") {
			method := map[string]string{"Entrys": "PendingEntries", "Exits": "PendingExits"}[sel.Sel.Name]
			p.replace(RuleJobFields, x.Pos(), x.End(), p.text(sel.X)+".Orders()."+method+"()")
		}
		return
	}
	sel, ok := x.Fun.(*ast.SelectorExpr)
	if !ok {
		return
	}
	if job, ok := p.orderCall(sel, "OpenOrder", "Open"); ok && len(x.Args) == 1 {
		if lit := p.requestLit(x.Args[0], "EnterReq"); lit != nil {
			p.hoist = nil
			opts, side, ok, why := p.enterOpts(lit)
			if !ok {
				p.hoist = nil
				p.skip(RuleEnterLiteral, x.Pos(), why)
				return
			}
			args := append([]string{side}, opts...)
			if p.replace(RuleEnterLiteral, x.Pos(), x.End(), joinCall(p.text(job), "Enter", args...)) && p.hoist != nil {
				p.edits = append(p.edits, edit{p.off(p.hoist.stmt.Pos()), p.off(p.hoist.stmt.Pos()), p.hoist.text})
			}
			p.hoist = nil
			return
		}
		p.enterVarWhy = ""
		if p.enterVarCall(x, job) {
			return
		}
		why := "the request is built dynamically: rebuild it as a []strat.Opt list"
		if p.enterVarWhy != "" {
			why += " (" + p.enterVarWhy + ")"
		}
		p.skip(RuleEnterLiteral, x.Pos(), why)
	}
	if job, ok := p.orderCall(sel, "CloseOrders", "Close"); ok && len(x.Args) == 1 {
		if lit := p.requestLit(x.Args[0], "ExitReq"); lit != nil {
			opts, _, ok, why := p.exitOpts(lit, true)
			if !ok {
				p.skip(RuleExitLiteral, x.Pos(), why)
				return
			}
			p.replace(RuleExitLiteral, x.Pos(), x.End(), joinCall(p.text(job), "Exit", opts...))
			return
		}
		p.skip(RuleExitLiteral, x.Pos(), "the request is built dynamically: rebuild it as a []strat.Opt list")
	}
	p.sideArg(x, sel)
	if !p.isJob(sel.X) {
		return
	}
	name := sel.Sel.Name
	args := ""
	if len(x.Args) > 0 {
		args = string(p.src[p.off(x.Lparen)+1 : p.off(x.Rparen)])
	}
	recv := p.text(sel.X)
	switch {
	case kitFuncs[name]:
		rest := recv
		if strings.TrimSpace(args) != "" {
			rest += ", " + args
		}
		kit, key := p.pkg(kitPath)
		if p.replace(RuleKitFuncs, x.Pos(), x.End(), kit+"."+name+"("+rest+")") {
			p.need(key)
		}
	case engineMethods[name]:
		eng, key := p.pkg(enginePath)
		if p.replace(RuleEngineMethods, sel.X.Pos(), sel.X.End(), eng+".Of("+recv+")") {
			p.need(key)
		}
	case engineKernelMethods[name]:
		eng, key := p.pkg(enginePath)
		if p.replace(RuleEngineMethods, sel.X.Pos(), sel.X.End(), eng+".Of("+recv+").Eng()") {
			p.need(key)
		}
	case name == "BarHistory" && len(x.Args) == 0:
		p.replace(RuleSDKHelpers, x.Pos(), x.End(), p.sel("Bars")+"("+recv+")")
	case name == "Local" && len(x.Args) == 2:
		p.replace(RuleSDKHelpers, x.Pos(), x.End(), p.sel("Local")+"("+recv+", "+args+")")
	case facetMethods[name] != "":
		p.replace(RuleFacet, sel.Sel.Pos(), sel.Sel.End(), facetMethods[name])
	}
}

// sideArg rewrites the direction argument of the side-typed queries (3.6).
func (p *pass) sideArg(x *ast.CallExpr, sel *ast.SelectorExpr) {
	if len(x.Args) == 0 {
		return
	}
	oldForm := p.isJob(sel.X) && sideOld[sel.Sel.Name]
	newForm := false
	if call, ok := sel.X.(*ast.CallExpr); ok && sideNew[sel.Sel.Name] {
		if inner, ok := call.Fun.(*ast.SelectorExpr); ok && inner.Sel.Name == "Orders" && p.isJob(inner.X) {
			newForm = true
		}
	}
	positionForm := p.isJob(sel.X) && sel.Sel.Name == "Position"
	if !oldForm && !newForm && !positionForm {
		return
	}
	arg := x.Args[0]
	if side, ok := p.sideLiteral(arg); ok {
		p.replace(RuleSide, arg.Pos(), arg.End(), side)
		return
	}
	if oldForm {
		if s, ok := arg.(*ast.SelectorExpr); ok && p.isStrat(s, s.Sel.Name) {
			return
		}
		if p.replace(RuleSide, arg.Pos(), arg.End(), p.sel("Side")+"("+p.text(arg)+")") {
			p.note(RuleSide, arg.Pos(), "direction wrapped in strat.Side(...): check the value is -1, 0 or 1")
		}
	}
}

func (p *pass) sideLiteral(e ast.Expr) (string, bool) {
	switch x := unconvert(e).(type) {
	case *ast.BasicLit:
		switch x.Value {
		case "1":
			return p.sel("Long"), true
		case "0":
			return p.sel("Both"), true
		}
	case *ast.UnaryExpr:
		if b, ok := x.X.(*ast.BasicLit); ok && x.Op == token.SUB && b.Value == "1" {
			return p.sel("Short"), true
		}
	case *ast.SelectorExpr:
		switch x.Sel.Name {
		case "OdDirtLong":
			return p.sel("Long"), true
		case "OdDirtShort":
			return p.sel("Short"), true
		case "OdDirtBoth":
			return p.sel("Both"), true
		}
	}
	return "", false
}

func (p *pass) selectorExpr(x *ast.SelectorExpr, parent ast.Node, stack []ast.Node) {
	if p.packageSelector(x, parent, stack) {
		return
	}
	if id, ok := x.X.(*ast.Ident); ok && id.Name == p.names.strat {
		switch {
		case engineIdents[x.Sel.Name]:
			eng, key := p.pkg(enginePath)
			if p.replace(RuleEngineTypes, x.Pos(), x.End(), eng+"."+x.Sel.Name) {
				p.need(key)
			}
		case x.Sel.Name == "RebalanceBatchWeights" || x.Sel.Name == "InverseVolWeights":
			if call, isCall := parent.(*ast.CallExpr); isCall && call.Fun == ast.Expr(x) {
				p.batchWeightsCall(call, x.Sel.Name)
			} else {
				p.skip(RuleManualSite, x.Pos(), "strat."+x.Sel.Name+": the weights are keyed by sid (int32, job.Ins.ID), not by symbol; the dust threshold is BatchRebalanceOpts.MinCost")
			}
		case x.Sel.Name == "ScriptHost" || x.Sel.Name == "NewScriptRegistrySource" || x.Sel.Name == "ListStrats" || x.Sel.Name == "NewListStratsCommand":
			p.skip(RuleManualSite, x.Pos(), "strat."+x.Sel.Name+" moved: see the migration table")
		}
		return
	}
	p.exSymbolField(x, parent)
	if !p.isJob(x.X) {
		return
	}
	name := x.Sel.Name
	call, isCallee := parent.(*ast.CallExpr)
	isCallee = isCallee && call.Fun == ast.Expr(x)
	if isCallee {
		return
	}
	if isLen(parent) && (name == "Entrys" || name == "Exits") {
		return // len(s.Entrys): rewritten with the call
	}
	job := p.text(x.X)
	switch name {
	case "IsWarmUp":
		p.replace(RuleJobFields, x.Pos(), x.End(), job+".IsWarmUp()")
	case "LongOrders", "ShortOrders":
		if p.isAssignTarget(x, parent) {
			p.skip(RuleManualSite, x.Pos(), name+" is read-only now")
			return
		}
		side := "Long"
		if name == "ShortOrders" {
			side = "Short"
		}
		p.replace(RuleJobFields, x.Pos(), x.End(), job+".Orders().List("+p.sel(side)+")")
	case "Symbol":
		p.replace(RuleJobFields, x.Sel.Pos(), x.Sel.End(), "Ins")
	case "OrderNum":
		p.replace(RuleJobFields, x.Pos(), x.End(), job+".Orders().Count("+p.sel("Both")+")")
	case "CheckMS":
		p.replace(RuleJobFields, x.Pos(), x.End(), job+".NowMS()")
	case "LastBarMS":
		p.replace(RuleJobFields, x.Pos(), x.End(), job+".Env.TimeStop")
	case "EnteredNum":
		if p.isAssignTarget(x, parent) || !p.enteredNum(x) {
			p.skip(RuleManualSite, x.Pos(), name+": "+manualJobFields[name], p.fieldSuggestion(name, x, parent))
		}
	default:
		if why := manualJobFields[name]; why != "" {
			if as, ok := parent.(*ast.AssignStmt); ok && localFlagFields[name] != "" && p.localFlag(name, as) {
				return
			}
			if as, ok := parent.(*ast.AssignStmt); ok && len(as.Lhs) == 1 && len(as.Rhs) == 1 && as.Tok == token.ASSIGN {
				if b, isBool := boolIdent(as.Rhs[0]); isBool && b && (name == "ExgStopLoss" || name == "ExgTakeProfit" || name == "CloseLong" || name == "CloseShort") {
					return // the default value: the statement is deleted by assign()
				}
			}
			suggest := p.fieldSuggestion(name, x, parent)
			p.skip(RuleManualSite, x.Pos(), name+": "+why, suggest)
		}
	}
}

// exSymbolField handles the fields of a value that was an *orm.ExSymbol: DataSub.ExSymbol is Ins now, and
// the fields Instrument does not have under the same name are reported (the check runs on the migrated text too,
// where `s.Symbol` already reads `s.Ins`).
func (p *pass) exSymbolField(x *ast.SelectorExpr, parent ast.Node) {
	if x.Sel.Name == "ExSymbol" && p.pkgOf(x.X) == "" {
		if p.replace(RuleDataSubFields, x.Sel.Pos(), x.Sel.End(), "Ins") {
			p.note(RuleDataSubFields, x.Pos(), "DataSub.ExSymbol -> Ins (*orm.Instrument): the fields Exchange, ExgReal and Market are gone from it")
		}
		return
	}
	why := exSymbolMoved[x.Sel.Name]
	if why == "" {
		return
	}
	isIns := false
	switch r := x.X.(type) {
	case *ast.Ident:
		isIns = p.insVars[r.Name]
	case *ast.SelectorExpr:
		isIns = r.Sel.Name == "Ins" && p.isJob(r.X)
	}
	if !isIns {
		return
	}
	if x.Sel.Name == "Market" && marketIsSpotTest(x, parent) {
		// the old Market was "spot", "linear", "inverse", "future" or "option": the test for spot is the Kind
		p.replace(RuleExSymbolMarket, x.Sel.Pos(), x.Sel.End(), "Kind")
		return
	}
	if sel, isSel := x.X.(*ast.SelectorExpr); isSel && x.Sel.Name == "Market" && p.isJob(sel.X) && marketTypeTest(x, parent) {
		// `e.MarketType == s.Symbol.Market`: the job's own market type is the environment's
		p.replace(RuleExSymbolMarket, x.Pos(), x.End(), p.text(sel.X)+".Env.MarketType")
		return
	}
	p.skip(RuleManualSite, x.Sel.Pos(), "ExSymbol."+x.Sel.Name+": "+why, exSymbolSuggest[x.Sel.Name])
}

// marketTypeTest reports `<expr>.MarketType ==/!= x` (either order): the comparison of a bar environment's market type
// with the job symbol's.
func marketTypeTest(x *ast.SelectorExpr, parent ast.Node) bool {
	bin, ok := parent.(*ast.BinaryExpr)
	if !ok || (bin.Op != token.EQL && bin.Op != token.NEQ) {
		return false
	}
	other := bin.X
	if other == ast.Expr(x) {
		other = bin.Y
	}
	sel, isSel := other.(*ast.SelectorExpr)
	return isSel && sel.Sel.Name == "MarketType"
}

// RuleExSymbolMarket is the rewrite of `ins.Market == "spot"` to `ins.Kind == "spot"` (Instrument.Kind is
// "spot", "perp", "future" or "option"; the linear/inverse split is Instrument.Inverse).
const RuleExSymbolMarket = "ex-symbol-market"

// exSymbolSuggest is the replacement offered with an ExSymbol field that has no name-for-name successor.
var exSymbolSuggest = map[string]string{
	"Market":   `ins.Kind == "spot" (spot) / ins.Kind != "spot" && !ins.Inverse (linear) / ins.Inverse (inverse); Kind is spot, perp, future or option`,
	"Exchange": "ins.Scope",
	"ExgReal":  "ins.Scope",
}

// marketIsSpotTest reports whether x is one side of `x == "spot"` or `x != "spot"`.
func marketIsSpotTest(x *ast.SelectorExpr, parent ast.Node) bool {
	b, ok := parent.(*ast.BinaryExpr)
	if !ok || (b.Op != token.EQL && b.Op != token.NEQ) {
		return false
	}
	other := b.Y
	if b.Y == ast.Expr(x) {
		other = b.X
	}
	lit, isLit := other.(*ast.BasicLit)
	return isLit && lit.Kind == token.STRING && lit.Value == `"spot"`
}

func (p *pass) isAssignTarget(x ast.Expr, parent ast.Node) bool {
	switch s := parent.(type) {
	case *ast.AssignStmt:
		for _, l := range s.Lhs {
			if l == x {
				return true
			}
		}
	case *ast.IncDecStmt:
		return s.X == x
	}
	return false
}

// assign deletes `s.ExgStopLoss = true` style statements: they set what is now the default.
func (p *pass) assign(x *ast.AssignStmt) {
	p.assignStratMake(x)
	if len(x.Lhs) != 1 || len(x.Rhs) != 1 || x.Tok != token.ASSIGN {
		return
	}
	sel, ok := x.Lhs[0].(*ast.SelectorExpr)
	if !ok || !p.isJob(sel.X) {
		return
	}
	switch sel.Sel.Name {
	case "ExgStopLoss", "ExgTakeProfit", "CloseLong", "CloseShort":
		if b, isBool := boolIdent(x.Rhs[0]); isBool && b {
			p.replace(RuleJobFlagWrites, x.Pos(), x.End(), "")
		}
	}
}

// fixImports adds the imports the rewrites need and drops `core` when nothing uses it any more.
func fixImports(name string, src []byte, needs, drops map[string]bool) ([]byte, *stage, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, name, src, parser.ParseComments)
	if err != nil {
		return nil, nil, err
	}
	have := map[string]*ast.ImportSpec{}
	for _, spec := range file.Imports {
		have[strings.Trim(spec.Path.Value, `"`)] = spec
	}
	var add []string
	for key := range needs {
		alias, path := "", key
		if i := strings.Index(key, " "); i >= 0 {
			alias, path = key[:i], key[i+1:]
		}
		if have[path] == nil {
			if alias != "" {
				add = append(add, alias+` "`+path+`"`)
			} else {
				add = append(add, `"`+path+`"`)
			}
		}
	}
	sort.Strings(add)
	off := func(pos token.Pos) int { return fset.Position(pos).Offset }
	var edits []edit
	// `core` and the packages the rewrites moved away from go when nothing uses them any more.
	unused := map[string]bool{corePath: true}
	for path := range drops {
		unused[path] = true
	}
	var dropPaths []string
	for path := range unused {
		dropPaths = append(dropPaths, path)
	}
	sort.Strings(dropPaths)
	for _, ipath := range dropPaths {
		spec := have[ipath]
		if spec == nil || spec.Name != nil {
			continue
		}
		base := importBase(spec)
		used := false
		ast.Inspect(file, func(n ast.Node) bool {
			if s, ok := n.(*ast.SelectorExpr); ok {
				if id, ok := s.X.(*ast.Ident); ok && id.Name == base {
					used = true
				}
			}
			return !used
		})
		if !used {
			start, end := off(spec.Pos()), off(spec.End())
			for start > 0 && (src[start-1] == '\t' || src[start-1] == ' ') {
				start--
			}
			for end < len(src) && src[end] != '\n' {
				end++
			}
			if end < len(src) {
				end++ // the whole line goes, so no blank line is left in the import group
			}
			edits = append(edits, edit{start, end, ""})
		}
	}
	if len(add) > 0 {
		var decl *ast.GenDecl
		for _, d := range file.Decls {
			if g, ok := d.(*ast.GenDecl); ok && g.Tok == token.IMPORT {
				decl = g
				break
			}
		}
		block := "\t" + strings.Join(add, "\n\t") + "\n"
		switch {
		case decl != nil && decl.Lparen.IsValid():
			edits = append(edits, edit{off(decl.Rparen), off(decl.Rparen), block})
		case decl != nil:
			edits = append(edits, edit{off(decl.Pos()), off(decl.End()), "import (\n\t" + string(src[off(decl.Specs[0].Pos()):off(decl.Specs[0].End())]) + "\n" + block + ")"})
		default:
			at := off(file.Name.End())
			edits = append(edits, edit{at, at, "\n\nimport (\n" + block + ")"})
		}
	}
	sort.Slice(edits, func(i, j int) bool { return edits[i].start > edits[j].start })
	out := append([]byte(nil), src...)
	for _, e := range edits {
		out = append(out[:e.start], append([]byte(e.text), out[e.end:]...)...)
	}
	formatted, err := format.Source(out)
	if err != nil {
		return nil, nil, err
	}
	return formatted, newStage(src, edits, out, formatted), nil
}

// isLen reports whether n is a call of the builtin len.
func isLen(n ast.Node) bool {
	call, ok := n.(*ast.CallExpr)
	if !ok {
		return false
	}
	id, ok := call.Fun.(*ast.Ident)
	return ok && id.Name == "len"
}

// unconvert strips parentheses and the numeric conversions old code wrapped a direction constant in
// (`float64(core.OdDirtShort)`): the constant decides the side, not its numeric type.
func unconvert(e ast.Expr) ast.Expr {
	for {
		switch x := e.(type) {
		case *ast.ParenExpr:
			e = x.X
			continue
		case *ast.CallExpr:
			if fn, ok := x.Fun.(*ast.Ident); ok && len(x.Args) == 1 && (fn.Name == "float64" || fn.Name == "int") {
				e = x.Args[0]
				continue
			}
		}
		return e
	}
}

// fieldSuggestion is the replacement offered with a removed job field; a write or a loop over the queue gets
// its own text because the read replacement does not apply.
func (p *pass) fieldSuggestion(name string, x *ast.SelectorExpr, parent ast.Node) string {
	switch {
	case (name == "MaxOpenLong" || name == "MaxOpenShort") && p.isAssignTarget(x, parent):
		side := map[string]string{"MaxOpenLong": "false", "MaxOpenShort": "true"}[name]
		return "there is no run-time write: keep a flag in s.More (type it with your own struct) and test `!flag && s.Orders().CanOpen(" + side +
			")` before s.Enter; Spec.EachMax" + strings.TrimPrefix(name, "MaxOpen") + ": -1 forbids the direction for the whole run"
	case name == "Entrys" || name == "Exits":
		if _, isRange := parent.(*ast.RangeStmt); isRange {
			return "the queue is not readable: record what you submitted (for example a map[string]bool of the Tags in s.More, set where you call s.Enter) and range over that"
		}
	}
	return manualFieldSuggest[name]
}
