package migrate

import (
	"go/ast"
	"go/token"
	"path"
	"strconv"
	"strings"
)

const (
	btimePath    = "github.com/banbox/banbot/btime"
	calendarPath = "github.com/banbox/banbot/market/calendar"
	bizPath      = "github.com/banbox/banbot/biz"
	ordersPath   = "github.com/banbox/banbot/biz/orders"
	ormPath      = "github.com/banbox/banbot/orm"
	utilsPath    = "github.com/banbox/banbot/utils"
	exgPath      = "github.com/banbox/banbot/exg"
	entryPath    = "github.com/banbox/banbot/entry"
	cliPath      = "github.com/banbox/banbot/cli"
	banexgPath   = "github.com/banbox/banexg"

	// RulePackageMoves rewrites package-level identifiers that moved to another package or became a call.
	RulePackageMoves = "package-moves"
	// RuleDataSubFields renames the fields of a strat.DataSub literal.
	RuleDataSubFields = "data-sub-fields"
)

// btimeMoved lists the UTC session and calendar helpers that moved from package btime to package calendar with
// the same name and signature.
var btimeMoved = map[string]bool{
	"InUTCWindow": true, "SessionDayIndex": true, "SessionStartMS": true, "MinutesIntoSession": true,
	"IsNearSessionEnd": true, "BarInUTCWindow": true, "BarTouchesUTCWeekdays": true, "NormalizeDayMinutes": true,
	"UTCSessionWindow": true, "MinuteMS": true, "HourMS": true, "DayMS": true, "MinutesPerDay": true,
	"DayOfWeekUTC": true, "ISODayOfWeekUTC": true, "DaysInMonthUTC": true, "DaysFromMonthStartUTC": true,
	"DaysBeforeMonthEndUTC": true, "WeekOfMonthUTC": true, "InMonthRangeUTC": true, "IsFirstBarOfPeriodUTC": true,
	"IsLeapYearUTC": true, "IsMonthlyExpiryDayUTC": true, "IsNthWeekdayOfMonthUTC": true, "IsTurnOfMonthUTC": true,
	"LastWeekdayOfMonthUTC": true, "NthWeekdayOfMonthUTC": true, "UTCCalendarParts": true,
}

// btimeAnchors are the removed session anchor constants (minutes from 00:00 UTC); each becomes its value.
var btimeAnchors = map[string]int{
	"UTC0Minutes": 0, "AsiaOpenMinutes": 0, "AsiaCloseMinutes": 8 * 60, "LondonOpenMinutes": 7 * 60,
	"LondonCashOpenMinutes": 8 * 60, "LondonCloseMinutes": 16 * 60, "NYKillzoneOpenMinutes": 12 * 60,
	"NewYorkOpenMinutes": 13*60 + 30, "USCashCloseMinutes": 20 * 60, "NewYorkCloseMinutes": 21 * 60,
	"CMEOpenMinutes": 23 * 60, "CMECloseMinutes": 22 * 60,
}

const sessionWindowWhy = "the predefined window variables are data now: calendar.NamedSession(\"NewYork\") returns (window, ok); " +
	"or use calendar.InUTCWindow(ms, startMin, endMin) with the anchor minutes"

// removedAPIs are package-level identifiers without a mechanical replacement, by import path. Every use is
// reported as a manual site with the reason.
var removedAPIs = map[string]string{
	"core.MinStakeAmount":   "the global minimum stake is gone: the instrument's rule set decides (s.Facts().Rules().MinNotional / MinQty / Lot), and a too small order arrives as EvtOrderRejected in OnEvent",
	"core.LiveMode":         "no process-wide mode flag: use s.IsLive() / s.IsRealLive() on the job",
	"core.ExgName":          "no process-wide exchange: use s.Ins (the job's instrument)",
	"core.Market":           "no process-wide market: use s.Ins.Asset / s.Ins.Kind",
	"core.IsContract":       "no process-wide market: use s.Ins.Kind and s.Facts().Rules()",
	"core.ContractType":     "no process-wide market: use s.Ins.Kind and s.Facts().Rules()",
	"biz.GetWallets":        "use s.Wallet() (Equity, Available, Drawdown, MarginMode)",
	"orm.GetExSymbol":       exSymbolGone,
	"orm.GetExSymbolCur":    exSymbolGone,
	"orm.GetSymbolByID":     "orm.ExSymbol is gone: a strategy reads its own instrument from s.Ins; the runtime catalog (Catalog.BySID) is engine-side",
	"config.GetStakeAmount": "the stake config is not a global: size orders with strat.Cost / strat.Notional / strat.Risk",
	"config.GetAccLeverage": "the account config is not a global: pass strat.Leverage to Enter",
	"strat.GetJobs":         "the job registry belongs to the runtime (strat/engine.State)",
	"strat.GetInfoJobs":     "the job registry belongs to the runtime (strat/engine.State)",
	"strat.GetEnv":          "use s.Feeds().Env(symbol, tf)",
	"btime.SessionUTC0":     sessionWindowWhy, "btime.SessionAsia": sessionWindowWhy, "btime.SessionLondon": sessionWindowWhy,
	"btime.SessionNewYork": sessionWindowWhy, "btime.SessionUSCash": sessionWindowWhy, "btime.SessionCME": sessionWindowWhy,
	"btime.KillzoneAsia": sessionWindowWhy, "btime.KillzoneLondon": sessionWindowWhy, "btime.KillzoneNewYork": sessionWindowWhy,
	"btime.KillzoneLondonExit": sessionWindowWhy,
}

// removedSuggest is the replacement expression offered with a removed package-level identifier (the report's
// `suggest`); `s` stands for the job.
var removedSuggest = map[string]string{
	"core.LiveMode":         "s.IsLive()",
	"core.ExgName":          "s.Ins.Scope",
	"core.MinStakeAmount":   "s.Facts().Rules().MinNotional",
	"biz.GetWallets":        "s.Wallet().Equity()",
	"orm.GetExSymbol":       "s.Feeds().Ref(symbol, timeframe, warmup)",
	"orm.GetExSymbolCur":    "s.Feeds().Ref(symbol, timeframe, warmup)",
	"strat.GetEnv":          "s.Feeds().Env(symbol, tf)",
	"config.GetStakeAmount": "strat.Cost(rate) / strat.Notional(quote) / strat.Risk(rate) on Enter",
	"config.GetAccLeverage": "strat.Leverage(x) on Enter",
}

const exSymbolGone = "orm.ExSymbol is gone: to subscribe another symbol replace the lookup and the strat.DataSub{Ins: x, ...} literal built from it with s.Feeds().Ref(symbol, tf, warmup) in OnDataSubs; the runtime catalog (Catalog.Lookup) is engine-side"

// manualJobMethods are removed StratJob methods without an author equivalent.
var manualJobMethods = map[string]string{
	"GetStakeAmount": "the stake config is not a global: size orders with strat.Cost / strat.Notional / strat.Risk",
}

// manualJobMethodSuggest is the replacement offered with a removed StratJob method (`s` is the job).
var manualJobMethodSuggest = map[string]string{
	"GetStakeAmount": "re-run with --stake-amount N (the run's stake_amount) to get the constant, or size the order with strat.Cost(rate) / strat.Notional(quote) on Enter; s.Wallet().Equity() is the account equity, not the stake",
}

// stakeAmount replaces a GetStakeAmount call by the stake_amount given to the migration (Options.StakeAmount).
// The old method returned the configured stake: a constant of the run, which is what the literal is.
func (p *pass) stakeAmount(call *ast.CallExpr, method string) bool {
	if method != "GetStakeAmount" || p.opts.StakeAmount <= 0 {
		return false
	}
	text := strconv.FormatFloat(p.opts.StakeAmount, 'f', -1, 64)
	if !strings.ContainsAny(text, ".eE") {
		text += ".0"
	}
	if !p.replace(RulePackageMoves, call.Pos(), call.End(), text+" /* config stake_amount (old GetStakeAmount) */") {
		return false
	}
	p.note(RulePackageMoves, call.Pos(), "GetStakeAmount -> the stake_amount given with --stake-amount: a constant of the run; edit it when the strategy is run with another stake")
	return true
}

// pkgOf resolves an identifier to the import path it names, or "".
func (p *pass) pkgOf(e ast.Expr) string {
	id, ok := e.(*ast.Ident)
	if !ok {
		return ""
	}
	return p.imps[id.Name]
}

func importBase(spec *ast.ImportSpec) string {
	pth := strings.Trim(spec.Path.Value, `"`)
	if spec.Name != nil {
		return spec.Name.Name
	}
	return path.Base(pth)
}

// packageSelector handles `pkg.Name` for the moved and removed package-level identifiers, and the fields of the
// value whose type moved with them (the caller parameter of OnPostApi).
func (p *pass) packageSelector(x *ast.SelectorExpr, parent ast.Node, stack []ast.Node) bool {
	pkg := p.pkgOf(x.X)
	if pkg == "" {
		return p.apiCallerField(x)
	}
	name := x.Sel.Name
	switch pkg {
	case btimePath:
		switch {
		case btimeMoved[name]:
			p.moveTo(x, "calendar", calendarPath, btimePath)
			return true
		case isAnchor(name):
			text := strconv.Itoa(btimeAnchors[name]) + " /* " + name + " */"
			if p.replace(RulePackageMoves, x.Pos(), x.End(), text) {
				p.drops[btimePath] = true
			}
			return true
		case name == "MinutesOfDayUTC":
			return true // rewritten with its call
		}
	case utilsPath:
		if target := utilsMoves()[name]; target != "" {
			p.moveTo(x, path.Base(target), target, utilsPath)
		} else {
			p.skip(RuleManualSite, x.Pos(), "utils."+name+": package utils was dissolved and this symbol has no one-to-one replacement")
		}
		return true
	case exgPath:
		p.skip(RuleManualSite, x.Pos(), "exg."+name+": the process-wide exchange is gone: use s.Ins and s.Facts().Rules() for market facts",
			"s.Facts().Rules() has Tick (price step), Lot, QtyStep, MinQty, MinNotional, Multiplier, Inverse, ShortAllowed, MaxLeverage; s.Ins has Symbol, Quote, Base, Kind, Tick, Lot")
		return true
	case corePath:
		if name == "ApiClient" {
			// the caller record of OnPostApi: the author-facing type without the token
			p.replace(RulePackageMoves, x.Pos(), x.End(), p.sel("ApiCaller"))
			return true
		}
		if name == "MinStakeAmount" {
			if job := p.enclosingJob(); job != "" {
				if p.replace(RulePackageMoves, x.Pos(), x.End(), job+".Facts().Rules().MinNotional") {
					p.note(RulePackageMoves, x.Pos(), "core.MinStakeAmount (a fixed 5.5 in every market) -> the instrument's minimum notional (0 when the rule set has none): check the threshold still fits the strategy")
				}
				return true
			}
		}
		if name == "LiveMode" {
			if job := p.enclosingJob(); job != "" {
				if p.replace(RulePackageMoves, x.Pos(), x.End(), job+".IsLive()") {
					p.note(RulePackageMoves, x.Pos(), "core.LiveMode -> IsLive(): use IsRealLive() when the code meant a real-money account")
				}
				return true
			}
		}
	case factorPath, statisticsPath, runnerPath:
		return p.factorSelector(x, parent, pkg, name)
	case entryPath:
		if name == "RunCmd" {
			p.moveTo(x, "cli", cliPath, entryPath)
			return true
		}
	case bizPath:
		if name == "GetWallets" {
			for i := len(p.stack) - 1; i >= 0; i-- {
				if ifs, isIf := p.stack[i].(*ast.IfStmt); isIf {
					if _, _, match := p.walletIfParts(ifs); match && walletCall(ifs) == ast.Node(x) {
						return true // rewritten with its statement
					}
				}
			}
		}
		if name == "ProcessJobOrders" {
			p.moveTo(x, "orders", ordersPath, bizPath)
			return true
		}
	case ormPath:
		switch name {
		case "GetExSymbolCur":
			if call, isCall := parent.(*ast.CallExpr); isCall && call.Fun == ast.Expr(x) && len(call.Args) == 1 && p.enclosingJob() != "" {
				return true // rewritten with its call
			}
		case "ExSymbol":
			// the type was renamed; its fields Exchange, ExgReal and Market are gone and reported where read
			if p.replace(RulePackageMoves, x.Sel.Pos(), x.Sel.End(), "Instrument") {
				p.note(RulePackageMoves, x.Pos(), "orm.ExSymbol -> orm.Instrument: the fields Exchange, ExgReal and Market are gone from it (Scope, Asset, Kind)")
			}
			return true
		}
	case stratPath:
		if kitTypes[name] {
			kit, key := p.pkg(kitPath)
			if p.replace(RuleKitFuncs, x.X.Pos(), x.X.End(), kit) {
				p.need(key)
			}
			return true
		}
		if name == "StratMake" {
			if !p.isStratMakeAssign(parent, stack) {
				p.skip(RuleManualSite, x.Pos(), "strat.StratMake is gone: register with strat.RegisterStrategy(name, factory)")
			}
			return true
		}
	}
	if why := removedAPIs[path.Base(pkg)+"."+name]; why != "" {
		p.skip(RuleManualSite, x.Pos(), id(x.X)+"."+name+": "+why, removedSuggest[path.Base(pkg)+"."+name])
		return true
	}
	return false
}

// kitTypes are the option and result types of the kit helpers that used to be declared in package strat.
var kitTypes = map[string]bool{"OpeningRangeOptions": true, "OpeningRangeSnapshot": true}

// enclosingJob is the name of the nearest enclosing function parameter of type *strat.StratJob, or "".
func (p *pass) enclosingJob() string {
	for i := len(p.stack) - 1; i >= 0; i-- {
		var params *ast.FieldList
		switch f := p.stack[i].(type) {
		case *ast.FuncLit:
			params = f.Type.Params
		case *ast.FuncDecl:
			params = f.Type.Params
		default:
			continue
		}
		for _, field := range params.List {
			star, ok := field.Type.(*ast.StarExpr)
			if !ok || !p.isStrat(star.X, "StratJob") {
				continue
			}
			for _, n := range field.Names {
				if n.Name != "_" {
					return n.Name
				}
			}
		}
	}
	return ""
}

// apiCallerGone are the fields of the old core.ApiClient that strat.ApiCaller does not carry.
var apiCallerGone = map[string]string{
	"Token":     "strat.ApiCaller carries no token: the API token of the call stays in the web layer; identify the caller by User",
	"IP":        "strat.ApiCaller carries no client address: restrict callers with api_server allow_ips / the user's allow_ips",
	"UserAgent": "strat.ApiCaller carries no client user agent",
}

// apiCallerField handles `client.Field` where client is the caller parameter of OnPostApi: AccRoles is renamed,
// the fields that are gone are reported.
func (p *pass) apiCallerField(x *ast.SelectorExpr) bool {
	name, ok := x.X.(*ast.Ident)
	if !ok || !p.isApiClientParam(name.Name) {
		return false
	}
	switch field := x.Sel.Name; {
	case field == "AccRoles":
		if p.replace(RulePackageMoves, x.Sel.Pos(), x.Sel.End(), "Roles") {
			p.note(RulePackageMoves, x.Pos(), "AccRoles -> Roles: it lists the caller's role only on the accounts of the jobs passed to the callback")
		}
	case apiCallerGone[field] != "":
		p.skip(RuleManualSite, x.Pos(), name.Name+"."+field+": "+apiCallerGone[field])
	}
	return true
}

// isApiClientParam reports whether name is the caller parameter (*core.ApiClient, *strat.ApiCaller) of an enclosing
// function.
func (p *pass) isApiClientParam(name string) bool {
	for i := len(p.stack) - 1; i >= 0; i-- {
		var params *ast.FieldList
		switch f := p.stack[i].(type) {
		case *ast.FuncLit:
			params = f.Type.Params
		case *ast.FuncDecl:
			params = f.Type.Params
		default:
			continue
		}
		for _, field := range params.List {
			star, ok := field.Type.(*ast.StarExpr)
			if !ok {
				continue
			}
			// the old type, or the new one once the pass that rewrote it has run (the sites of the gone fields
			// are reported on the migrated file)
			sel, ok := star.X.(*ast.SelectorExpr)
			if !ok || !(p.pkgOf(sel.X) == corePath && sel.Sel.Name == "ApiClient" || p.isStrat(star.X, "ApiCaller")) {
				continue
			}
			for _, n := range field.Names {
				if n.Name == name {
					return true
				}
			}
		}
	}
	return false
}

func isAnchor(name string) bool { _, ok := btimeAnchors[name]; return ok }

func id(e ast.Expr) string {
	if i, ok := e.(*ast.Ident); ok {
		return i.Name
	}
	return ""
}

// moveTo replaces the package qualifier of x with the new package name and queues its import.
func (p *pass) moveTo(x *ast.SelectorExpr, name, newPath, oldPath string) {
	local, key := p.pkg(newPath)
	_ = name // the package name is the last element of newPath
	if p.replace(RulePackageMoves, x.X.Pos(), x.X.End(), local) {
		p.need(key)
		p.drops[oldPath] = true
	}
}

func (p *pass) isStratMakeAssign(parent ast.Node, stack []ast.Node) bool {
	idx, ok := parent.(*ast.IndexExpr)
	if !ok || len(stack) < 3 {
		return false
	}
	as, ok := stack[len(stack)-3].(*ast.AssignStmt)
	return ok && len(as.Lhs) == 1 && as.Lhs[0] == ast.Expr(idx) && len(as.Rhs) == 1 && as.Tok == token.ASSIGN
}

// packageCall handles the calls of the moved package functions whose arguments change.
func (p *pass) packageCall(x *ast.CallExpr) {
	sel, ok := x.Fun.(*ast.SelectorExpr)
	if !ok {
		return
	}
	if p.pkgOf(sel.X) == ormPath && sel.Sel.Name == "GetExSymbolCur" && len(x.Args) == 1 {
		if job := p.enclosingJob(); job != "" {
			text := "func() (*" + p.text(sel.X) + ".Instrument, error) {\nins := " + job + ".Feeds().Ref(" + p.text(x.Args[0]) + `, "").Ins
if ins == nil || ins.ID == 0 {
return nil, errors.New("symbol is not in the catalog")
}
return ins, nil
}()`
			if p.replace(RulePackageMoves, x.Pos(), x.End(), text) {
				p.need("errors")
				p.note(RulePackageMoves, x.Pos(), "orm.GetExSymbolCur -> the job's reference lookup (Feeds().Ref(...).Ins): a symbol the job cannot resolve (no catalog entry) is an error as before; to subscribe a symbol directly use s.Feeds().Ref(symbol, tf, warmup) in OnDataSubs")
			}
		}
		return
	}
	if p.pkgOf(sel.X) == btimePath && sel.Sel.Name == "MinutesOfDayUTC" && len(x.Args) == 1 {
		cal, key := p.pkg(calendarPath)
		if p.replace(RulePackageMoves, x.Pos(), x.End(), cal+".MinutesIntoSession("+p.text(x.Args[0])+", 0)") {
			p.need(key)
			p.drops[btimePath] = true
		}
		return
	}
	if p.isJob(sel.X) {
		if p.stakeAmount(x, sel.Sel.Name) {
			return
		}
		if why := manualJobMethods[sel.Sel.Name]; why != "" {
			p.skip(RuleManualSite, x.Pos(), sel.Sel.Name+": "+why, manualJobMethodSuggest[sel.Sel.Name])
		}
		return
	}
	// s.Strat.GetStakeAmount(s)
	if inner, ok := sel.X.(*ast.SelectorExpr); ok && inner.Sel.Name == "Strat" && p.isJob(inner.X) {
		if p.stakeAmount(x, sel.Sel.Name) {
			return
		}
		if why := manualJobMethods[sel.Sel.Name]; why != "" {
			p.skip(RuleManualSite, x.Pos(), sel.Sel.Name+": "+why, manualJobMethodSuggest[sel.Sel.Name])
		}
	}
}

// assignStratMake rewrites `strat.StratMake[name] = factory` to strat.RegisterStrategy(name, factory).
func (p *pass) assignStratMake(x *ast.AssignStmt) {
	if len(x.Lhs) != 1 || len(x.Rhs) != 1 || x.Tok != token.ASSIGN {
		return
	}
	idx, ok := x.Lhs[0].(*ast.IndexExpr)
	if !ok || !p.isStrat(idx.X, "StratMake") {
		return
	}
	p.replace(RulePackageMoves, x.Pos(), x.End(), p.sel("RegisterStrategy")+"("+p.text(idx.Index)+", "+p.text(x.Rhs[0])+")")
}

// dataSubLit renames the ExSymbol key of a strat.DataSub literal to Ins.
func (p *pass) dataSubLit(lit *ast.CompositeLit) {
	if kv := findKV(lit, "ExSymbol"); kv != nil {
		p.replace(RuleDataSubFields, kv.Key.Pos(), kv.Key.End(), "Ins")
	}
}

// jobEnvMap handles `map[string]*strat.JobEnv`: the jobs of OnBatchInfos are keyed by sid (int32) now. The key type
// is changed when the map is a function parameter whose body never reads a key (it ranges over the values or
// takes the length); any other use is a manual site.
func (p *pass) jobEnvMap(t *ast.MapType) {
	key, ok := t.Key.(*ast.Ident)
	star, isStar := t.Value.(*ast.StarExpr)
	if !ok || key.Name != "string" || !isStar || !p.isStrat(star.X, "JobEnv") {
		return
	}
	const why = "jobs are keyed by sid (int32), not by symbol: change the key type and look symbols up through JobEnv"
	names := p.paramNamesOf(t)
	if len(names) == 0 {
		p.skip(RuleManualSite, t.Pos(), why, "map[int32]*"+p.sel("JobEnv"))
		return
	}
	body := p.bodyOfParam(t)
	for _, name := range names {
		if body == nil || p.readsMapKeys(body, name) {
			p.skip(RuleManualSite, t.Pos(), why, "map[int32]*"+p.sel("JobEnv"))
			return
		}
	}
	if p.replace(RulePackageMoves, key.Pos(), key.End(), "int32") {
		p.note(RulePackageMoves, t.Pos(), "OnBatchInfos jobs are keyed by sid (int32); the body only uses the values, so only the key type changed")
	}
}

// paramNamesOf returns the names of the function parameter field whose type is t ("_" excluded).
func (p *pass) paramNamesOf(t ast.Expr) []string {
	n := len(p.stack)
	if n < 4 {
		return nil
	}
	field, ok := p.stack[n-2].(*ast.Field)
	if !ok || field.Type != t {
		return nil
	}
	if _, ok := p.stack[n-3].(*ast.FieldList); !ok {
		return nil
	}
	if _, ok := p.stack[n-4].(*ast.FuncType); !ok {
		return nil
	}
	var names []string
	for _, id := range field.Names {
		if id.Name != "_" {
			names = append(names, id.Name)
		}
	}
	return names
}

// bodyOfParam is the body of the function whose parameter list holds the type at the top of the stack.
func (p *pass) bodyOfParam(t ast.Expr) *ast.BlockStmt {
	n := len(p.stack)
	if n < 5 {
		return nil
	}
	switch f := p.stack[n-5].(type) {
	case *ast.FuncLit:
		return f.Body
	case *ast.FuncDecl:
		return f.Body
	}
	return nil
}

// readsMapKeys reports whether body uses the map `name` in any way other than ranging over its values
// (`for _, v := range m` / `for range m`) or len(m).
func (p *pass) readsMapKeys(body *ast.BlockStmt, name string) bool {
	reads := false
	var stack []ast.Node
	ast.Inspect(body, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		var parent ast.Node
		if len(stack) > 0 {
			parent = stack[len(stack)-1]
		}
		stack = append(stack, n)
		id, ok := n.(*ast.Ident)
		if !ok || id.Name != name {
			return true
		}
		switch par := parent.(type) {
		case *ast.RangeStmt:
			if par.X == ast.Expr(id) {
				if k, isID := par.Key.(*ast.Ident); par.Key == nil || isID && k.Name == "_" {
					return true
				}
			}
		case *ast.CallExpr:
			if f, isID := par.Fun.(*ast.Ident); isID && f.Name == "len" {
				return true
			}
		}
		reads = true
		return true
	})
	return reads
}

// walletCall is the `biz.GetWallets` selector of an if statement's init, or nil.
func walletCall(x *ast.IfStmt) ast.Node {
	init, ok := x.Init.(*ast.AssignStmt)
	if !ok || len(init.Rhs) != 1 {
		return nil
	}
	call, ok := init.Rhs[0].(*ast.CallExpr)
	if !ok {
		return nil
	}
	return call.Fun
}

// walletIfParts matches
//
//	if w := biz.GetWallets(acct); w != nil { lhs = w.TotalLegal(nil, true) }
//
// and returns the job name and the assigned expression text.
func (p *pass) walletIfParts(x *ast.IfStmt) (job, lhs string, ok bool) {
	init, isAssign := x.Init.(*ast.AssignStmt)
	if !isAssign || init.Tok != token.DEFINE || len(init.Lhs) != 1 || len(init.Rhs) != 1 || x.Else != nil {
		return "", "", false
	}
	w, isID := init.Lhs[0].(*ast.Ident)
	call, isCall := init.Rhs[0].(*ast.CallExpr)
	if !isID || !isCall || len(call.Args) != 1 {
		return "", "", false
	}
	if sel, isSel := call.Fun.(*ast.SelectorExpr); !isSel || sel.Sel.Name != "GetWallets" || p.pkgOf(sel.X) != bizPath {
		return "", "", false
	}
	cond, isBin := x.Cond.(*ast.BinaryExpr)
	if !isBin || cond.Op != token.NEQ {
		return "", "", false
	}
	if l, isL := cond.X.(*ast.Ident); !isL || l.Name != w.Name || !isNilIdent(cond.Y) {
		return "", "", false
	}
	if len(x.Body.List) != 1 {
		return "", "", false
	}
	set, isSet := x.Body.List[0].(*ast.AssignStmt)
	if !isSet || set.Tok != token.ASSIGN || len(set.Lhs) != 1 || len(set.Rhs) != 1 {
		return "", "", false
	}
	tl, isTL := set.Rhs[0].(*ast.CallExpr)
	if !isTL || len(tl.Args) != 2 || !isNilIdent(tl.Args[0]) {
		return "", "", false
	}
	if b, isBool := boolIdent(tl.Args[1]); !isBool || !b {
		return "", "", false
	}
	tsel, isTSel := tl.Fun.(*ast.SelectorExpr)
	if !isTSel || tsel.Sel.Name != "TotalLegal" {
		return "", "", false
	}
	if recv, isR := tsel.X.(*ast.Ident); !isR || recv.Name != w.Name {
		return "", "", false
	}
	job = p.enclosingJob()
	if job == "" {
		return "", "", false
	}
	return job, p.text(set.Lhs[0]), true
}

// walletIf rewrites the wallet-equity lookup to the job's wallet view: Wallet().Equity() is the account equity
// including unrealized profit, which is what TotalLegal(nil, true) was.
func (p *pass) walletIf(x *ast.IfStmt) {
	if job, lhs, ok := p.walletIfParts(x); ok {
		if p.replace(RulePackageMoves, x.Pos(), x.End(), lhs+" = "+job+".Wallet().Equity()") {
			p.drops[bizPath] = true
		}
	}
}
