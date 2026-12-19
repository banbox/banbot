package migrate

import (
	"go/ast"
	"go/token"
	"reflect"
	"strconv"
	"strings"

	"github.com/banbox/banbot/strat"
)

// Rule ids. Each mechanical row of the migration tables maps to one of them (see rows.go).
const (
	RuleStratLiteral   = "tradestrat-literal-split"
	RuleRefineTF       = "refine-tf"
	RuleOnDataPointer  = "ondata-event-pointer"
	RuleEnterLiteral   = "enter-req-to-options"
	RuleExitLiteral    = "exit-req-to-options"
	RuleKitFuncs       = "kit-functions"
	RuleEngineMethods  = "engine-methods"
	RuleEngineTypes    = "engine-types"
	RuleSDKHelpers     = "sdk-helpers"
	RuleFacet          = "facet-methods"
	RuleSide           = "side-typed-queries"
	RuleJobFields      = "job-fields"
	RuleJobFlagWrites  = "job-flag-writes"
	RuleFactorMoves    = "factor-moves"
	RuleBatchFlags     = "batch-flags"
	RuleOnStratExit    = "on-strat-exit"
	RuleOnPairInfos    = "on-pair-infos"
	RuleWsSubs         = "ws-subs"
	RuleCheckExit      = "on-check-exit"
	RuleManualSite     = "manual"
	legacyHandlerNames = "OnInfoBar OnWsTrades OnWsDepth OnWsKline OnWsData OnPairInfos OnStratExit"
)

func fieldSet(v any) map[string]bool {
	out := map[string]bool{}
	t := reflect.TypeOf(v)
	for i := range t.NumField() {
		out[t.Field(i).Name] = true
	}
	return out
}

var (
	specFields = func() map[string]bool {
		m := fieldSet(strat.Spec{})
		m["BatchInOut"], m["BatchInfo"], m["WsSubs"] = true, true, true
		return m
	}()
	handlerFields = func() map[string]bool {
		m := fieldSet(strat.Handlers{})
		for _, n := range strings.Fields(legacyHandlerNames) {
			m[n] = true
		}
		m["OnBatchJobs"], m["OnBatchInfos"] = true, true
		return m
	}()
)

func (p *pass) isLit(lit *ast.CompositeLit, name string) bool {
	return lit.Type != nil && p.isStrat(lit.Type, name)
}

// isDataSubList reports a []strat.DataSub or []*strat.DataSub literal.
func (p *pass) isDataSubList(lit *ast.CompositeLit) bool {
	arr, ok := lit.Type.(*ast.ArrayType)
	if !ok {
		return false
	}
	elem := arr.Elt
	if star, isStar := elem.(*ast.StarExpr); isStar {
		elem = star.X
	}
	return p.isStrat(elem, "DataSub")
}

func findKV(lit *ast.CompositeLit, key string) *ast.KeyValueExpr {
	if lit == nil {
		return nil
	}
	for _, el := range lit.Elts {
		if kv, ok := el.(*ast.KeyValueExpr); ok {
			if id, ok := kv.Key.(*ast.Ident); ok && id.Name == key {
				return kv
			}
		}
	}
	return nil
}

func kvLit(kv *ast.KeyValueExpr) *ast.CompositeLit {
	if kv == nil {
		return nil
	}
	lit, _ := kv.Value.(*ast.CompositeLit)
	return lit
}

func boolIdent(e ast.Expr) (val, ok bool) {
	id, isID := e.(*ast.Ident)
	if !isID || (id.Name != "true" && id.Name != "false") {
		return false, false
	}
	return id.Name == "true", true
}

func (p *pass) compositeLit(lit *ast.CompositeLit) {
	switch {
	case p.isLit(lit, "TradeStrat"):
		p.tradeStrat(lit)
	case p.isLit(lit, "Spec"):
		if kv := findKV(lit, "RefineTF"); kv != nil {
			p.refineTF(kv)
		}
	case p.isLit(lit, "DataSub"):
		p.dataSubLit(lit)
	case p.isDataSubList(lit):
		for _, el := range lit.Elts { // []*strat.DataSub{{ExSymbol: x}}: the element type is elided
			if c, ok := el.(*ast.CompositeLit); ok && c.Type == nil {
				p.dataSubLit(c)
			}
		}
	case p.isLit(lit, "WsSub"), p.isLit(lit, "PairSub"):
		p.skip(RuleManualSite, lit.Pos(), "strat."+lit.Type.(*ast.SelectorExpr).Sel.Name+" values: use s.Feeds().Ws / s.Feeds().Ref")
	}
}

// tradeStrat splits a flat v0.9.6 literal into Spec and Handlers, or applies the cross-literal rules to a split one.
func (p *pass) tradeStrat(lit *ast.CompositeLit) {
	if findKV(lit, "Spec") != nil || findKV(lit, "Handlers") != nil {
		p.splitLiteral(lit)
		return
	}
	type segment struct{ name, text string }
	var specEls, handlerEls, rest []segment
	flags := map[string]bool{}
	prev := lit.Lbrace + 1
	for _, el := range lit.Elts {
		kv, ok := el.(*ast.KeyValueExpr)
		id, isID := ast.Expr(nil), false
		if ok {
			id = kv.Key
			_, isID = id.(*ast.Ident)
		}
		if !ok || !isID {
			p.skip(RuleStratLiteral, el.Pos(), "unkeyed element in a TradeStrat literal")
			return
		}
		name := kv.Key.(*ast.Ident).Name
		text := string(p.src[p.off(prev):p.off(el.End())])
		if trimmed := strings.TrimLeft(text, " \t\r\n"); strings.HasPrefix(trimmed, ",") {
			text = trimmed[1:]
		}
		prev = el.End()
		seg := segment{name, text}
		switch {
		case name == "BatchInOut" || name == "BatchInfo":
			on, isBool := boolIdent(kv.Value)
			if !isBool {
				p.skip(RuleBatchFlags, kv.Pos(), name+" is not a literal bool")
				return
			}
			flags[name] = on // the field is gone: batch mode follows the callback
			p.applied = append(p.applied, Item{Rule: RuleBatchFlags, Line: p.line(kv.Pos()), off: p.off(kv.Pos())})
		case specFields[name]:
			specEls = append(specEls, seg)
		case handlerFields[name]:
			handlerEls = append(handlerEls, seg)
		default:
			rest = append(rest, seg)
		}
	}
	// A callback whose flag is absent or false never ran in the old API: drop it.
	dropHandler := map[string]string{"OnBatchJobs": "BatchInOut", "OnBatchInfos": "BatchInfo"}
	kept := handlerEls[:0]
	for _, h := range handlerEls {
		if flag, isBatch := dropHandler[h.name]; isBatch && !flags[flag] {
			p.applied = append(p.applied, Item{Rule: RuleBatchFlags, Line: p.line(lit.Pos()), off: p.off(lit.Pos())})
			continue
		}
		kept = append(kept, h)
	}
	handlerEls = kept
	if len(specEls)+len(handlerEls) == 0 && len(flags) == 0 {
		return
	}
	body := func(parts []segment) string {
		texts := make([]string, len(parts))
		for i, part := range parts {
			texts[i] = part.text
		}
		return strings.Join(texts, ",") + ","
	}
	var sb strings.Builder
	if len(specEls) > 0 {
		sb.WriteString("\nSpec: " + p.sel("Spec") + "{" + body(specEls) + "\n},")
	}
	if len(handlerEls) > 0 {
		sb.WriteString("\nHandlers: " + p.sel("Handlers") + "{" + body(handlerEls) + "\n},")
	}
	if len(rest) > 0 {
		sb.WriteString(body(rest))
	}
	sb.WriteString("\n")
	p.replace(RuleStratLiteral, lit.Lbrace+1, lit.Rbrace, sb.String())
}

func (p *pass) splitLiteral(lit *ast.CompositeLit) {
	spec, handlers := kvLit(findKV(lit, "Spec")), kvLit(findKV(lit, "Handlers"))
	p.batchFlags(spec, handlers, "BatchInOut", "OnBatchJobs")
	p.batchFlags(spec, handlers, "BatchInfo", "OnBatchInfos")
	if handlers == nil {
		return
	}
	p.onStratExit(handlers)
	p.onPairInfos(handlers)
	p.wsSubs(lit, spec, handlers)
	p.wsHandlerMerge(handlers)
}

// batchFlags handles a Spec literal that still carries the removed flag: the flag is deleted, and a callback
// the flag did not enable never ran, so it goes too. A split literal without the flag is current code.
func (p *pass) batchFlags(spec, handlers *ast.CompositeLit, flag, handler string) {
	kv := findKV(spec, flag)
	if kv == nil {
		return
	}
	on, ok := boolIdent(kv.Value)
	if !ok {
		p.skip(RuleBatchFlags, kv.Pos(), flag+" is not a literal bool")
		return
	}
	p.remove(RuleBatchFlags, kv)
	if hk := findKV(handlers, handler); hk != nil && !on {
		p.remove(RuleBatchFlags, hk)
	}
}

func (p *pass) refineTF(kv *ast.KeyValueExpr) {
	lit, ok := kv.Value.(*ast.BasicLit)
	if id, isID := kv.Value.(*ast.Ident); isID && !ok {
		if c := p.fileConst(id.Name); c != nil && p.refineText(c, id) {
			return // a package-level constant with a literal value: the option is picked from the literal's kind
		}
	}
	if !ok {
		if call, isCall := kv.Value.(*ast.CallExpr); isCall && strings.HasPrefix(p.text(call.Fun), p.sel("Refine")) {
			return
		}
		p.skip(RuleRefineTF, kv.Pos(), "RefineTF is not a literal")
		return
	}
	var text string
	switch lit.Kind {
	case token.INT:
		text = p.sel("RefineSplit") + "(" + lit.Value + ")"
	case token.STRING:
		val, _ := strconv.Unquote(lit.Value)
		if a, b, found := strings.Cut(val, "-"); found {
			if _, e1 := strconv.Atoi(a); e1 == nil {
				if _, e2 := strconv.Atoi(b); e2 == nil {
					text = p.sel("RefineRange") + "(" + a + ", " + b + ")"
					break
				}
			}
		}
		text = p.sel("RefineTo") + "(" + lit.Value + ")"
	default:
		return
	}
	p.replace(RuleRefineTF, kv.Value.Pos(), kv.Value.End(), text)
}

func (p *pass) keyValue(kv *ast.KeyValueExpr, parent ast.Node) {
	lit, ok := parent.(*ast.CompositeLit)
	if !ok {
		return
	}
	id, ok := kv.Key.(*ast.Ident)
	if !ok {
		return
	}
	switch {
	case p.isLit(lit, "Handlers") && id.Name == "OnData":
		// every callback inside OnData (also the Main/Info of strat.RouteData) takes *DataEvent
		ast.Inspect(kv.Value, func(n ast.Node) bool {
			if fn, ok := n.(*ast.FuncLit); ok && fn.Type.Params != nil && len(fn.Type.Params.List) >= 2 {
				last := fn.Type.Params.List[len(fn.Type.Params.List)-1]
				if p.isStrat(last.Type, "DataEvent") {
					p.replace(RuleOnDataPointer, last.Type.Pos(), last.Type.Pos(), "*")
				}
			}
			return true
		})
	case p.isLit(lit, "Handlers") && id.Name == "OnCheckExit":
		p.onCheckExit(kv)
	}
}

// onStratExit: OnStratExit -> OnShutDown (runs once per job now).
func (p *pass) onStratExit(handlers *ast.CompositeLit) {
	kv := findKV(handlers, "OnStratExit")
	if kv == nil {
		return
	}
	if findKV(handlers, "OnShutDown") != nil {
		p.skip(RuleOnStratExit, kv.Pos(), "OnShutDown also set: merge both bodies by hand")
		return
	}
	var text string
	switch fn := kv.Value.(type) {
	case *ast.FuncLit:
		if len(fn.Type.Params.List) != 0 {
			p.skip(RuleOnStratExit, kv.Pos(), "unexpected OnStratExit parameters")
			return
		}
		text = "OnShutDown: func(_ *" + p.sel("StratJob") + ")" + p.text(fn.Body)
	case *ast.Ident, *ast.SelectorExpr:
		text = "OnShutDown: func(_ *" + p.sel("StratJob") + ") { " + p.text(fn) + "() }"
	default:
		p.skip(RuleOnStratExit, kv.Pos(), "OnStratExit value is not a function literal or name")
		return
	}
	if p.replace(RuleOnStratExit, kv.Pos(), kv.End(), text) {
		p.note(RuleOnStratExit, kv.Pos(), "OnShutDown runs once per job instead of once per strategy: check the body is idempotent")
	}
}

func (p *pass) jobParam(fn *ast.FuncLit) string {
	if fn.Type.Params != nil && len(fn.Type.Params.List) > 0 && len(fn.Type.Params.List[0].Names) > 0 {
		if name := fn.Type.Params.List[0].Names[0].Name; name != "_" {
			return name
		}
	}
	return "s"
}

func (p *pass) dataSubsFunc(job string, calls []string) string {
	t := p.sel("StratJob")
	return "func(" + job + " *" + t + ") []*" + p.sel("DataSub") + " {\nreturn []*" + p.sel("DataSub") + "{\n" +
		strings.Join(calls, ",\n") + ",\n}\n}"
}

func (p *pass) onPairInfos(handlers *ast.CompositeLit) {
	kv := findKV(handlers, "OnPairInfos")
	if kv == nil {
		return
	}
	if isNilIdent(kv.Value) {
		p.remove(RuleOnPairInfos, kv) // an explicit nil subscribes nothing
		return
	}
	if findKV(handlers, "OnDataSubs") != nil {
		p.skip(RuleOnPairInfos, kv.Pos(), "OnDataSubs also set: append the Ref subscriptions to it by hand")
		return
	}
	fn, ok := kv.Value.(*ast.FuncLit)
	if !ok || len(fn.Body.List) != 1 {
		p.skip(RuleOnPairInfos, kv.Pos(), "OnPairInfos body is not a single return of a PairSub list")
		return
	}
	ret, ok := fn.Body.List[0].(*ast.ReturnStmt)
	if !ok || len(ret.Results) != 1 {
		p.skip(RuleOnPairInfos, kv.Pos(), "OnPairInfos body is not a single return of a PairSub list")
		return
	}
	list, ok := ret.Results[0].(*ast.CompositeLit)
	if !ok {
		p.skip(RuleOnPairInfos, kv.Pos(), "OnPairInfos does not return a literal list")
		return
	}
	job := p.jobParam(fn)
	var calls []string
	for _, el := range list.Elts {
		if u, isU := el.(*ast.UnaryExpr); isU {
			el = u.X
		}
		item, isLit := el.(*ast.CompositeLit)
		if !isLit {
			p.skip(RuleOnPairInfos, kv.Pos(), "PairSub element is not a literal")
			return
		}
		var pair, tf, warm, market string
		for _, f := range item.Elts {
			fkv, isKV := f.(*ast.KeyValueExpr)
			if !isKV {
				p.skip(RuleOnPairInfos, kv.Pos(), "unkeyed PairSub")
				return
			}
			switch fkv.Key.(*ast.Ident).Name {
			case "Pair":
				pair = p.text(fkv.Value)
			case "TimeFrame":
				tf = p.text(fkv.Value)
			case "WarmupNum":
				warm = p.text(fkv.Value)
			case "Market":
				market = p.text(fkv.Value)
			default:
				p.skip(RuleOnPairInfos, kv.Pos(), "unknown PairSub field")
				return
			}
		}
		if pair == "" || tf == "" {
			p.skip(RuleOnPairInfos, kv.Pos(), "PairSub without Pair or TimeFrame")
			return
		}
		if warm == "" {
			warm = "0"
		}
		if market != "" {
			pair = market + ` + "@" + ` + pair
		}
		calls = append(calls, job+".Feeds().Ref("+pair+", "+tf+", "+warm+")")
	}
	p.replace(RuleOnPairInfos, kv.Pos(), kv.End(), "OnDataSubs: "+p.dataSubsFunc(job, calls))
}

var wsKinds = map[string]string{"WsSubTrade": "WsTrade", "WsSubDepth": "WsDepth", "WsSubKLine": "WsKline"}

// wsKindValues are the values of the core.WsSub* constants, for sources that spelled the kind as a string literal.
var wsKindValues = map[string]string{`"trade"`: "WsTrade", `"depth"`: "WsDepth", `"uohlcv"`: "WsKline"}

func isNilIdent(e ast.Expr) bool {
	id, ok := e.(*ast.Ident)
	return ok && id.Name == "nil"
}

// wsKindOf maps the key of a WsSubs entry (core.WsSub* or its string value) to the strat.Ws* constant name.
func wsKindOf(e ast.Expr) string {
	switch k := e.(type) {
	case *ast.SelectorExpr:
		return wsKinds[k.Sel.Name]
	case *ast.BasicLit:
		return wsKindValues[k.Value]
	}
	return ""
}

func (p *pass) wsSubs(strategy, spec, handlers *ast.CompositeLit) {
	kv := findKV(spec, "WsSubs")
	if kv == nil {
		return
	}
	if isNilIdent(kv.Value) {
		if specKV := findKV(strategy, "Spec"); len(spec.Elts) == 1 && specKV != nil {
			p.remove(RuleWsSubs, specKV)
		} else {
			p.remove(RuleWsSubs, kv)
		}
		return
	}
	if findKV(handlers, "OnDataSubs") != nil || findKV(handlers, "OnPairInfos") != nil {
		p.skip(RuleWsSubs, kv.Pos(), "OnDataSubs exists: add s.Feeds().Ws(kind, pair) to it by hand")
		return
	}
	lit, ok := kv.Value.(*ast.CompositeLit)
	if !ok {
		p.skip(RuleWsSubs, kv.Pos(), "WsSubs is not a literal")
		return
	}
	var calls []string
	for _, el := range lit.Elts {
		switch e := el.(type) {
		case *ast.KeyValueExpr: // map[string]string{core.WsSubTrade: "_cur_"}
			kind := wsKindOf(e.Key)
			val, isStr := e.Value.(*ast.BasicLit)
			if kind == "" || !isStr || (val.Value != `"_cur_"` && val.Value != `""`) {
				p.skip(RuleWsSubs, kv.Pos(), "WsSubs entry is not a core.WsSub* kind with the current symbol")
				return
			}
			calls = append(calls, "s.Feeds().Ws("+p.sel(kind)+`, "")`)
		case *ast.CompositeLit: // []strat.WsSub{{Kind: K, Pairs: ...}}
			kind, pairs := "", []string{`""`}
			for _, f := range e.Elts {
				fkv, isKV := f.(*ast.KeyValueExpr)
				if !isKV {
					p.skip(RuleWsSubs, kv.Pos(), "unkeyed WsSub")
					return
				}
				switch fkv.Key.(*ast.Ident).Name {
				case "Kind":
					kind = p.text(fkv.Value)
				case "Pairs":
					pl, isList := fkv.Value.(*ast.CompositeLit)
					if !isList {
						p.skip(RuleWsSubs, kv.Pos(), "WsSub.Pairs is not a literal")
						return
					}
					pairs = pairs[:0]
					for _, pe := range pl.Elts {
						if b, isB := pe.(*ast.BasicLit); isB && b.Value == `"_cur_"` {
							pairs = append(pairs, `""`)
						} else {
							pairs = append(pairs, p.text(pe))
						}
					}
					if len(pairs) == 0 {
						pairs = []string{`""`}
					}
				default:
					p.skip(RuleWsSubs, kv.Pos(), "unknown WsSub field")
					return
				}
			}
			if kind == "" {
				p.skip(RuleWsSubs, kv.Pos(), "WsSub without Kind")
				return
			}
			for _, pair := range pairs {
				calls = append(calls, "s.Feeds().Ws("+kind+", "+pair+")")
			}
		default:
			p.skip(RuleWsSubs, kv.Pos(), "unsupported WsSubs element")
			return
		}
	}
	if len(calls) == 0 {
		return
	}
	added := p.appendElem(RuleWsSubs, handlers, "OnDataSubs: "+p.dataSubsFunc("s", calls))
	if added {
		if specKV := findKV(strategy, "Spec"); len(spec.Elts) == 1 && specKV != nil {
			p.remove(RuleWsSubs, specKV) // WsSubs was the only Spec field
		} else {
			p.remove(RuleWsSubs, kv)
		}
	}
}

// appendElem adds an element at the end of a composite literal.
func (p *pass) appendElem(rule string, lit *ast.CompositeLit, elem string) bool {
	if len(lit.Elts) == 0 {
		return p.replace(rule, lit.Rbrace, lit.Rbrace, "\n"+elem+",\n")
	}
	last := lit.Elts[len(lit.Elts)-1]
	between := string(p.src[p.off(last.End()):p.off(lit.Rbrace)])
	if strings.Contains(between, ",") {
		return p.replace(rule, lit.Rbrace, lit.Rbrace, elem+",\n")
	}
	return p.replace(rule, last.End(), last.End(), ",\n"+elem+",")
}

func (p *pass) onCheckExit(kv *ast.KeyValueExpr) {
	fn, ok := kv.Value.(*ast.FuncLit)
	if !ok || !p.returnsExitReq(fn.Type) {
		return
	}
	c := &exitConv{p: p, decls: map[string]*ast.FuncDecl{}, called: map[string]int{}, done: map[*ast.BlockStmt]bool{}}
	for _, d := range p.file.Decls {
		if fd, isFn := d.(*ast.FuncDecl); isFn && fd.Recv == nil && fd.Body != nil && p.returnsExitReq(fd.Type) {
			c.decls[fd.Name.Name] = fd
		}
	}
	if !c.body(fn.Body, true) {
		return
	}
	// the package-level helpers the handler returns the result of are converted with it, provided nothing else
	// uses them (a use elsewhere expects the *ExitReq)
	for i := 0; i < len(c.queue); i++ {
		fd := c.queue[i]
		if !c.body(fd.Body, false) {
			return
		}
		res := fd.Type.Results.List[0].Type
		c.sites = append(c.sites, exitSite{res.Pos(), res.End(), "[]" + p.sel("Opt")})
	}
	for _, fd := range c.queue {
		uses := 0
		ast.Inspect(p.file, func(n ast.Node) bool {
			if id, isID := n.(*ast.Ident); isID && id.Name == fd.Name.Name && id != fd.Name {
				uses++
			}
			return true
		})
		if uses != c.called[fd.Name.Name] {
			p.skip(RuleCheckExit, fd.Pos(), fd.Name.Name+" returns an ExitReq to OnCheckExit but is also used elsewhere: change its callers by hand")
			return
		}
	}
	for _, cl := range c.lits {
		if p.convertedExit == nil {
			p.convertedExit = map[*ast.FuncLit]bool{}
		}
		p.convertedExit[cl] = true
	}
	for _, s := range c.sites {
		p.replace(RuleCheckExit, s.from, s.to, s.text)
	}
	res := fn.Type.Results.List[0].Type
	p.replace(RuleCheckExit, res.Pos(), res.End(), "[]"+p.sel("Opt"))
}

type exitSite struct {
	from, to token.Pos
	text     string
}

// exitConv collects the rewrites of an OnCheckExit handler: its returns, the local closures `name := func(...)
// *strat.ExitReq` declared directly in a converted body, and the package-level functions it returns the result of.
type exitConv struct {
	p      *pass
	decls  map[string]*ast.FuncDecl
	called map[string]int
	done   map[*ast.BlockStmt]bool
	queue  []*ast.FuncDecl
	lits   []*ast.FuncLit
	sites  []exitSite
}

// body converts the returns of one function body and of the closures declared in it.
func (c *exitConv) body(body *ast.BlockStmt, handler bool) bool {
	if c.done[body] {
		return true
	}
	c.done[body] = true
	closures := map[string]bool{}
	for _, st := range body.List {
		as, isAs := st.(*ast.AssignStmt)
		if !isAs || as.Tok != token.DEFINE || len(as.Lhs) != 1 || len(as.Rhs) != 1 {
			continue
		}
		id, isID := as.Lhs[0].(*ast.Ident)
		cl, isFn := as.Rhs[0].(*ast.FuncLit)
		if !isID || !isFn || !c.p.returnsExitReq(cl.Type) {
			continue
		}
		if !c.body(cl.Body, false) {
			return false
		}
		closures[id.Name] = true
		c.lits = append(c.lits, cl)
		t := cl.Type.Results.List[0].Type
		c.sites = append(c.sites, exitSite{t.Pos(), t.End(), "[]" + c.p.sel("Opt")})
	}
	return c.returns(body, closures)
}

// returns converts the return statements of a body (not of the function literals nested in it): nil stays, an
// &ExitReq literal becomes a []strat.Opt literal, a call of a converted closure or package function stays.
// Anything else is reported and fails the conversion.
func (c *exitConv) returns(body *ast.BlockStmt, closures map[string]bool) (okAll bool) {
	p := c.p
	okAll = true
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncLit:
			return false
		case *ast.ReturnStmt:
			if len(x.Results) != 1 {
				okAll = false
				return false
			}
			if id, isID := x.Results[0].(*ast.Ident); isID && id.Name == "nil" {
				return false
			}
			if call, isCall := x.Results[0].(*ast.CallExpr); isCall {
				if id, isID := call.Fun.(*ast.Ident); isID {
					if closures[id.Name] {
						return false
					}
					if fd := c.decls[id.Name]; fd != nil {
						c.called[id.Name]++
						queued := false
						for _, q := range c.queue {
							queued = queued || q == fd
						}
						if !queued {
							c.queue = append(c.queue, fd)
						}
						return false
					}
				}
			}
			u, isU := x.Results[0].(*ast.UnaryExpr)
			var lit *ast.CompositeLit
			if isU {
				lit, _ = u.X.(*ast.CompositeLit)
			}
			if lit == nil || !p.isLit(lit, "ExitReq") {
				okAll = false
				p.skip(RuleCheckExit, x.Pos(), "OnCheckExit returns something other than an ExitReq literal or nil")
				return false
			}
			opts, _, ok, why := p.exitOpts(lit, false)
			if !ok {
				okAll = false
				p.skip(RuleCheckExit, x.Pos(), why)
				return false
			}
			c.sites = append(c.sites, exitSite{u.Pos(), u.End(), "[]" + p.sel("Opt") + "{" + strings.Join(opts, ", ") + "}"})
		}
		return true
	})
	return okAll
}

// returnsExitReq reports a function type whose only result is *strat.ExitReq.
func (p *pass) returnsExitReq(ft *ast.FuncType) bool {
	if ft.Results == nil || len(ft.Results.List) != 1 {
		return false
	}
	star, ok := ft.Results.List[0].Type.(*ast.StarExpr)
	return ok && p.isStrat(star.X, "ExitReq")
}

// eventParam makes the event of a `func(s *strat.StratJob, ..., ev strat.DataEvent)` callback or helper a
// pointer (the shape of the OnData callbacks, named or literal).
func (p *pass) eventParam(ft *ast.FuncType) {
	if ft.Params == nil || len(ft.Params.List) < 2 {
		return
	}
	first, last := ft.Params.List[0], ft.Params.List[len(ft.Params.List)-1]
	star, ok := first.Type.(*ast.StarExpr)
	if !ok || !p.isStrat(star.X, "StratJob") || !p.isStrat(last.Type, "DataEvent") {
		return
	}
	p.replace(RuleOnDataPointer, last.Type.Pos(), last.Type.Pos(), "*")
}

// fileConst returns the literal value of a package-level const or var `name = <literal>` of the file.
func (p *pass) fileConst(name string) *ast.BasicLit {
	for _, d := range p.file.Decls {
		g, ok := d.(*ast.GenDecl)
		if !ok || (g.Tok != token.CONST && g.Tok != token.VAR) {
			continue
		}
		for _, sp := range g.Specs {
			vs := sp.(*ast.ValueSpec)
			for i, n := range vs.Names {
				if n.Name == name && vs.Type == nil && i < len(vs.Values) && len(vs.Names) == len(vs.Values) {
					lit, _ := vs.Values[i].(*ast.BasicLit)
					return lit
				}
			}
		}
	}
	return nil
}

// refineText rewrites `RefineTF: name` for a constant holding a literal: the constant keeps its value, the
// option is picked from the literal's kind.
func (p *pass) refineText(c *ast.BasicLit, id *ast.Ident) bool {
	var text string
	switch c.Kind {
	case token.STRING:
		val, _ := strconv.Unquote(c.Value)
		if a, b, found := strings.Cut(val, "-"); found {
			if _, e1 := strconv.Atoi(a); e1 == nil {
				if _, e2 := strconv.Atoi(b); e2 == nil {
					return false // a range needs its two numbers: leave to the literal path (reported manual)
				}
			}
		}
		text = p.sel("RefineTo") + "(" + id.Name + ")"
	case token.INT:
		text = p.sel("RefineSplit") + "(" + id.Name + ")"
	default:
		return false
	}
	return p.replace(RuleRefineTF, id.Pos(), id.End(), text)
}
