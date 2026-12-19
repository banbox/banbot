package migrate

import (
	"go/ast"
	"go/token"
	"strings"
)

// valueText is the text of a field value of the EnterReq literal being converted: a local mirror when the request
// variable's field is read later, the source text otherwise.
func (p *pass) valueText(field string, v ast.Expr) string {
	if t, ok := p.valueTexts[field]; ok {
		return t
	}
	return p.text(v)
}

// mirrorTypes are the types of the fields a request variable may read back; the other fields are not mirrored.
var mirrorTypes = func() map[string]string {
	m := map[string]string{}
	for f := range enterSimple {
		m[f] = "float64"
	}
	for _, f := range []string{"Tag", "OCOGroup", "StopLossTag", "TakeProfitTag", "ClientID", "CommandID"} {
		m[f] = "string"
	}
	m["OrderType"] = "int"
	return m
}()

type varUse struct {
	sel    *ast.SelectorExpr
	assign *ast.AssignStmt // the statement when sel is the target of `req.F = v`
	block  *ast.BlockStmt  // block holding assign
	index  int             // position of assign in block.List
}

// enterVarCall rewrites the request-variable form of an entry
//
//	req := &strat.EnterReq{Tag: "x", Short: down}
//	if cond { req.Limit = px; req.StopLossVal = d }
//	if req.Limit <= 0 { return }
//	_ = s.OpenOrder(req)
//
// into an option list the field assignments append to:
//
//	enterShort := down
//	enterSide := strat.Long
//	if enterShort { enterSide = strat.Short }
//	enterOpts := []strat.Opt{strat.Tag("x"), strat.Quiet()}
//	if cond { enterOpts = append(enterOpts, strat.Limit(px)); ... }
//	_ = s.Enter(enterSide, enterOpts...)
//
// The old struct was mutated in place, and so is the list: an assignment appends where it ran, the last value of a
// field wins, and every call site builds from the list as it is at that point. Reads of fields (`req.Short`,
// `req.Limit`) go through a local mirror that is assigned together with the option. The variable must be declared
// once with an EnterReq literal and used only through field assignments, field reads and OpenOrder calls; fields
// with no option (Infos, TakeProfits, Short, Log set later), two fields of one sizing group, and assignments whose
// value reads the request itself are left as manual sites. It reports whether the call was rewritten.
func (p *pass) enterVarCall(call *ast.CallExpr, job ast.Expr) bool {
	arg, ok := call.Args[0].(*ast.Ident)
	if !ok {
		return p.enterVarFail("the request variable is not an identifier")
	}
	name := arg.Name
	// the variable's scope: the innermost enclosing block that declares it with an EnterReq literal before the call
	var body *ast.BlockStmt
	for i := len(p.stack) - 1; i >= 0 && body == nil; i-- {
		blk, isBlk := p.stack[i].(*ast.BlockStmt)
		if !isBlk {
			continue
		}
		for idx, st := range blk.List {
			as, isAs := st.(*ast.AssignStmt)
			if !isAs || as.Tok != token.DEFINE || len(as.Lhs) != 1 || len(as.Rhs) != 1 || as.End() > call.Pos() {
				continue
			}
			if id, isID := as.Lhs[0].(*ast.Ident); isID && id.Name == name {
				body = &ast.BlockStmt{List: blk.List[idx:]}
			}
		}
	}
	if body == nil {
		return p.enterVarFail("the request is not declared with an EnterReq literal in an enclosing block of the call")
	}
	var decl *ast.AssignStmt
	var lit *ast.CompositeLit
	var uses []varUse
	var reads []*ast.SelectorExpr
	var calls, argCalls []*ast.CallExpr
	bad := false
	// parent links of the body
	parent := map[ast.Node]ast.Node{}
	var stack []ast.Node
	ast.Inspect(body, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		if len(stack) > 0 {
			parent[n] = stack[len(stack)-1]
		}
		stack = append(stack, n)
		return !bad
	})
	isName := func(e ast.Expr) bool { id, isID := e.(*ast.Ident); return isID && id.Name == name }
	ast.Inspect(body, func(n ast.Node) bool {
		if bad {
			return false
		}
		switch x := n.(type) {
		case *ast.AssignStmt:
			for i, l := range x.Lhs {
				if isName(l) {
					u, isU := x.Rhs[0].(*ast.UnaryExpr)
					var l2 *ast.CompositeLit
					if len(x.Rhs) == len(x.Lhs) && len(x.Lhs) == 1 && isU && u.Op == token.AND {
						l2, _ = u.X.(*ast.CompositeLit)
					}
					if i != 0 || x.Tok != token.DEFINE || decl != nil || l2 == nil || !p.isLit(l2, "EnterReq") {
						bad = true
						p.enterVarFail("the request variable is declared twice, reassigned, or not from an EnterReq literal")
						return false
					}
					decl, lit = x, l2
					return false // the literal is read by enterOpts
				}
			}
		case *ast.SelectorExpr:
			if !isName(x.X) {
				return true
			}
			if as, isAs := parent[x].(*ast.AssignStmt); isAs && len(as.Lhs) == 1 && as.Lhs[0] == ast.Expr(x) && len(as.Rhs) == 1 {
				blk, isBlk := parent[as].(*ast.BlockStmt)
				if as.Tok != token.ASSIGN || !isBlk {
					bad = true
					p.enterVarFail("the request is assigned with an operator other than =")
					return false
				}
				idx := -1
				for i, st := range blk.List {
					if st == ast.Stmt(as) {
						idx = i
					}
				}
				uses = append(uses, varUse{sel: x, assign: as, block: blk, index: idx})
				return true
			}
			switch parent[x].(type) {
			case *ast.IncDecStmt:
				bad = true
				p.enterVarFail("the request is incremented")
				return false
			}
			reads = append(reads, x)
		case *ast.CallExpr:
			if len(x.Args) == 1 && isName(x.Args[0]) {
				if sel, isSel := x.Fun.(*ast.SelectorExpr); isSel {
					if _, isCall := p.orderCall(sel, "OpenOrder", "Open"); isCall {
						calls = append(calls, x)
					}
				}
			}
		case *ast.Ident:
			if x.Name == name {
				switch par := parent[x].(type) {
				case *ast.SelectorExpr:
					if par.X != ast.Expr(x) {
						bad = true
					}
				case *ast.CallExpr:
					if len(par.Args) != 1 || par.Args[0] != ast.Expr(x) {
						bad = true
					}
					argCalls = append(argCalls, par)
				case *ast.AssignStmt:
					// the declaration is handled above
				default:
					bad = true
				}
			}
		}
		return true
	})
	for _, ac := range argCalls {
		isOrder := false
		for _, c := range calls {
			isOrder = isOrder || c == ac
		}
		bad = bad || !isOrder // the request is passed to something else
	}
	if decl == nil && !bad {
		p.enterVarFail("the request is not declared with an EnterReq literal in this function")
	} else if bad {
		p.enterVarFail("the request is passed to something other than OpenOrder, or reassigned")
	}
	if bad || decl == nil || len(calls) == 0 || p.enterVarDone[decl] {
		return p.enterVarDone[decl] && !bad
	}
	for _, c := range calls {
		if c.Pos() < decl.End() {
			return p.enterVarFail("a request call comes before the declaration")
		}
	}
	// the fields the code touches: literal fields and assigned fields
	names, vals, kept := literalFields(lit)
	if !kept {
		return p.enterVarFail("the EnterReq literal has unkeyed fields")
	}
	touched := map[string]bool{}
	for _, f := range names {
		if !isZeroLit(vals[f]) {
			touched[f] = true
		}
	}
	setFields := map[string]bool{}
	for _, u := range uses {
		f := u.sel.Sel.Name
		if enterSimple[f] == "" && f != "ActivationPrice" && f != "CallbackPct" && f != "Short" {
			return p.enterVarFail("a field with no option is assigned (Log, Infos, TakeProfits ...)")
		}
		setFields[f] = true
		touched[f] = true
		for _, rd := range reads {
			if rd.Pos() >= u.assign.Rhs[0].Pos() && rd.End() <= u.assign.Rhs[0].End() {
				return false // the value reads the request itself
			}
		}
	}
	// two fields of one sizing group (Amount / CostRate / LegalCost / RiskRate, ...) are only equivalent when no
	// path sets both: the old struct sent both and the engine picked by priority, the options keep the last
	siteOf := map[string][]ast.Node{}
	for f := range touched {
		if _, inLit := vals[f]; inLit && !isZeroLit(vals[f]) {
			siteOf[f] = append(siteOf[f], nil) // the literal runs first on every path
		}
	}
	for _, u := range uses {
		siteOf[u.sel.Sel.Name] = append(siteOf[u.sel.Sel.Name], u.assign)
	}
	exclusive := func(a, b ast.Node) bool {
		if a == nil || b == nil {
			return false
		}
		for n := a; n != nil; n = parent[n] {
			is, isIf := parent[n].(*ast.IfStmt)
			if !isIf {
				continue
			}
			other := func(side ast.Node) bool {
				for m := b; m != nil; m = parent[m] {
					if m == side {
						return true
					}
				}
				return false
			}
			if (n == ast.Node(is.Body) && is.Else != nil && other(is.Else)) || (is.Else != nil && n == ast.Node(is.Else) && other(is.Body)) {
				return true
			}
		}
		return false
	}
	for _, group := range enterGroups {
		for _, f1 := range group {
			for _, f2 := range group {
				if f1 >= f2 {
					continue
				}
				for _, a := range siteOf[f1] {
					for _, b := range siteOf[f2] {
						if !exclusive(a, b) && !exclusive(b, a) {
							return p.enterVarFail("two fields of one sizing group (Amount/CostRate/LegalCost/RiskRate, StopLoss/StopLossVal, TakeProfit/TakeProfitVal) can both be set on one path")
						}
					}
				}
			}
		}
	}
	// trailing stop: ActivationPrice and CallbackPct assignments must come as an adjacent pair in one block
	var trailPairs [][2]varUse
	trailMirror := false
	used := map[int]bool{}
	for i, u := range uses {
		f := u.sel.Sel.Name
		if f != "ActivationPrice" && f != "CallbackPct" || used[i] {
			continue
		}
		found := false
		for j, v := range uses {
			if j == i || used[j] || v.block != u.block || (v.sel.Sel.Name == f) || (v.sel.Sel.Name != "ActivationPrice" && v.sel.Sel.Name != "CallbackPct") {
				continue
			}
			if v.index == u.index+1 || v.index == u.index-1 {
				first, second := u, v
				if v.index < u.index {
					first, second = v, u
				}
				trailPairs = append(trailPairs, [2]varUse{first, second})
				used[i], used[j] = true, true
				found = true
				break
			}
		}
		if !found {
			// not an adjacent pair: every assignment goes through two mirrors and re-appends the pair
			trailMirror, trailPairs = true, nil
			break
		}
	}
	if (vals["ActivationPrice"] != nil || vals["CallbackPct"] != nil) && (setFields["ActivationPrice"] || setFields["CallbackPct"]) {
		return p.enterVarFail("ActivationPrice / CallbackPct are set both in the literal and by assignment")
	}
	// reads: Short, or a field with a mirror type
	readFields := map[string]bool{}
	for _, rd := range reads {
		f := rd.Sel.Name
		if f != "Short" && mirrorTypes[f] == "" {
			return p.enterVarFail("a field that cannot be mirrored is read")
		}
		readFields[f] = true
	}
	editsBefore, appliedBefore := len(p.edits), len(p.applied)
	fail := func() bool {
		p.edits, p.applied = p.edits[:editsBefore], p.applied[:appliedBefore]
		p.shortOverride, p.valueTexts = "", nil
		return p.enterVarFail("an edit overlaps another rewrite of the same code")
	}
	// decl text
	var pre []string
	sideText := ""
	shortVar := ""
	if sv, has := vals["Short"]; has || setFields["Short"] {
		b, isBool := false, true
		if has {
			b, isBool = boolIdent(sv)
		}
		if isBool && !setFields["Short"] {
			if b {
				sideText, shortVar = p.sel("Short"), "true"
			} else {
				sideText, shortVar = p.sel("Long"), "false"
			}
		} else {
			shortVar = p.freshName("enterShort")
			sideText = p.freshName("enterSide")
			init := "false"
			if has {
				init = p.text(sv)
			}
			pre = append(pre, shortVar+" := "+init, sideText+" := "+p.sel("Long"), "if "+shortVar+" {\n"+sideText+" = "+p.sel("Short")+"\n}")
		}
	} else {
		sideText, shortVar = p.sel("Long"), "false"
	}
	trailAct, trailCb := "", ""
	if trailMirror {
		trailAct, trailCb = p.freshName("reqActivation"), p.freshName("reqCallback")
		pre = append(pre, "var "+trailAct+", "+trailCb+" float64")
	}
	mirrors := map[string]string{}
	p.valueTexts = map[string]string{}
	for f := range readFields {
		if f == "Short" {
			continue
		}
		m := p.freshName("req" + f)
		mirrors[f] = m
		typ := mirrorTypes[f]
		if v, has := vals[f]; has && !isZeroLit(v) {
			if typ == "string" {
				pre = append(pre, m+" := "+p.text(v))
			} else {
				pre = append(pre, m+" := "+typ+"("+p.text(v)+")")
			}
		} else {
			pre = append(pre, "var "+m+" "+typ)
		}
		if v, has := vals[f]; has && !isZeroLit(v) {
			p.valueTexts[f] = m
		}
	}
	p.shortOverride = ""
	if sideText != "" && shortVar != "true" && shortVar != "false" {
		p.shortOverride = sideText
	}
	p.hoist = nil
	opts, side, ok, _ := p.enterOpts(lit)
	p.shortOverride, p.valueTexts = "", nil
	if !ok || p.hoist != nil {
		p.hoist = nil
		return fail()
	}
	if shortVar == "true" || shortVar == "false" {
		sideText = side
	}
	optsVar := p.freshName("enterOpts")
	pre = append(pre, optsVar+" := []"+p.sel("Opt")+"{"+strings.Join(opts, ", ")+"}")
	if !p.replace(RuleEnterLiteral, decl.Pos(), decl.End(), strings.Join(pre, "\n")) {
		return fail()
	}
	// assignments
	skip := map[*ast.AssignStmt]bool{}
	for _, pair := range trailPairs {
		var act, cb ast.Expr
		for _, u := range pair {
			if u.sel.Sel.Name == "ActivationPrice" {
				act = u.assign.Rhs[0]
			} else {
				cb = u.assign.Rhs[0]
			}
		}
		text := optsVar + " = append(" + optsVar + ", " + p.sel("Trail") + "(" + p.text(act) + ", " + p.text(cb) + "))"
		if !p.replace(RuleEnterLiteral, pair[0].assign.Pos(), pair[0].assign.End(), text) || !p.replace(RuleEnterLiteral, pair[1].assign.Pos(), pair[1].assign.End(), "") {
			return fail()
		}
		skip[pair[0].assign], skip[pair[1].assign] = true, true
	}
	for _, u := range uses {
		if skip[u.assign] {
			continue
		}
		f := u.sel.Sel.Name
		val := p.text(u.assign.Rhs[0])
		text := ""
		if f == "Short" {
			text = shortVar + " = " + val + "\n" + sideText + " = " + p.sel("Long") + "\nif " + shortVar + " {\n" + sideText + " = " + p.sel("Short") + "\n}"
		} else if trailMirror && (f == "ActivationPrice" || f == "CallbackPct") {
			m := trailAct
			if f == "CallbackPct" {
				m = trailCb
			}
			text = m + " = " + val + "\n" + optsVar + " = append(" + optsVar + ", " + p.sel("Trail") + "(" + trailAct + ", " + trailCb + "))"
		} else if m := mirrors[f]; m != "" {
			text = m + " = " + val + "\n" + optsVar + " = append(" + optsVar + ", " + p.sel(enterSimple[f]) + "(" + m + "))"
		} else {
			text = optsVar + " = append(" + optsVar + ", " + p.sel(enterSimple[f]) + "(" + val + "))"
		}
		if !p.replace(RuleEnterLiteral, u.assign.Pos(), u.assign.End(), text) {
			return fail()
		}
	}
	for _, rd := range reads {
		repl := shortVar
		if rd.Sel.Name != "Short" {
			repl = mirrors[rd.Sel.Name]
		}
		if !p.replace(RuleEnterLiteral, rd.Pos(), rd.End(), repl) {
			return fail()
		}
	}
	for _, c := range calls {
		sel := c.Fun.(*ast.SelectorExpr)
		jobExpr, _ := p.orderCall(sel, "OpenOrder", "Open")
		if !p.replace(RuleEnterLiteral, c.Pos(), c.End(), joinCall(p.text(jobExpr), "Enter", sideText, optsVar+"...")) {
			return fail()
		}
	}
	if p.enterVarDone == nil {
		p.enterVarDone = map[*ast.AssignStmt]bool{}
	}
	p.enterVarDone[decl] = true
	return true
}

// enterVarFail records why a request variable could not be rewritten (shown in the manual site) and reports false.
func (p *pass) enterVarFail(why string) bool {
	if p.enterVarWhy == "" {
		p.enterVarWhy = why
	}
	return false
}
