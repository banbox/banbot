package migrate

import (
	"fmt"
	"go/ast"
	"go/token"
	"strconv"
	"strings"
)

// simple one-argument options of the two request structs, field -> option function
var enterSimple = map[string]string{
	"Tag": "Tag", "Amount": "Amount", "CostRate": "Cost", "LegalCost": "Notional", "RiskRate": "Risk",
	"Leverage": "Leverage", "Limit": "Limit", "Stop": "Stop", "OCOGroup": "OCO", "StopLoss": "StopLoss",
	"StopLossVal": "StopLossDist", "StopLossLimit": "StopLossLimit", "StopLossRate": "StopLossRate",
	"StopLossTag": "StopLossTag", "TakeProfit": "TakeProfit", "TakeProfitVal": "TakeProfitDist",
	"TakeProfitLimit": "TakeProfitLimit", "TakeProfitRate": "TakeProfitRate", "TakeProfitTag": "TakeProfitTag",
	"StopBars": "StopBars", "ClientID": "ClientID", "OrderType": "OrderType", "CommandID": "CommandID",
}

var exitSimple = map[string]string{
	"Tag": "Tag", "EnterTag": "EnterTag", "ExitRate": "Rate", "Amount": "Amount", "Limit": "Limit",
	"OrderType": "OrderType", "OrderID": "OrderID", "CommandID": "CommandID",
}

var exitFlags = map[string]string{"UnFillOnly": "UnfilledOnly", "FilledOnly": "FilledOnly", "Force": "Force"}

var enterGroups = [][]string{
	{"Amount", "CostRate", "LegalCost", "RiskRate"}, {"StopLoss", "StopLossVal"}, {"TakeProfit", "TakeProfitVal"},
}

// isZeroLit reports a literal zero value, which the old struct treated as "unset".
func isZeroLit(e ast.Expr) bool {
	switch x := e.(type) {
	case *ast.BasicLit:
		switch x.Kind {
		case token.INT, token.FLOAT:
			return strings.Trim(x.Value, "0.") == ""
		case token.STRING:
			return x.Value == `""` || x.Value == "``"
		}
	case *ast.Ident:
		return x.Name == "false" || x.Name == "nil"
	}
	return false
}

// literalFields returns the keyed fields of a request literal, in source order.
func literalFields(lit *ast.CompositeLit) (names []string, vals map[string]ast.Expr, ok bool) {
	vals = map[string]ast.Expr{}
	for _, el := range lit.Elts {
		kv, isKV := el.(*ast.KeyValueExpr)
		if !isKV {
			return nil, nil, false
		}
		id, isID := kv.Key.(*ast.Ident)
		if !isID {
			return nil, nil, false
		}
		names = append(names, id.Name)
		vals[id.Name] = kv.Value
	}
	return names, vals, true
}

func dirtOption(p *pass, e ast.Expr) (opt string, ok bool) {
	switch x := unconvert(e).(type) {
	case *ast.SelectorExpr:
		switch x.Sel.Name {
		case "OdDirtLong":
			return p.sel("OnSide") + "(" + p.sel("Long") + ")", true
		case "OdDirtShort":
			return p.sel("OnSide") + "(" + p.sel("Short") + ")", true
		case "OdDirtBoth":
			return "", true
		}
	case *ast.BasicLit:
		switch x.Value {
		case "1":
			return p.sel("OnSide") + "(" + p.sel("Long") + ")", true
		case "0":
			return "", true
		}
	case *ast.UnaryExpr:
		if b, isB := x.X.(*ast.BasicLit); isB && x.Op == token.SUB && b.Value == "1" {
			return p.sel("OnSide") + "(" + p.sel("Short") + ")", true
		}
	}
	return "", false
}

// enterOpts builds the option list of an EnterReq literal; side is the Long/Short argument text.
func (p *pass) enterOpts(lit *ast.CompositeLit) (opts []string, side string, ok bool, why string) {
	names, vals, kept := literalFields(lit)
	if !kept {
		return nil, "", false, "EnterReq literal has unkeyed fields"
	}
	side = p.sel("Long")
	logOn := false
	var infosVar ast.Expr // Infos given as a map value rather than a literal: spread through a hoisted option list
	var activation, callback string
	for _, group := range enterGroups {
		n := 0
		for _, f := range group {
			if v, has := vals[f]; has && !isZeroLit(v) {
				n++
			}
		}
		if n > 1 {
			return nil, "", false, "two fields of one option group (" + strings.Join(group, "/") + "): keep the one that used to win"
		}
	}
	for _, name := range names {
		v := vals[name]
		switch {
		case name == "Short":
			b, isBool := boolIdent(v)
			if !isBool {
				side = p.sideVar(v)
				if side == "" {
					return nil, "", false, "Short is not a literal bool and the call is not a plain statement: pick the side before the call"
				}
				continue
			}
			if b {
				side = p.sel("Short")
			}
		case name == "Log":
			b, isBool := boolIdent(v)
			if !isBool {
				return nil, "", false, "Log is not a literal bool"
			}
			logOn = b
		case name == "StratName":
		case name == "Rolled" || name == "SignalSid":
			return nil, "", false, name + " is engine-owned: use s.Orders().RollEntry"
		case name == "ActivationPrice":
			activation = p.text(v)
		case name == "CallbackPct":
			callback = p.text(v)
		case name == "TakeProfits":
			lst, isList := v.(*ast.CompositeLit)
			if !isList {
				return nil, "", false, "TakeProfits is not a literal list"
			}
			var rungs []string
			elem := ""
			if arr, isArr := lst.Type.(*ast.ArrayType); isArr {
				elem = p.text(arr.Elt)
			}
			for _, e := range lst.Elts {
				text := p.text(e)
				if c, isLit := e.(*ast.CompositeLit); isLit && c.Type == nil && elem != "" {
					text = elem + text // the element type of `[]strat.TakeProfitTarget{{...}}` is elided in the list only
				}
				rungs = append(rungs, text)
			}
			opts = append(opts, p.sel("TakeProfitLadder")+"("+strings.Join(rungs, ", ")+")")
		case name == "Infos":
			m, isMap := v.(*ast.CompositeLit)
			if !isMap {
				infosVar = v
				continue
			}
			for _, e := range m.Elts {
				ekv, isKV := e.(*ast.KeyValueExpr)
				if !isKV {
					return nil, "", false, "Infos has an unkeyed entry"
				}
				opts = append(opts, p.sel("Info")+"("+p.text(ekv.Key)+", "+p.text(ekv.Value)+")")
			}
		case enterSimple[name] != "":
			if isZeroLit(v) {
				continue
			}
			opts = append(opts, p.sel(enterSimple[name])+"("+p.text(v)+")")
		default:
			return nil, "", false, "unknown EnterReq field " + name
		}
	}
	if activation != "" || callback != "" {
		a, c := "0", "0"
		if activation != "" {
			a = activation
		}
		if callback != "" {
			c = callback
		}
		opts = append(opts, p.sel("Trail")+"("+a+", "+c+")")
	}
	if !logOn {
		opts = append(opts, p.sel("Quiet")+"()")
	}
	if infosVar != nil {
		return p.spreadInfos(opts, side, infosVar)
	}
	return opts, side, true, ""
}

// spreadInfos handles `Infos: m` with a map value: the options become a list built before the statement holding
// the call (`opts := []strat.Opt{...}; for k, v := range m { opts = append(opts, strat.Info(k, v)) }`) and the call
// passes `opts...`. The map must be a map[string]string like the old field.
func (p *pass) spreadInfos(opts []string, side string, infos ast.Expr) ([]string, string, bool, string) {
	stmt := p.hoistStmt()
	if stmt == nil {
		return nil, "", false, "Infos is not a literal map and the call is not a plain statement: build a []strat.Opt list before the call"
	}
	name := p.freshName("enterOpts")
	text := name + " := []" + p.sel("Opt") + "{" + strings.Join(opts, ", ") + "}\nfor k, v := range " + p.text(infos) + " {\n" +
		name + " = append(" + name + ", " + p.sel("Info") + "(k, v))\n}\n"
	if p.hoist != nil && p.hoist.stmt == stmt {
		p.hoist.text += text
	} else {
		p.hoist = &hoist{stmt: stmt, name: name, text: text}
	}
	return []string{name + "..."}, side, true, ""
}

// exitOpts builds the option list of an ExitReq literal. For a call site (quiet) Quiet() is added when Log is
// not true; for OnCheckExit the engine sets the order, so OrderID is dropped and Quiet is not added.
func (p *pass) exitOpts(lit *ast.CompositeLit, quiet bool) (opts []string, _ string, ok bool, why string) {
	names, vals, kept := literalFields(lit)
	if !kept {
		return nil, "", false, "ExitReq literal has unkeyed fields"
	}
	logOn := false
	for _, name := range names {
		v := vals[name]
		switch {
		case name == "Dirt":
			opt, isDirt := dirtOption(p, v)
			if !isDirt {
				// a variable: wrap it in strat.Side, the engine sets the direction itself for OnCheckExit
				if quiet {
					opts = append(opts, p.sel("OnSide")+"("+p.sel("Side")+"("+p.text(v)+"))")
					p.note(RuleExitLiteral, v.Pos(), "direction wrapped in strat.Side(...): check the value is -1, 0 or 1")
				}
				continue
			}
			if opt != "" && quiet {
				opts = append(opts, opt)
			}
		case name == "Log":
			b, isBool := boolIdent(v)
			if !isBool {
				return nil, "", false, "Log is not a literal bool"
			}
			logOn = b
		case name == "StratName":
		case name == "GapNextOpen" || name == "GapRecoverMS" || name == "SignalSid":
			return nil, "", false, name + " is engine-owned: delete it from strategy code"
		case exitFlags[name] != "":
			b, isBool := boolIdent(v)
			if !isBool {
				return nil, "", false, name + " is not a literal bool"
			}
			if b {
				opts = append(opts, p.sel(exitFlags[name])+"()")
			}
		case exitSimple[name] != "":
			if name == "OrderID" && !quiet {
				continue
			}
			if isZeroLit(v) {
				continue
			}
			opts = append(opts, p.sel(exitSimple[name])+"("+p.text(v)+")")
		default:
			return nil, "", false, "unknown ExitReq field " + name
		}
	}
	if quiet && !logOn {
		opts = append(opts, p.sel("Quiet")+"()")
	}
	return opts, "", true, ""
}

func joinCall(recv, fn string, args ...string) string {
	return fmt.Sprintf("%s.%s(%s)", recv, fn, strings.Join(args, ", "))
}

// sideVar hoists a non-literal `Short: expr` into `side := strat.Long; if expr { side = strat.Short }` before the
// statement holding the call and returns the variable name; "" when the call is not in a plain statement. The
// hoist is queued only if the call itself is rewritten (see enterCall).
func (p *pass) sideVar(expr ast.Expr) string {
	stmt := p.hoistStmt()
	if stmt == nil {
		return ""
	}
	name := p.freshName("enterSide")
	p.hoist = &hoist{stmt: stmt, name: name, text: name + " := " + p.sel("Long") + "\nif " + p.text(expr) + " {\n" + name + " = " + p.sel("Short") + "\n}\n"}
	return name
}

type hoist struct {
	stmt       ast.Stmt
	name, text string
}

// hoistStmt is the statement a hoisted declaration can precede: the nearest enclosing statement of the visited
// call when it is an expression, assignment, declaration, return or if statement (the call in its init or
// condition) listed directly in a block.
func (p *pass) hoistStmt() ast.Stmt {
	for i := len(p.stack) - 2; i >= 0; i-- {
		stmt, ok := p.stack[i].(ast.Stmt)
		if !ok {
			continue
		}
		switch stmt.(type) {
		case *ast.ExprStmt, *ast.AssignStmt, *ast.DeclStmt, *ast.ReturnStmt, *ast.IfStmt:
		default:
			return nil
		}
		if i == 0 {
			return nil
		}
		switch p.stack[i-1].(type) {
		case *ast.BlockStmt, *ast.CaseClause, *ast.CommClause:
			return stmt
		}
		return nil
	}
	return nil
}

// freshName returns base, or base2, base3, ... that no identifier of the file uses.
func (p *pass) freshName(base string) string {
	if p.idents == nil {
		p.idents = map[string]bool{}
		ast.Inspect(p.file, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok {
				p.idents[id.Name] = true
			}
			return true
		})
	}
	name := base
	for i := 2; p.idents[name]; i++ {
		name = base + strconv.Itoa(i)
	}
	p.idents[name] = true
	return name
}

// enclosingBody is the body of the nearest function around the visited node.
func (p *pass) enclosingBody() *ast.BlockStmt {
	for i := len(p.stack) - 1; i >= 0; i-- {
		switch f := p.stack[i].(type) {
		case *ast.FuncLit:
			return f.Body
		case *ast.FuncDecl:
			return f.Body
		}
	}
	return nil
}

// enterVarCall rewrites the request-variable form
//
//	req := &strat.EnterReq{Tag: "x"}
//	if cond { req.StopLossVal = d }
//	_ = s.OpenOrder(req)
//
// into an option list that the field assignments append to:
//
//	opts := []strat.Opt{strat.Tag("x"), strat.Quiet()}
//	if cond { opts = append(opts, strat.StopLossDist(d)) }
//	_ = s.Enter(strat.Long, opts...)
//
// It only applies when the variable is declared once with an EnterReq literal, is passed to this one call, and is
// otherwise only assigned simple fields (each field at most once, so the last-wins order of the old struct cannot
// change the result). It reports whether the call was rewritten.
func (p *pass) enterVarCall(call *ast.CallExpr, job ast.Expr) bool {
	arg, ok := call.Args[0].(*ast.Ident)
	body := p.enclosingBody()
	if !ok || body == nil {
		return false
	}
	name := arg.Name
	var decl *ast.AssignStmt
	var lit *ast.CompositeLit
	var sets []*ast.AssignStmt
	seen := map[string]bool{}
	calls := 0
	okAll := true
	ast.Inspect(body, func(n ast.Node) bool {
		if !okAll {
			return false
		}
		switch x := n.(type) {
		case *ast.AssignStmt:
			if len(x.Lhs) == 1 && len(x.Rhs) == 1 {
				if id, isID := x.Lhs[0].(*ast.Ident); isID && id.Name == name {
					u, isU := x.Rhs[0].(*ast.UnaryExpr)
					var l *ast.CompositeLit
					if isU && u.Op == token.AND {
						l, _ = u.X.(*ast.CompositeLit)
					}
					if x.Tok != token.DEFINE || decl != nil || l == nil || !p.isLit(l, "EnterReq") {
						okAll = false
						return false
					}
					decl, lit = x, l
					return false
				}
				if sel, isSel := x.Lhs[0].(*ast.SelectorExpr); isSel {
					if id, isID := sel.X.(*ast.Ident); isID && id.Name == name {
						if x.Tok != token.ASSIGN || enterSimple[sel.Sel.Name] == "" || seen[sel.Sel.Name] {
							okAll = false
							return false
						}
						seen[sel.Sel.Name] = true
						sets = append(sets, x)
						ast.Inspect(x.Rhs[0], func(m ast.Node) bool {
							if id2, isID2 := m.(*ast.Ident); isID2 && id2.Name == name {
								okAll = false
							}
							return okAll
						})
						return false
					}
				}
			}
		case *ast.CallExpr:
			if x == call {
				calls++
				return false
			}
		case *ast.Ident:
			if x.Name == name {
				okAll = false // any other use of the request
			}
		}
		return true
	})
	if !okAll || decl == nil || calls != 1 || decl.Pos() > call.Pos() {
		return false
	}
	for _, f := range lit.Elts {
		if kv, isKV := f.(*ast.KeyValueExpr); isKV {
			if id, isID := kv.Key.(*ast.Ident); isID && seen[id.Name] {
				return false // the literal and a later assignment set the same field
			}
		}
	}
	p.hoist = nil
	opts, side, ok, _ := p.enterOpts(lit)
	if !ok || p.hoist != nil {
		p.hoist = nil
		return false
	}
	optsVar := p.freshName("enterOpts")
	p.hoist = nil
	for _, set := range sets {
		sel := set.Lhs[0].(*ast.SelectorExpr)
		if !p.replace(RuleEnterLiteral, set.Pos(), set.End(),
			optsVar+" = append("+optsVar+", "+p.sel(enterSimple[sel.Sel.Name])+"("+p.text(set.Rhs[0])+"))") {
			return false
		}
	}
	if !p.replace(RuleEnterLiteral, decl.Pos(), decl.End(), optsVar+" := []"+p.sel("Opt")+"{"+strings.Join(opts, ", ")+"}") {
		return false
	}
	return p.replace(RuleEnterLiteral, call.Pos(), call.End(), joinCall(p.text(job), "Enter", side, optsVar+"..."))
}
