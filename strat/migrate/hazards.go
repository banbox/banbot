package migrate

import (
	"go/ast"
	"go/token"
	"slices"
	"strings"
)

// Rules of the hazard scan: spots the rewriter cannot translate but whose behaviour changed.
const (
	RuleNegStopParam = "stop-from-param"
)

// stopFields are the request / spec fields that hold a stop-loss or take-profit threshold.
var stopFields = map[string]bool{"StopLoss": true, "StopLossVal": true, "TakeProfit": true, "TakeProfitVal": true}

// hazards reports constructs that a mechanical rewrite would leave silently wrong.
func (p *pass) hazards(n ast.Node) {
	switch x := n.(type) {
	case *ast.AssignStmt:
		p.localExitFunc(x)
	case *ast.SelectorExpr:
		if x.Sel.Name == "OdChgNew" {
			if id, ok := x.X.(*ast.Ident); ok && id.Name == p.names.strat {
				p.skip(RuleManualSite, x.Pos(), "OdChgNew is never dispatched by the engine: a handler that waits for it never runs",
					"use OdChgEnter (entry order created), OdChgEnterFill or OdChgExit")
			}
		}
	case *ast.KeyValueExpr:
		if id, ok := x.Key.(*ast.Ident); ok && stopFields[id.Name] {
			p.stopKV(id.Name, x.Value)
		}
	}
	if as, ok := n.(*ast.AssignStmt); ok && len(as.Lhs) == 1 && len(as.Rhs) == 1 {
		if sel, ok := as.Lhs[0].(*ast.SelectorExpr); ok && stopFields[sel.Sel.Name] {
			if kind := p.receiverKind(sel.X); kind != stopForeign {
				p.negStop(sel.Sel.Name, as.Rhs[0], kind)
			}
		}
	}
}

// localExitFunc flags `name := func(...) *strat.ExitReq {...}`: the OnCheckExit rewrite only sees handler literals.
func (p *pass) localExitFunc(as *ast.AssignStmt) {
	for i, rhs := range as.Rhs {
		fn, ok := rhs.(*ast.FuncLit)
		if !ok || fn.Type.Results == nil || i >= len(as.Lhs) || p.convertedExit[fn] {
			continue
		}
		for _, r := range fn.Type.Results.List {
			star, ok := r.Type.(*ast.StarExpr)
			if ok && p.isStrat(star.X, "ExitReq") {
				name := "func"
				if id, ok := as.Lhs[i].(*ast.Ident); ok {
					name = id.Name
				}
				p.skip(RuleManualSite, as.Pos(), "local function variable "+name+" returns *"+p.names.strat+".ExitReq (an OnCheckExit-style helper): only handler literals are rewritten, port it by hand",
					"return a "+p.sel("ExitReq")+" built with the new options, or call s.Exit(...) from the handler")
			}
		}
	}
}

// What a stop / take-profit field holds. StopLossVal / TakeProfitVal are distances and the StopLoss / TakeProfit
// of a strategy are ratios: the engine takes their absolute value and reports NEG_STOP_PARAM. StopLoss /
// TakeProfit of an entry request are trigger prices.
type stopKind int

const (
	stopForeign   stopKind = iota // a field of some other type: none of this applies
	stopThreshold                 // a distance or ratio
	stopPrice                     // a trigger price
)

func stopKindOf(name string, strategy bool) stopKind {
	if strategy || strings.HasSuffix(name, "Val") {
		return stopThreshold
	}
	return stopPrice
}

// literalKind is the type of a composite literal that can carry stop fields: "strategy", "request" or "other";
// an elided type is taken for a request.
func (p *pass) literalKind(lit *ast.CompositeLit) string {
	switch {
	case lit.Type == nil || p.isStrat(lit.Type, "EnterReq"):
		return "request"
	case p.isStrat(lit.Type, "TradeStrat") || p.isStrat(lit.Type, "Spec"):
		return "strategy"
	}
	return "other"
}

func (p *pass) stopKV(name string, value ast.Expr) {
	if len(p.stack) < 2 {
		return
	}
	lit, ok := p.stack[len(p.stack)-2].(*ast.CompositeLit)
	if !ok {
		return
	}
	if kind := p.literalKind(lit); kind != "other" {
		p.negStop(name, value, stopKindOf(name, kind == "strategy"))
	}
}

// receiverKind classifies `x.StopLoss = v` by what x was declared as; an unknown receiver is taken for a request.
func (p *pass) receiverKind(x ast.Expr) stopKind {
	if sel, ok := x.(*ast.SelectorExpr); ok && (sel.Sel.Name == "Strat" || sel.Sel.Name == "Spec") {
		return stopThreshold
	}
	id, ok := x.(*ast.Ident)
	if !ok {
		return stopPrice
	}
	for _, rhs := range p.assigned(id) {
		if u, isAddr := rhs.(*ast.UnaryExpr); isAddr && u.Op == token.AND {
			rhs = u.X
		}
		if lit, isLit := rhs.(*ast.CompositeLit); isLit && lit.Type != nil {
			switch p.literalKind(lit) {
			case "strategy":
				return stopThreshold
			case "other":
				return stopForeign
			}
		}
	}
	return stopPrice
}

// negStop notes a stop / take-profit value that can be negative: a negated expression or one that comes from a
// run parameter. A value computed from other values (a stop price next to the current price) is not noted, nor
// is math.Abs.
func (p *pass) negStop(name string, value ast.Expr, kind stopKind) {
	if kind == stopPrice && !strings.HasSuffix(name, "Val") {
		if p.canBeNegative(value, true, map[any]bool{}) {
			p.note(RuleNegStopParam, value.Pos(), name+" = "+p.text(value)+" may be negative: this is a trigger price, not a threshold. The engine takes absolute values (reporting NEG_STOP_PARAM) only for "+name+"Val and the strategy's "+name+" ratio",
				"pass a price here, or the distance as "+name+"Val")
		}
		return
	}
	if p.canBeNegative(value, false, map[any]bool{}) {
		p.note(RuleNegStopParam, value.Pos(), name+" = "+p.text(value)+" may be negative: the engine uses its absolute value (Freqtrade convention) and reports NEG_STOP_PARAM; 0 disables it",
			"validate the parameter range so a negative value is intended")
	}
}

// canBeNegative follows a value back through local variables and fields: a negation, a run parameter
// (pol.Def / DefInt / Param, or a name containing "param"), or products of them. A sum or difference counts only
// when every operand does; for a price, arithmetic never does.
func (p *pass) canBeNegative(e ast.Expr, price bool, seen map[any]bool) bool {
	switch x := e.(type) {
	case *ast.ParenExpr:
		return p.canBeNegative(x.X, price, seen)
	case *ast.UnaryExpr:
		return x.Op == token.SUB || x.Op == token.ADD && p.canBeNegative(x.X, price, seen)
	case *ast.BinaryExpr:
		if price {
			return false
		}
		switch x.Op {
		case token.MUL, token.QUO:
			return p.canBeNegative(x.X, price, seen) || p.canBeNegative(x.Y, price, seen)
		case token.ADD, token.SUB:
			return p.canBeNegative(x.X, price, seen) && p.canBeNegative(x.Y, price, seen)
		}
	case *ast.CallExpr:
		switch fn := x.Fun.(type) {
		case *ast.Ident:
			if (strings.HasPrefix(fn.Name, "float") || strings.HasPrefix(fn.Name, "int")) && len(x.Args) == 1 {
				return p.canBeNegative(x.Args[0], price, seen)
			}
		case *ast.SelectorExpr:
			if (fn.Sel.Name == "Def" || fn.Sel.Name == "DefInt" || fn.Sel.Name == "Param") && len(x.Args) > 1 {
				lit, ok := x.Args[0].(*ast.BasicLit)
				return ok && lit.Kind == token.STRING
			}
		}
	case *ast.Ident:
		if namesParam(x.Name) {
			return true
		}
		if x.Obj == nil || seen[x.Obj] {
			return false
		}
		seen[x.Obj] = true
		return slices.ContainsFunc(p.assigned(x), func(rhs ast.Expr) bool { return p.canBeNegative(rhs, price, seen) })
	case *ast.SelectorExpr:
		if namesParam(p.text(x)) {
			return true
		}
		if seen[x.Sel.Name] {
			return false
		}
		seen[x.Sel.Name] = true
		return slices.ContainsFunc(p.fieldValues(x.Sel.Name), func(rhs ast.Expr) bool { return p.canBeNegative(rhs, price, seen) })
	case *ast.IndexExpr:
		return namesParam(p.text(x.X))
	}
	return false
}

func namesParam(text string) bool { return strings.Contains(strings.ToLower(text), "param") }

// assigned lists the values the variable id names is given anywhere in the file.
func (p *pass) assigned(id *ast.Ident) []ast.Expr {
	if id.Obj == nil {
		return nil
	}
	var values []ast.Expr
	ast.Inspect(p.file, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.AssignStmt:
			if len(x.Lhs) != len(x.Rhs) || x.Tok != token.ASSIGN && x.Tok != token.DEFINE {
				return true
			}
			for i, lhs := range x.Lhs {
				if l, ok := lhs.(*ast.Ident); ok && l.Obj == id.Obj {
					values = append(values, x.Rhs[i])
				}
			}
		case *ast.ValueSpec:
			for i, name := range x.Names {
				if name.Obj == id.Obj && i < len(x.Values) {
					values = append(values, x.Values[i])
				}
			}
		}
		return true
	})
	return values
}

// fieldValues lists the values a field of this name is given, by assignment or in a keyed literal. The stop
// fields themselves are sites, not sources.
func (p *pass) fieldValues(field string) []ast.Expr {
	if stopFields[field] {
		return nil
	}
	var values []ast.Expr
	ast.Inspect(p.file, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.AssignStmt:
			if len(x.Lhs) != len(x.Rhs) || x.Tok != token.ASSIGN {
				return true
			}
			for i, lhs := range x.Lhs {
				if l, ok := lhs.(*ast.SelectorExpr); ok && l.Sel.Name == field {
					values = append(values, x.Rhs[i])
				}
			}
		case *ast.KeyValueExpr:
			if k, ok := x.Key.(*ast.Ident); ok && k.Name == field {
				values = append(values, x.Value)
			}
		}
		return true
	})
	return values
}
