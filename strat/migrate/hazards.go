package migrate

import (
	"go/ast"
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
			p.negStop(id.Name, x.Value)
		}
	}
	if as, ok := n.(*ast.AssignStmt); ok && len(as.Lhs) == 1 && len(as.Rhs) == 1 {
		if sel, ok := as.Lhs[0].(*ast.SelectorExpr); ok && stopFields[sel.Sel.Name] {
			p.negStop(sel.Sel.Name, as.Rhs[0])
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

// negStop notes a stop / take-profit threshold taken from something other than a positive literal: the engine
// reads a negative value by its absolute value and reports NEG_STOP_PARAM, 0 still disables it.
func (p *pass) negStop(name string, value ast.Expr) {
	if lit, ok := value.(*ast.BasicLit); ok && !strings.HasPrefix(lit.Value, "-") {
		return
	}
	text := p.text(value)
	if !strings.Contains(strings.ToLower(text), "param") && !strings.Contains(strings.ToLower(text), "stop") && !strings.Contains(text, "-") {
		return
	}
	p.note(RuleNegStopParam, value.Pos(), name+" = "+text+" may be negative: the engine uses its absolute value (Freqtrade convention) and reports NEG_STOP_PARAM; 0 disables it",
		"validate the parameter range so a negative value is intended")
}
