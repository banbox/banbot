package migrate

import (
	"go/ast"
	"go/token"
)

// RuleBatchWeights re-keys the weight/signal maps handed to strat.RebalanceBatchWeights and
// strat.InverseVolWeights: the maps are keyed by sid (int32, job.Ins.ID) now, they were keyed by symbol.
const RuleBatchWeights = "batch-weights-key"

// batchWeightsCall handles a call of the two batch helpers whose map argument is a local variable declared as
// `m := make(map[string]float64)` (or a literal of that type) in the enclosing function, and only used as
// `m[<job>.Symbol.Symbol] = v`, `len(m)` and as the argument. The declaration becomes map[int32]float64 and every
// key `<job>.Ins.ID`. Any other shape is a manual site.
func (p *pass) batchWeightsCall(call *ast.CallExpr, name string) {
	const why = "the weights are keyed by sid (int32, job.Ins.ID), not by symbol; the dust threshold is BatchRebalanceOpts.MinCost"
	if len(call.Args) < 2 {
		p.skip(RuleManualSite, call.Pos(), "strat."+name+": "+why)
		return
	}
	arg, ok := call.Args[1].(*ast.Ident)
	fn := p.enclosingFuncBody()
	if !ok || fn == nil {
		p.skip(RuleManualSite, call.Pos(), "strat."+name+": "+why, "map[int32]float64 keyed by <job>.Ins.ID")
		return
	}
	var decl *ast.MapType
	var edits []func() bool
	manual := ""
	ast.Inspect(fn, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.AssignStmt:
			for i, l := range x.Lhs {
				if id, isID := l.(*ast.Ident); isID && id.Name == arg.Name && x.Tok == token.DEFINE && len(x.Rhs) == len(x.Lhs) {
					decl = weightsMapType(x.Rhs[i])
				}
			}
		}
		return true
	})
	if decl == nil {
		p.skip(RuleManualSite, call.Pos(), "strat."+name+": "+why, "map[int32]float64 keyed by <job>.Ins.ID")
		return
	}
	var stack []ast.Node
	ast.Inspect(fn, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		var parent ast.Node
		if len(stack) > 0 {
			parent = stack[len(stack)-1]
		}
		stack = append(stack, n)
		id, isID := n.(*ast.Ident)
		if !isID || id.Name != arg.Name || manual != "" {
			return true
		}
		switch par := parent.(type) {
		case *ast.IndexExpr:
			if par.X != ast.Expr(id) {
				manual = "the map is used as a key"
				return true
			}
			job, isSym := p.symbolKeyJob(par.Index)
			switch {
			case isSym:
				key := par.Index
				text := p.text(job) + ".Ins.ID"
				edits = append(edits, func() bool { return p.replace(RuleBatchWeights, key.Pos(), key.End(), text) })
			case p.isInsID(par.Index):
			default:
				manual = "a key is not <job>.Symbol.Symbol"
			}
		case *ast.CallExpr:
			if f, isFn := par.Fun.(*ast.Ident); isFn && f.Name == "len" {
				return true
			}
			if par == call {
				return true
			}
			manual = "the map is passed elsewhere"
		case *ast.AssignStmt:
			for _, l := range par.Lhs {
				if l == ast.Expr(id) && par.Tok == token.DEFINE {
					return true // the declaration
				}
			}
			manual = "the map is reassigned or read as a value"
		default:
			manual = "the map is used as a value"
		}
		return true
	})
	if manual != "" {
		p.skip(RuleManualSite, call.Pos(), "strat."+name+": "+why+" ("+manual+")", "map[int32]float64 keyed by <job>.Ins.ID")
		return
	}
	keyIdent, _ := decl.Key.(*ast.Ident)
	ok = true
	for _, e := range edits {
		ok = e() && ok
	}
	if ok && keyIdent != nil && keyIdent.Name == "string" {
		p.replace(RuleBatchWeights, keyIdent.Pos(), keyIdent.End(), "int32")
	}
}

// weightsMapType returns the map type of `make(map[string]float64, n)` / `map[string]float64{}` (key string or
// int32, value float64).
func weightsMapType(e ast.Expr) *ast.MapType {
	var t ast.Expr
	switch x := e.(type) {
	case *ast.CompositeLit:
		t = x.Type
	case *ast.CallExpr:
		if f, ok := x.Fun.(*ast.Ident); ok && f.Name == "make" && len(x.Args) > 0 {
			t = x.Args[0]
		}
	}
	m, ok := t.(*ast.MapType)
	if !ok {
		return nil
	}
	key, kok := m.Key.(*ast.Ident)
	val, vok := m.Value.(*ast.Ident)
	if !kok || !vok || val.Name != "float64" || key.Name != "string" && key.Name != "int32" {
		return nil
	}
	return m
}

// symbolKeyJob matches `<job>.Symbol.Symbol` and `<job>.Ins.Symbol` and returns the job expression.
func (p *pass) symbolKeyJob(e ast.Expr) (ast.Expr, bool) {
	outer, ok := e.(*ast.SelectorExpr)
	if !ok || outer.Sel.Name != "Symbol" {
		return nil, false
	}
	inner, ok := outer.X.(*ast.SelectorExpr)
	if !ok || (inner.Sel.Name != "Symbol" && inner.Sel.Name != "Ins") || !p.isJob(inner.X) {
		return nil, false
	}
	return inner.X, true
}

// isInsID matches `<job>.Ins.ID`.
func (p *pass) isInsID(e ast.Expr) bool {
	outer, ok := e.(*ast.SelectorExpr)
	if !ok || outer.Sel.Name != "ID" {
		return false
	}
	inner, ok := outer.X.(*ast.SelectorExpr)
	return ok && inner.Sel.Name == "Ins" && p.isJob(inner.X)
}

// enclosingFuncBody is the body of the innermost function around the node being visited.
func (p *pass) enclosingFuncBody() *ast.BlockStmt {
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
