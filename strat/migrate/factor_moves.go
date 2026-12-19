package migrate

import (
	"go/ast"
	"go/token"
)

// factorSelector rewrites the symbols of the v0.9 factor packages that moved: factor.X -> core.X (imported as
// fcore, `core` is the engine package), statistics.X -> stat.X (fstat), and the pair/basket builders of runner ->
// statarb (fstatarb), whose Register* functions take the registry first (runner.Default()). A symbol that is in
// none of the new packages is a manual site. It reports whether the selector was handled.
func (p *pass) factorSelector(x *ast.SelectorExpr, parent ast.Node, pkg, name string) bool {
	var to, alias string
	switch {
	case pkg == factorPath && factorCoreNames[name]:
		to, alias = factorCorePath, "fcore"
	case pkg == statisticsPath && factorStatNames[name]:
		to, alias = factorStatPath, "fstat"
	case pkg == runnerPath && statarbNames[name]:
		to, alias = statarbPath, "fstatarb"
	case pkg == runnerPath:
		return false // still in runner
	default:
		p.skip(RuleManualSite, x.Pos(), p.text(x.X)+"."+name+": the symbol is not in the new factor packages (factor/core, factor/stat, factor/strategies/statarb)")
		return true
	}
	if p.shadowed(alias) {
		alias += "pkg"
	}
	old := p.text(x.X)
	call, isCall := parent.(*ast.CallExpr)
	registry := pkg == runnerPath && len(name) > 8 && name[:8] == "Register" && isCall && call.Fun == ast.Expr(x)
	if !p.replace(RuleFactorMoves, x.X.Pos(), x.X.End(), alias) {
		return true
	}
	p.need(alias + " " + to)
	p.drops[pkg] = true
	if registry {
		at := p.off(call.Lparen) + 1
		p.edits = append(p.edits, edit{at, at, old + ".Default(), "})
	}
	return true
}

var _ = token.NoPos
