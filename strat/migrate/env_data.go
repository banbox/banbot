package migrate

import (
	"go/ast"
	"go/token"
)

// RuleEnvData rewrites the reads and writes of the per-env value map of a bar environment: `env.Data` is a
// sync.Map in the current banta, it was a map[string]any.
const RuleEnvData = "env-data-syncmap"

// scanEnvs finds the identifiers that hold a *ta.BarEnv: parameters and variables declared with the type, and
// variables assigned from a `.Env` selector.
func (p *pass) scanEnvs() {
	p.envs = map[string]bool{}
	p.insVars = map[string]bool{}
	isEnvType := func(e ast.Expr) bool {
		if star, ok := e.(*ast.StarExpr); ok {
			e = star.X
		}
		sel, ok := e.(*ast.SelectorExpr)
		return ok && sel.Sel.Name == "BarEnv" && p.imps[id(sel.X)] == "github.com/banbox/banta"
	}
	ast.Inspect(p.file, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.Field:
			if isEnvType(x.Type) {
				for _, name := range x.Names {
					p.envs[name.Name] = true
				}
			}
		case *ast.ValueSpec:
			if x.Type != nil && isEnvType(x.Type) {
				for _, name := range x.Names {
					p.envs[name.Name] = true
				}
			}
		case *ast.AssignStmt:
			if len(x.Lhs) == len(x.Rhs) {
				for i, rhs := range x.Rhs {
					lhs, ok := x.Lhs[i].(*ast.Ident)
					if !ok {
						continue
					}
					if p.isEnvExpr(rhs) {
						p.envs[lhs.Name] = true
					}
					// `ins := sub.ExSymbol` / `ins := s.Symbol`: a value that was an *orm.ExSymbol
					if sel, isSel := rhs.(*ast.SelectorExpr); isSel && (sel.Sel.Name == "ExSymbol" || sel.Sel.Name == "Ins" || sel.Sel.Name == "Symbol" && p.isJob(sel.X)) {
						p.insVars[lhs.Name] = true
					}
				}
			}
		}
		return true
	})
}

// isEnvExpr reports whether e is a bar environment: `<x>.Env` or a known identifier.
func (p *pass) isEnvExpr(e ast.Expr) bool {
	switch x := e.(type) {
	case *ast.SelectorExpr:
		return x.Sel.Name == "Env"
	case *ast.Ident:
		return p.envs[x.Name]
	case *ast.ParenExpr:
		return p.isEnvExpr(x.X)
	}
	return false
}

// envDataIndex returns the env expression and the key of `env.Data[key]`.
func (p *pass) envDataIndex(e ast.Expr) (env ast.Expr, key ast.Expr, ok bool) {
	idx, isIdx := e.(*ast.IndexExpr)
	if !isIdx {
		return nil, nil, false
	}
	sel, isSel := idx.X.(*ast.SelectorExpr)
	if !isSel || sel.Sel.Name != "Data" || !p.isEnvExpr(sel.X) {
		return nil, nil, false
	}
	return sel.X, idx.Index, true
}

// envDataAssign handles `v, ok := env.Data[k]` and `env.Data[k] = v`.
func (p *pass) envDataAssign(x *ast.AssignStmt) {
	if len(x.Rhs) == 1 && len(x.Lhs) == 2 && (x.Tok == token.DEFINE || x.Tok == token.ASSIGN) {
		if env, key, ok := p.envDataIndex(x.Rhs[0]); ok {
			p.replace(RuleEnvData, x.Rhs[0].Pos(), x.Rhs[0].End(), p.text(env)+".Data.Load("+p.text(key)+")")
		}
		return
	}
	if len(x.Lhs) == 1 && len(x.Rhs) == 1 && x.Tok == token.ASSIGN {
		if env, key, ok := p.envDataIndex(x.Lhs[0]); ok {
			p.replace(RuleEnvData, x.Pos(), x.End(), p.text(env)+".Data.Store("+p.text(key)+", "+p.text(x.Rhs[0])+")")
		}
	}
}

// envDataRead handles a single-value read `env.Data[k]` (nil when the key is absent, like the map) and
// `delete(env.Data, k)`.
func (p *pass) envDataRead(x ast.Expr) {
	if env, key, ok := p.envDataIndex(x); ok {
		p.replace(RuleEnvData, x.Pos(), x.End(), "func() any { v, _ := "+p.text(env)+".Data.Load("+p.text(key)+"); return v }()")
	}
}

func (p *pass) envDataDelete(x *ast.CallExpr) {
	fn, ok := x.Fun.(*ast.Ident)
	if !ok || fn.Name != "delete" || len(x.Args) != 2 {
		return
	}
	if sel, isSel := x.Args[0].(*ast.SelectorExpr); isSel && sel.Sel.Name == "Data" && p.isEnvExpr(sel.X) {
		p.replace(RuleEnvData, x.Pos(), x.End(), p.text(sel.X)+".Data.Delete("+p.text(x.Args[1])+")")
	}
}
