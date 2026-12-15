package migrate

import (
	"go/ast"
	"strings"
)

// RuleWsHandlers merges the websocket push callbacks (OnWsTrades, OnWsDepth, OnWsKline) into OnData by role.
const RuleWsHandlers = "ws-handlers"

// wsHandler describes one removed push callback: the OnData role it became, the strat.DataRole name, and per
// parameter (after the job) the expression of the event that carries it.
type wsHandler struct {
	field, role string
	params      []string
}

var wsHandlers = []wsHandler{
	{"OnWsTrades", "DataRoleTrades", []string{"%s.Symbol.Symbol", "%s.Trades"}},
	{"OnWsDepth", "DataRoleDepth", []string{"%s.Depth"}},
	{"OnWsKline", "DataRoleLive", []string{"%s.Symbol.Symbol", "%s.LiveBar()"}},
	// OnWsData got the pushed *orm.DataSeries row, which is ev.Row of a live event
	{"OnWsData", "DataRoleLive", []string{"%s.Row"}},
	// OnInfoBar ran for auxiliary bars only when OnData was not set (see the check in wsHandlerMerge)
	{"OnInfoBar", "DataRoleInfo", []string{"%s.Env", "%s.Symbol.Symbol", "%s.TimeFrame"}},
}

// pushBody is a push callback ready to be placed in OnData: the job name it uses, the declarations of its
// parameters taken from the event, and its body text.
type pushBody struct {
	h        wsHandler
	job      string
	prelude  func(ev string) string
	body     string
	lastRet  bool
	kv       *ast.KeyValueExpr
	termStmt bool
}

// wsHandlerMerge rewrites the OnWs* callbacks of a Handlers literal. Where OnData is
//   - absent: an OnData with one guard per push role is added;
//   - a func literal: the guards are inserted at the start of its body (the other roles reach the old body);
//   - strat.RouteData(strat.DataHandlers{...}): Trades/Depth/Live entries are added;
//
// any other OnData form is reported as a manual site.
func (p *pass) wsHandlerMerge(handlers *ast.CompositeLit) {
	var found []*pushBody
	for _, h := range wsHandlers {
		kv := findKV(handlers, h.field)
		if kv == nil {
			continue
		}
		fn, ok := kv.Value.(*ast.FuncLit)
		if !ok {
			p.skip(RuleWsHandlers, kv.Pos(), h.field+" is not a function literal: merge it into OnData (ev.Role) by hand")
			continue
		}
		pb, why := p.pushBodyOf(h, fn)
		if pb == nil {
			p.skip(RuleWsHandlers, kv.Pos(), h.field+": "+why)
			continue
		}
		pb.kv = kv
		found = append(found, pb)
	}
	if len(found) == 0 {
		return
	}
	onData := findKV(handlers, "OnData")
	// two callbacks of one role (OnWsKline and OnWsData are both live events) cannot become two guards: the first
	// would return before the second; OnInfoBar never ran next to an OnData
	roles := map[string]int{}
	for _, pb := range found {
		roles[pb.h.role]++
	}
	var kept []*pushBody
	for _, pb := range found {
		switch {
		case roles[pb.h.role] > 1:
			p.skip(RuleWsHandlers, pb.kv.Pos(), pb.h.field+": shares the event role "+pb.h.role+" with another push callback: merge both into one OnData branch by hand")
		case pb.h.field == "OnInfoBar" && onData != nil:
			p.skip(RuleWsHandlers, pb.kv.Pos(), "OnInfoBar never ran while OnData was set (the old engine called one of them): delete it, or move its body into the OnData branch of ev.Role == strat.DataRoleInfo")
		default:
			kept = append(kept, pb)
		}
	}
	found = kept
	if len(found) == 0 {
		return
	}
	p.drops[banexgPath] = true                // the parameter types (banexg.Trade, ...) are gone
	p.drops[ormPath] = true                   // *orm.DataSeries of OnWsData
	p.drops["github.com/banbox/banta"] = true // *ta.BarEnv of OnInfoBar
	ev := p.freshName("ev")
	switch {
	case onData == nil:
		var sb strings.Builder
		sb.WriteString("OnData: func(" + found[0].job + " *" + p.sel("StratJob") + ", " + ev + " *" + p.sel("DataEvent") + ") {\n")
		for _, pb := range found {
			sb.WriteString(p.guard(pb, ev))
		}
		sb.WriteString("},\n")
		if !p.appendElement(handlers, sb.String()) {
			return
		}
	default:
		switch v := onData.Value.(type) {
		case *ast.FuncLit:
			if !p.insertGuards(v, found, ev) {
				return
			}
		case *ast.CallExpr:
			routed := p.routeLiteral(v)
			if routed == nil {
				p.skip(RuleWsHandlers, onData.Pos(), "OnData is not a function literal or strat.RouteData(strat.DataHandlers{...}): merge the push callbacks into it (ev.Role) by hand")
				return
			}
			var sb strings.Builder
			for _, pb := range found {
				field := map[string]string{"DataRoleTrades": "Trades", "DataRoleDepth": "Depth", "DataRoleLive": "Live"}[pb.h.role]
				if findKV(routed, field) != nil {
					p.skip(RuleWsHandlers, pb.kv.Pos(), "OnData already routes "+field+": merge "+pb.h.field+" into it by hand")
					return
				}
				sb.WriteString(field + ": func(" + pb.job + " *" + p.sel("StratJob") + ", " + ev + " *" + p.sel("DataEvent") + ") {\n" +
					pb.prelude(ev) + pb.body + "\n},\n")
			}
			if !p.appendElement(routed, sb.String()) {
				return
			}
		default:
			p.skip(RuleWsHandlers, onData.Pos(), "OnData is not a function literal or strat.RouteData(strat.DataHandlers{...}): merge the push callbacks into it (ev.Role) by hand")
			return
		}
	}
	for _, pb := range found {
		p.remove(RuleWsHandlers, pb.kv)
	}
}

// routeLiteral returns the DataHandlers literal of `strat.RouteData(strat.DataHandlers{...})`.
func (p *pass) routeLiteral(call *ast.CallExpr) *ast.CompositeLit {
	if !p.isStrat(call.Fun, "RouteData") || len(call.Args) != 1 {
		return nil
	}
	lit, ok := call.Args[0].(*ast.CompositeLit)
	if !ok || !p.isLit(lit, "DataHandlers") {
		return nil
	}
	return lit
}

// pushBodyOf extracts the parameters and the body of an old push callback.
func (p *pass) pushBodyOf(h wsHandler, fn *ast.FuncLit) (*pushBody, string) {
	var names []string
	for _, f := range fn.Type.Params.List {
		if len(f.Names) == 0 {
			names = append(names, "_")
			continue
		}
		for _, n := range f.Names {
			names = append(names, n.Name)
		}
	}
	if len(names) != 1+len(h.params) {
		return nil, "unexpected parameters: merge it into OnData (ev.Role) by hand"
	}
	used := map[string]bool{}
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok {
			used[id.Name] = true
		}
		return true
	})
	job := names[0]
	if job == "_" || job == "" {
		job = "s"
		if used[job] {
			job = p.freshName("job")
		}
	}
	pb := &pushBody{h: h, job: job}
	body := string(p.src[p.off(fn.Body.Lbrace)+1 : p.off(fn.Body.Rbrace)])
	pb.body = body
	if n := len(fn.Body.List); n > 0 {
		_, pb.lastRet = fn.Body.List[n-1].(*ast.ReturnStmt)
	}
	pb.prelude = func(ev string) string {
		var sb strings.Builder
		for i, tmpl := range h.params {
			name := names[1+i]
			if name == "_" || !used[name] {
				continue
			}
			sb.WriteString(name + " := " + strings.ReplaceAll(tmpl, "%s", ev) + "\n")
		}
		return sb.String()
	}
	return pb, ""
}

// guard is the `if ev.Role == role { ...; return }` block of one push callback.
func (p *pass) guard(pb *pushBody, ev string) string {
	text := "if " + ev + ".Role == " + p.sel(pb.h.role) + " {\n" + pb.prelude(ev) + pb.body
	if !pb.lastRet {
		text += "\nreturn"
	}
	return text + "\n}\n"
}

// insertGuards puts the guards of the push callbacks at the start of the body of an OnData function literal; the
// job variable of every guard is the function's own.
func (p *pass) insertGuards(fn *ast.FuncLit, found []*pushBody, ev string) bool {
	params := fn.Type.Params.List
	if len(params) != 2 || len(params[0].Names) != 1 || len(params[1].Names) > 1 {
		p.skip(RuleWsHandlers, fn.Pos(), "OnData has unexpected parameters: merge the push callbacks into it (ev.Role) by hand")
		return false
	}
	job := params[0].Names[0].Name
	evName := ev
	if len(params[1].Names) == 1 && params[1].Names[0].Name != "_" {
		evName = params[1].Names[0].Name
	} else if len(params[1].Names) == 1 {
		p.replace(RuleWsHandlers, params[1].Names[0].Pos(), params[1].Names[0].End(), ev)
	} else {
		p.replace(RuleWsHandlers, params[1].Type.Pos(), params[1].Type.Pos(), ev+" ")
	}
	var sb strings.Builder
	sb.WriteString("\n")
	for _, pb := range found {
		g := *pb
		if g.job != job {
			// the callback named its job differently: bind that name to the OnData job
			inner := g.body
			g.body = "\n" + g.job + " := " + job + "\n_ = " + g.job + "\n" + inner
		}
		sb.WriteString(p.guard(&g, evName))
	}
	return p.replace(RuleWsHandlers, fn.Body.Lbrace+1, fn.Body.Lbrace+1, sb.String())
}

// appendElement adds an element at the end of a composite literal.
func (p *pass) appendElement(lit *ast.CompositeLit, text string) bool {
	at := lit.Rbrace
	prefix := "\n"
	if n := len(lit.Elts); n > 0 {
		end := p.off(lit.Elts[n-1].End())
		rest := strings.TrimLeft(string(p.src[end:p.off(lit.Rbrace)]), " \t\r\n")
		if !strings.HasPrefix(rest, ",") {
			prefix = ",\n"
		}
	}
	return p.replace(RuleWsHandlers, at, at, prefix+text)
}
