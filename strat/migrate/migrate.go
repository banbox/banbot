// Package migrate is the official strategy source migrator (`banbot tool migrate-strategy`). It rewrites Go
// strategy sources written for the v0.9.6 strategy API to the current API by the mechanical rows of the
// migration tables in bandoc/*/guide/strat_api_migration.md. It works on syntax only (go/parser), applies
// text edits at AST positions so comments and layout survive, runs until nothing changes (idempotent), and
// reports every site that needs a human decision with file:line (MigrateSource); the batch command in cli/tool walks the files.
package migrate

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"sort"
	"strings"
)

const (
	stratPath   = "github.com/banbox/banbot/strat"
	corePath    = "github.com/banbox/banbot/core"
	kitPath     = "github.com/banbox/banbot/strat/kit"
	enginePath  = "github.com/banbox/banbot/strat/engine"
	maxPasses   = 12
	reasonOwner = "manual"
)

// Item is one applied rewrite or one skipped site.
type Item struct {
	Rule string `json:"rule"`
	// Line is the line of the site in the original file, before the migration. MigrateSource converts it from the
	// coordinates of the pass that found the site (an intermediate source after the earlier rewrites).
	Line int `json:"line"`
	// NewLine is the line of the same site in the migrated file as MigrateSource returns it (an applied rewrite: the
	// line of its replacement); 0 when a rewrite removed the site, so the migrated file has no counterpart.
	NewLine int `json:"new_line,omitempty"`
	// off is the byte offset of the site in the source of the pass that found it.
	off    int
	Reason string `json:"reason,omitempty"`
	// Suggest is the replacement to put at the site (a code fragment or an instruction), empty when the reason
	// already says what to do.
	Suggest string `json:"suggest,omitempty"`
}

// FileResult is the outcome for one source file.
type FileResult struct {
	Path    string `json:"path"`
	Changed bool   `json:"changed"`
	Applied []Item `json:"applied"`
	Skipped []Item `json:"skipped"`
	Review  []Item `json:"review"`
	// approx is set when a rewrite step could not be mapped token by token (the lines are then approximate); the
	// tests require it to stay false.
	approx bool
}

type edit struct {
	start, end int
	text       string
}

type pass struct {
	fset  *token.FileSet
	src   []byte
	file  *ast.File
	names struct{ strat, core string }
	jobs  map[string]bool // identifiers known to hold a *strat.StratJob
	envs  map[string]bool // identifiers known to hold a *ta.BarEnv
	// insVars hold a value that was an *orm.ExSymbol (now *orm.Instrument)
	insVars map[string]bool
	// colls are the identifiers (and selector names) holding slices/maps of jobs, with their nesting depth: an
	// index of a depth-1 collection (`jobs[0]`) is a job
	colls map[string]int
	// selector names (struct fields, `x.job`) known to hold a *strat.StratJob
	jobFields map[string]bool

	imps  map[string]string // local package name -> import path
	drops map[string]bool   // import paths to remove when the rewrites left them unused
	stack []ast.Node        // ancestors of the node being visited
	// idents are all identifiers of the file (for fresh names); hoist is the declaration the call being
	// rewritten needs before its statement
	idents map[string]bool
	hoist  *hoist
	// shortOverride / valueTexts replace the side and the field values of the EnterReq literal being converted
	// (request variables whose fields are read later keep a local mirror of the field)
	shortOverride string
	valueTexts    map[string]string
	enterVarDone  map[*ast.AssignStmt]bool
	enterVarWhy   string
	opts          Options
	localNames    map[string]bool
	flagsAdded    map[*ast.CompositeLit]map[string]bool
	enteredHelper string

	edits   []edit
	applied []Item
	skipped []Item
	review  []Item
	// convertedExit are the local `*ExitReq` closures rewritten together with their OnCheckExit handler
	convertedExit map[*ast.FuncLit]bool
	imports       map[string]bool // import paths the edits need
}

func (p *pass) line(pos token.Pos) int { return p.fset.Position(pos).Line }
func (p *pass) off(pos token.Pos) int  { return p.fset.Position(pos).Offset }
func (p *pass) text(n ast.Node) string { return string(p.src[p.off(n.Pos()):p.off(n.End())]) }

// replace queues an edit of [start,end) unless it overlaps one queued earlier in the pass.
func (p *pass) replace(rule string, from, to token.Pos, text string) bool {
	e := edit{p.off(from), p.off(to), text}
	for _, o := range p.edits {
		if e.start < o.end && o.start < e.end || e.start == o.start && e.end == o.end {
			return false
		}
		if e.start == e.end && (e.start > o.start && e.start < o.end) {
			return false
		}
	}
	p.edits = append(p.edits, e)
	p.applied = append(p.applied, Item{Rule: rule, Line: p.line(from), off: p.off(from)})
	return true
}

func (p *pass) skip(rule string, pos token.Pos, reason string, suggest ...string) {
	p.skipped = append(p.skipped, Item{Rule: rule, Line: p.line(pos), off: p.off(pos), Reason: reason, Suggest: strings.Join(suggest, " ")})
}

func (p *pass) note(rule string, pos token.Pos, reason string, suggest ...string) {
	p.review = append(p.review, Item{Rule: rule, Line: p.line(pos), off: p.off(pos), Reason: reason, Suggest: strings.Join(suggest, " ")})
}

// remove deletes a list element with its trailing comma.
func (p *pass) remove(rule string, n ast.Node) bool {
	end := p.off(n.End())
	for end < len(p.src) && (p.src[end] == ' ' || p.src[end] == '\t') {
		end++
	}
	if end < len(p.src) && p.src[end] == ',' {
		end++
	}
	return p.replace(rule, n.Pos(), p.fset.File(n.Pos()).Pos(end), "")
}

func (p *pass) sel(name string) string { return p.names.strat + "." + name }

func importName(spec *ast.ImportSpec, def string) string {
	if spec.Name != nil {
		return spec.Name.Name
	}
	return def
}

func (p *pass) scan() bool {
	p.imps = map[string]string{}
	for _, spec := range p.file.Imports {
		path := strings.Trim(spec.Path.Value, `"`)
		if spec.Name == nil || (spec.Name.Name != "_" && spec.Name.Name != ".") {
			p.imps[importBase(spec)] = path
		}
		switch path {
		case stratPath:
			p.names.strat = importName(spec, "strat")
		case corePath:
			p.names.core = importName(spec, "core")
		}
	}
	p.jobs = map[string]bool{}
	p.jobFields = map[string]bool{}
	if p.names.strat == "" || p.names.strat == "_" || p.names.strat == "." {
		// a main.go imports the process entry but no strat: only the package-level moves apply
		p.names.strat = ""
		for _, path := range p.imps {
			if path == entryPath {
				return true
			}
		}
		return p.factorImported()
	}
	p.scanJobs()
	p.scanEnvs()
	return true
}

// factorImported reports whether the file imports a package of the v0.9 factor API.
func (p *pass) factorImported() bool {
	for _, path := range p.imps {
		if path == factorPath || path == statisticsPath {
			return true
		}
	}
	return false
}

// scanJobs finds the identifiers that hold jobs, and the ones that hold collections of them.
func (p *pass) scanJobs() {
	p.colls = map[string]int{}
	colls := p.colls
	isJobType := func(e ast.Expr) bool {
		star, ok := e.(*ast.StarExpr)
		return ok && p.isStrat(star.X, "StratJob")
	}
	var collDepth func(e ast.Expr) int
	collDepth = func(e ast.Expr) int {
		var elem ast.Expr
		switch t := e.(type) {
		case *ast.ArrayType:
			elem = t.Elt
		case *ast.MapType:
			elem = t.Value
		default:
			return 0
		}
		if isJobType(elem) {
			return 1
		}
		if d := collDepth(elem); d > 0 {
			return d + 1
		}
		return 0
	}
	ast.Inspect(p.file, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.Field:
			for _, name := range x.Names {
				switch {
				case name.Name == "_":
				case isJobType(x.Type):
					p.jobs[name.Name] = true
					p.jobFields[name.Name] = true
				case collDepth(x.Type) > 0:
					colls[name.Name] = collDepth(x.Type)
				}
			}
		case *ast.ValueSpec:
			for _, name := range x.Names {
				if x.Type != nil && isJobType(x.Type) {
					p.jobs[name.Name] = true
				} else if x.Type != nil && name.Name != "_" && collDepth(x.Type) > 0 {
					colls[name.Name] = collDepth(x.Type)
				}
			}
		case *ast.AssignStmt:
			// `list := make([]*strat.StratJob, 0, n)` / `list := []*strat.StratJob{...}`
			if len(x.Lhs) == len(x.Rhs) {
				for i, lhs := range x.Lhs {
					id, ok := lhs.(*ast.Ident)
					if !ok || id.Name == "_" {
						continue
					}
					var typ ast.Expr
					switch rhs := x.Rhs[i].(type) {
					case *ast.CompositeLit:
						typ = rhs.Type
					case *ast.CallExpr:
						if fn, isID := rhs.Fun.(*ast.Ident); isID && (fn.Name == "make" || fn.Name == "new") && len(rhs.Args) > 0 {
							typ = rhs.Args[0]
						} else if isID && fn.Name == "append" && len(rhs.Args) > 0 {
							// `append([]*strat.StratJob(nil), jobs...)`: a copy of a collection of jobs
							switch first := rhs.Args[0].(type) {
							case *ast.CallExpr:
								typ = first.Fun
							case *ast.Ident:
								if colls[first.Name] > 0 {
									colls[id.Name] = colls[first.Name]
								}
							}
						}
					}
					if typ != nil && collDepth(typ) > 0 {
						colls[id.Name] = collDepth(typ)
					}
				}
			}
		}
		return true
	})
	p.scanJobRanges(colls)
}

// scanJobRanges marks `for _, j := range jobs` values over collections of jobs.
func (p *pass) scanJobRanges(colls map[string]int) {
	// `for _, j := range jobs` over a collection of jobs
	ast.Inspect(p.file, func(n ast.Node) bool {
		if r, ok := n.(*ast.RangeStmt); ok {
			coll, isID := r.X.(*ast.Ident)
			val, hasVal := r.Value.(*ast.Ident)
			if sel, isSel := r.X.(*ast.SelectorExpr); isSel && colls[sel.Sel.Name] > 0 {
				coll, isID = sel.Sel, true
			}
			if isID && hasVal && colls[coll.Name] > 0 && val.Name != "_" {
				if colls[coll.Name] == 1 {
					p.jobs[val.Name] = true
				} else {
					colls[val.Name] = colls[coll.Name] - 1
				}
			}
		}
		return true
	})
}

// isStrat reports whether e is `<strat>.Name`.
func (p *pass) isStrat(e ast.Expr, name string) bool {
	s, ok := e.(*ast.SelectorExpr)
	if !ok || s.Sel.Name != name {
		return false
	}
	id, ok := s.X.(*ast.Ident)
	return ok && id.Name == p.names.strat
}

func (p *pass) isJob(e ast.Expr) bool {
	switch x := e.(type) {
	case *ast.Ident:
		return p.jobs[x.Name]
	case *ast.SelectorExpr:
		return p.jobFields[x.Sel.Name]
	case *ast.ParenExpr:
		return p.isJob(x.X)
	case *ast.IndexExpr:
		return p.collDepthOf(x.X) == 1
	}
	return false
}

// collDepthOf is the nesting depth of the collection of jobs e names (0 when it is not one): `jobs` is 1 for
// []*strat.StratJob, `jobs[i]` of a [][]*strat.StratJob is 1 too.
func (p *pass) collDepthOf(e ast.Expr) int {
	switch x := e.(type) {
	case *ast.Ident:
		return p.colls[x.Name]
	case *ast.SelectorExpr:
		return p.colls[x.Sel.Name]
	case *ast.ParenExpr:
		return p.collDepthOf(x.X)
	case *ast.IndexExpr:
		return max(p.collDepthOf(x.X)-1, 0)
	}
	return 0
}

// run walks the file once and queues the edits of every rule.
func (p *pass) run() {
	var stack []ast.Node
	ast.Inspect(p.file, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		var parent ast.Node
		if len(stack) > 0 {
			parent = stack[len(stack)-1]
		}
		stack = append(stack, n)
		p.stack = stack
		p.hazards(n)
		switch x := n.(type) {
		case *ast.CompositeLit:
			p.compositeLit(x)
		case *ast.MapType:
			p.jobEnvMap(x)
		case *ast.FuncDecl:
			p.eventParam(x.Type)
		case *ast.FuncLit:
			p.eventParam(x.Type)
		case *ast.CallExpr:
			p.callExpr(x)
			p.envDataDelete(x)
		case *ast.SelectorExpr:
			p.selectorExpr(x, parent, stack)
		case *ast.AssignStmt:
			p.assign(x)
			p.envDataAssign(x)
		case *ast.IndexExpr:
			if _, isAddr := parent.(*ast.UnaryExpr); !p.isAssignTarget(x, parent) && !isAddr {
				p.envDataRead(x)
			}
		case *ast.KeyValueExpr:
			p.keyValue(x, parent)
		case *ast.IfStmt:
			p.walletIf(x)
		}
		return true
	})
}

// migratePass rewrites src once.
func migratePass(name string, src []byte, opts Options) (out []byte, p *pass, err error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, name, src, parser.ParseComments)
	if err != nil {
		return nil, nil, err
	}
	p = &pass{fset: fset, src: src, file: file, imports: map[string]bool{}, drops: map[string]bool{}, opts: opts}
	if !p.scan() {
		return src, p, nil
	}
	p.run()
	if len(p.edits) == 0 {
		return src, p, nil
	}
	sort.Slice(p.edits, func(i, j int) bool {
		if p.edits[i].start != p.edits[j].start {
			return p.edits[i].start > p.edits[j].start
		}
		return p.edits[i].end > p.edits[j].end // an insertion at the start of a replaced range goes in last
	})
	out = append([]byte(nil), src...)
	for _, e := range p.edits {
		out = append(out[:e.start], append([]byte(e.text), out[e.end:]...)...)
	}
	return out, p, nil
}

// sites are the items of one list with the source (an index into tracker.sources) each was found in.
type sites struct {
	items   []Item
	sources []int
}

func (l *sites) add(items []Item, source int) {
	l.items = append(l.items, items...)
	for range items {
		l.sources = append(l.sources, source)
	}
}

// MigrateSource migrates one file. The result is gofmt-formatted when it changed; unchanged sources come back
// byte for byte. The lines of the items are those of the original file (Line) and of the returned source (NewLine).
func MigrateSource(name string, src []byte) ([]byte, *FileResult, error) {
	return MigrateSourceWith(name, src, Options{})
}

// Options are the values the migration cannot read from the source.
type Options struct {
	// StakeAmount is the stake_amount of the run configuration. With it set, the removed GetStakeAmount calls
	// become this constant (old GetStakeAmount returned the configured stake); without it they stay manual sites.
	StakeAmount float64
}

// MigrateSourceWith is MigrateSource with the run-specific Options.
func MigrateSourceWith(name string, src []byte, opts Options) ([]byte, *FileResult, error) {
	res := &FileResult{Path: name, Applied: []Item{}, Skipped: []Item{}, Review: []Item{}}
	trace := &tracker{sources: [][]byte{src}}
	var applied, skipped, review sites
	cur := src
	needs, drops := map[string]bool{}, map[string]bool{}
	for range maxPasses {
		next, p, err := migratePass(name, cur, opts)
		if err != nil {
			return nil, nil, err
		}
		for path := range p.imports {
			needs[path] = true
		}
		for path := range p.drops {
			drops[path] = true
		}
		k := len(trace.stages)
		if len(p.edits) == 0 {
			skipped.add(p.skipped, k)
			break
		}
		applied.add(p.applied, k)
		review.add(p.review, k)
		formatted, ferr := format.Source(next)
		if ferr != nil {
			return nil, nil, fmt.Errorf("%s: rewrite produced invalid Go: %w", name, ferr)
		}
		trace.stages = append(trace.stages, newStage(cur, p.edits, next, formatted))
		trace.sources = append(trace.sources, formatted)
		cur = formatted
	}
	out := src
	if len(applied.items) > 0 {
		var importStage *stage
		var err error
		if out, importStage, err = fixImports(name, cur, needs, drops); err != nil {
			return nil, nil, err
		}
		trace.stages = append(trace.stages, importStage)
		trace.sources = append(trace.sources, out)
		res.Changed = !bytes.Equal(out, src)
		// Skipped sites of the last pass refer to the source before the imports were fixed; re-run once on the
		// migrated file to be exact.
		if res.Changed {
			if _, p, perr := migratePass(name, out, opts); perr == nil {
				skipped = sites{}
				skipped.add(p.skipped, len(trace.stages))
			}
		}
	}
	skipped.add(outsideItems(name, out, skipped.items), len(trace.sources)-1)
	trace.convert(res, applied, skipped, review)
	return out, res, nil
}
