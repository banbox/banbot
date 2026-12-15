// Package migrate is the official strategy source migrator (`banbot tool migrate-strategy`). It rewrites Go
// strategy sources written for the v0.9.6 strategy API to the current API by the mechanical rows of the
// migration tables in bandoc/*/guide/strat_api_migration.md. It works on syntax only (go/parser), applies
// text edits at AST positions so comments and layout survive, runs until nothing changes (idempotent), and
// reports every site that needs a human decision with file:line.
package migrate

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// SchemaVersion is the version of the Report JSON shape (2: items carry `suggest`).
const SchemaVersion = 2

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
	Rule   string `json:"rule"`
	Line   int    `json:"line"`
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
}

// Failure is one file that could not be parsed, rewritten or written; the run goes on without it.
type Failure struct {
	Path  string `json:"path"`
	Error string `json:"error"`
}

// Report is the stable JSON contract of `tool migrate-strategy --json`. It lists paths, rule ids, lines and
// fixed reasons only, never source text.
type Report struct {
	SchemaVersion int           `json:"schema_version"`
	DryRun        bool          `json:"dry_run"`
	Files         []*FileResult `json:"files"`
	Changed       int           `json:"changed_files"`
	Applied       int           `json:"applied"`
	Skipped       int           `json:"skipped"`
	Failed        []Failure     `json:"failed"`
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

	edits   []edit
	applied []Item
	skipped []Item
	review  []Item
	imports map[string]bool // import paths the edits need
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
	p.applied = append(p.applied, Item{Rule: rule, Line: p.line(from)})
	return true
}

func (p *pass) skip(rule string, pos token.Pos, reason string, suggest ...string) {
	p.skipped = append(p.skipped, Item{Rule: rule, Line: p.line(pos), Reason: reason, Suggest: strings.Join(suggest, " ")})
}

func (p *pass) note(rule string, pos token.Pos, reason string, suggest ...string) {
	p.review = append(p.review, Item{Rule: rule, Line: p.line(pos), Reason: reason, Suggest: strings.Join(suggest, " ")})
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
		return false
	}
	p.scanJobs()
	p.scanEnvs()
	return true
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
		}
		return true
	})
}

// migratePass rewrites src once.
func migratePass(name string, src []byte) (out []byte, p *pass, err error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, name, src, parser.ParseComments)
	if err != nil {
		return nil, nil, err
	}
	p = &pass{fset: fset, src: src, file: file, imports: map[string]bool{}, drops: map[string]bool{}}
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

// MigrateSource migrates one file. The result is gofmt-formatted when it changed; unchanged sources come back
// byte for byte.
func MigrateSource(name string, src []byte) ([]byte, *FileResult, error) {
	res := &FileResult{Path: name, Applied: []Item{}, Skipped: []Item{}, Review: []Item{}}
	cur := src
	needs, drops := map[string]bool{}, map[string]bool{}
	for range maxPasses {
		next, p, err := migratePass(name, cur)
		if err != nil {
			return nil, nil, err
		}
		for path := range p.imports {
			needs[path] = true
		}
		for path := range p.drops {
			drops[path] = true
		}
		if len(p.edits) == 0 {
			res.Skipped = append(res.Skipped, p.skipped...)
			break
		}
		res.Applied = append(res.Applied, p.applied...)
		res.Review = append(res.Review, p.review...)
		cur = next
		if formatted, ferr := format.Source(cur); ferr == nil {
			cur = formatted
		} else {
			return nil, nil, fmt.Errorf("%s: rewrite produced invalid Go: %w", name, ferr)
		}
	}
	if len(res.Applied) == 0 {
		res.Skipped = withOutside(name, src, res.Skipped)
		return src, res, nil
	}
	out, err := fixImports(name, cur, needs, drops)
	if err != nil {
		return nil, nil, err
	}
	res.Changed = !bytes.Equal(out, src)
	// Review/skip lines of the last pass refer to the migrated file; re-run once to be exact.
	if res.Changed {
		if _, p, perr := migratePass(name, out); perr == nil {
			res.Skipped = p.skipped
		}
	}
	res.Skipped = withOutside(name, out, res.Skipped)
	return out, res, nil
}

// MigrateDir migrates every .go file under dir (testdata and hidden directories excluded unless dir itself is one).
// Nothing is written when dryRun is set. A file that cannot be read, parsed or written is listed in
// Report.Failed and skipped; the other files are still migrated.
func MigrateDir(dir string, dryRun bool) (*Report, error) {
	rep := &Report{SchemaVersion: SchemaVersion, DryRun: dryRun, Files: []*FileResult{}, Failed: []Failure{}}
	fail := func(path string, err error) {
		rel := path
		if r, rerr := filepath.Rel(dir, path); rerr == nil {
			rel = filepath.ToSlash(r)
		}
		rep.Failed = append(rep.Failed, Failure{Path: rel, Error: strings.TrimPrefix(err.Error(), path+":")})
	}
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != dir && (strings.HasPrefix(d.Name(), ".") || d.Name() == "vendor") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			fail(path, err)
			return nil
		}
		out, res, err := MigrateSource(path, src)
		if err != nil {
			fail(path, err)
			return nil
		}
		if rel, rerr := filepath.Rel(dir, path); rerr == nil {
			res.Path = filepath.ToSlash(rel)
		}
		if res.Changed && !dryRun {
			if err := os.WriteFile(path, out, 0o644); err != nil {
				fail(path, err)
				return nil
			}
		}
		for _, list := range []*[]Item{&res.Applied, &res.Skipped, &res.Review} {
			if *list == nil {
				*list = []Item{} // JSON arrays, never null
			}
		}
		if res.Changed || len(res.Skipped) > 0 || len(res.Review) > 0 {
			rep.Files = append(rep.Files, res)
			if res.Changed {
				rep.Changed++
			}
			rep.Applied += len(res.Applied)
			rep.Skipped += len(res.Skipped)
		}
		return nil
	})
	return rep, err
}
