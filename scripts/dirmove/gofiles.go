package main

import (
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// skipDir reports the directories the walkers never enter.
func skipDir(name string) bool {
	switch name {
	case "node_modules", "vendor", "testdata_ignored":
		return true
	}
	return strings.HasPrefix(name, ".") && name != "."
}

// walkFiles calls fn with the slash-relative path of every file below the root that has one of the suffixes.
func (p *plan) walkFiles(suffixes []string, fn func(rel string, data []byte) error) error {
	return filepath.WalkDir(p.Root, func(abs string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if skipDir(d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		for _, s := range suffixes {
			if strings.HasSuffix(d.Name(), s) {
				rel, _ := filepath.Rel(p.Root, abs)
				data, err := os.ReadFile(abs)
				if err != nil {
					return err
				}
				return fn(filepath.ToSlash(rel), data)
			}
		}
		return nil
	})
}

func (p *plan) writeFile(rel string, data []byte) error {
	if p.DryRun {
		return nil
	}
	return os.WriteFile(filepath.Join(p.Root, rel), data, 0o644)
}

// importRewriter rewrites "<module>/<old>[/sub]" occurrences (import specs, go list filters, comments).
func (p *plan) importRewriter() func(string) string {
	var alts []string
	for _, m := range p.pathMoves() {
		alts = append(alts, regexp.QuoteMeta(m.Old))
	}
	if len(alts) == 0 {
		return func(s string) string { return s }
	}
	re := regexp.MustCompile(regexp.QuoteMeta(p.Mod) + `/(` + strings.Join(alts, "|") + `)((?:/[\w.-]+)*)([^\w/-]|$)`)
	return func(s string) string {
		return re.ReplaceAllStringFunc(s, func(hit string) string {
			sub := re.FindStringSubmatch(hit)
			mapped, _ := p.mapPath(sub[1] + sub[2])
			return p.Mod + "/" + mapped + sub[3]
		})
	}
}

// rewriteGo rewrites import paths in every Go file, renames package qualifiers for pkg= moves and gofmts
// the files it changed.
func (p *plan) rewriteGo() error {
	rewrite := p.importRewriter()
	changed, renamed := 0, 0
	fileKey := p.fileKeyRewriter()
	err := p.walkFiles([]string{".go"}, func(rel string, data []byte) error {
		out := fileKey(rewrite(string(data)))
		out, n, err := p.renameQualifiers(rel, out)
		if err != nil {
			return err
		}
		if out == string(data) {
			return nil
		}
		changed++
		renamed += n
		src, err := format.Source([]byte(out))
		if err != nil {
			return fmt.Errorf("%s: gofmt: %w", rel, err)
		}
		return p.writeFile(rel, src)
	})
	p.Out("go     %d files with rewritten imports, %d package-qualifier renames", changed, renamed)
	return err
}

// renameQualifiers applies the pkg= renames to the importers of a moved package: the import keeps the new
// package name's selectors, or an alias with the old name when the new name is already used in the file.
func (p *plan) renameQualifiers(rel, text string) (string, int, error) {
	total := 0
	for _, m := range p.pathMoves() {
		if m.Pkg == "" || !strings.Contains(text, p.Mod+"/"+m.New+`"`) {
			continue
		}
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, rel, text, parser.ParseComments)
		if err != nil {
			return text, total, fmt.Errorf("%s: %w", rel, err)
		}
		edits := qualifierEdits(fset, f, p.Mod+"/"+m.New, path.Base(m.Old), m.Pkg)
		text = applyEdits(text, edits)
		total += len(edits)
	}
	return text, total, nil
}

type edit struct {
	Off, Len int
	Text     string
}

func applyEdits(text string, edits []edit) string {
	sort.Slice(edits, func(i, j int) bool { return edits[i].Off > edits[j].Off })
	for _, e := range edits {
		text = text[:e.Off] + e.Text + text[e.Off+e.Len:]
	}
	return text
}

func qualifierEdits(fset *token.FileSet, f *ast.File, importPath, oldName, newName string) []edit {
	var spec *ast.ImportSpec
	used := map[string]bool{}
	for _, s := range f.Imports {
		p, _ := strconv.Unquote(s.Path.Value)
		if p == importPath {
			spec = s
		}
		used[importName(s, p)] = true
	}
	if spec == nil || spec.Name != nil {
		return nil // not imported, or already aliased: the selectors keep working
	}
	if used[newName] && newName != oldName || identUsed(f, newName) {
		off := fset.Position(spec.Path.Pos()).Offset
		return []edit{{off, 0, oldName + " "}}
	}
	var edits []edit
	ast.Inspect(f, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok {
			if id, ok := sel.X.(*ast.Ident); ok && id.Name == oldName && id.Obj == nil {
				edits = append(edits, edit{fset.Position(id.Pos()).Offset, len(oldName), newName})
			}
		}
		return true
	})
	return edits
}

func importName(s *ast.ImportSpec, p string) string {
	if s.Name != nil {
		return s.Name.Name
	}
	return path.Base(p)
}

// identUsed reports whether name occurs as a plain identifier (not as a selected field or method).
func identUsed(f *ast.File, name string) bool {
	sels := map[*ast.Ident]bool{}
	ast.Inspect(f, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok {
			sels[sel.Sel] = true
		}
		return true
	})
	found := false
	ast.Inspect(f, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok && id.Name == name && !sels[id] {
			found = true
		}
		return !found
	})
	return found
}

// fileKeyRewriter rewrites allowlist keys of the form "<file>.go|<site>" that Go tests keep for moved files.
func (p *plan) fileKeyRewriter() func(string) string {
	re := regexp.MustCompile(`"` + p.pathAlt() + `((?:/[\w.-]+)*\.go)\|`)
	return func(s string) string {
		return re.ReplaceAllStringFunc(s, func(hit string) string {
			sub := re.FindStringSubmatch(hit)
			mapped, _ := p.mapPath(sub[1] + sub[2])
			return `"` + mapped + `|`
		})
	}
}
