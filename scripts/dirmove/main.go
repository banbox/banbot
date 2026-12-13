// Command dirmove applies a directory-move list to the repository: it runs git mv, rewrites Go import
// paths (and package names for moves that rename the package), updates the internal/archtest layer tables
// and allowlists, and rewrites package paths in the project docs.
//
//	go run ./scripts/dirmove -dry-run              # print the plan, change nothing
//	go run ./scripts/dirmove                       # apply scripts/dirmove/moves.txt
//	go run ./scripts/dirmove -docs                 # also rewrite doc/*.md, README.md, AGENTS.md
//
// The tool is idempotent: a move whose source is gone and whose destination exists is skipped, and a
// rewrite whose old path no longer occurs changes nothing. Move list format (see moves.txt):
//
//	<old> <new> [pkg=<newname>]   move the directory; pkg= renames the package clause and its users
//	rm <path>                     git rm the directory
//	forget <path>                 drop the "<path>": N, entry from the archtest layer table
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type move struct {
	Old, New string
	Pkg      string // new package name, "" keeps the name
	Rm       bool
	Forget   bool
}

// plan is the parsed move list plus the module path.
type plan struct {
	Mod    string
	Moves  []move
	Root   string
	DryRun bool
	Docs   bool
	Out    func(format string, a ...any)
}

func main() {
	root := flag.String("root", ".", "repository root")
	list := flag.String("moves", "scripts/dirmove/moves.txt", "move list file (relative to root)")
	dry := flag.Bool("dry-run", false, "print the planned changes without touching the tree")
	docs := flag.Bool("docs", false, "also rewrite package paths in doc/*.md, README.md and AGENTS.md")
	flag.Parse()
	p, err := loadPlan(*root, *list)
	if err != nil {
		fmt.Fprintln(os.Stderr, "dirmove:", err)
		os.Exit(2)
	}
	p.DryRun, p.Docs = *dry, *docs
	p.Out = func(format string, a ...any) { fmt.Printf(format+"\n", a...) }
	if err := p.run(); err != nil {
		fmt.Fprintln(os.Stderr, "dirmove:", err)
		os.Exit(1)
	}
}

func (p *plan) run() error {
	steps := []func() error{p.moveDirs, p.rewriteGo, p.rewriteArchtest, p.rewriteDocs}
	for _, step := range steps {
		if err := step(); err != nil {
			return err
		}
	}
	return nil
}

func loadPlan(root, list string) (*plan, error) {
	mod, err := modulePath(root)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(filepath.Join(root, list))
	if err != nil {
		return nil, err
	}
	moves, err := parseMoves(string(data))
	if err != nil {
		return nil, err
	}
	return &plan{Mod: mod, Moves: moves, Root: root}, nil
}

func modulePath(root string) (string, error) {
	data, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(data), "\n") {
		if f := strings.Fields(line); len(f) == 2 && f[0] == "module" {
			return f[1], nil
		}
	}
	return "", fmt.Errorf("no module line in go.mod")
}

func parseMoves(text string) ([]move, error) {
	var out []move
	for i, line := range strings.Split(text, "\n") {
		if j := strings.Index(line, "#"); j >= 0 {
			line = line[:j]
		}
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		m, err := parseMoveLine(f)
		if err != nil {
			return nil, fmt.Errorf("moves line %d: %w", i+1, err)
		}
		out = append(out, m)
	}
	return out, nil
}

func parseMoveLine(f []string) (move, error) {
	switch {
	case f[0] == "rm" && len(f) == 2:
		return move{Old: clean(f[1]), Rm: true}, nil
	case f[0] == "forget" && len(f) == 2:
		return move{Old: clean(f[1]), Forget: true}, nil
	case len(f) == 2 || len(f) == 3 && strings.HasPrefix(f[2], "pkg="):
		m := move{Old: clean(f[0]), New: clean(f[1])}
		if len(f) == 3 {
			m.Pkg = strings.TrimPrefix(f[2], "pkg=")
		}
		return m, nil
	}
	return move{}, fmt.Errorf("want '<old> <new> [pkg=name]', 'rm <path>' or 'forget <path>', got %q", strings.Join(f, " "))
}

func clean(s string) string { return strings.Trim(filepath.ToSlash(filepath.Clean(s)), "/") }

// pathMoves returns the moves that relocate a package path (not rm/forget), longest old path first so a
// child that moves elsewhere wins over its parent.
func (p *plan) pathMoves() []move {
	var out []move
	for _, m := range p.Moves {
		if !m.Rm && !m.Forget {
			out = append(out, m)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return len(out[i].Old) > len(out[j].Old) })
	return out
}

// mapPath maps a repo-relative path through the longest matching move.
func (p *plan) mapPath(rel string) (string, bool) {
	for _, m := range p.pathMoves() {
		if rel == m.Old {
			return m.New, true
		}
		if strings.HasPrefix(rel, m.Old+"/") {
			return m.New + rel[len(m.Old):], true
		}
	}
	return rel, false
}

func (p *plan) exists(rel string) bool {
	_, err := os.Stat(filepath.Join(p.Root, rel))
	return err == nil
}
