package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// moveDirs relocates the directories. Moves run parent first; a child's current location follows the moves
// already done (tools/dataio is found under cli/tool/offline once tools moved), so each directory is moved
// exactly once and a rerun finds every destination in place.
func (p *plan) moveDirs() error {
	var dirMoves []move
	for _, m := range p.Moves {
		if !m.Forget {
			dirMoves = append(dirMoves, m)
		}
	}
	sort.SliceStable(dirMoves, func(i, j int) bool {
		return strings.Count(dirMoves[i].Old, "/") < strings.Count(dirMoves[j].Old, "/")
	})
	var done []move
	for _, m := range dirMoves {
		if err := p.applyMove(m, followMoves(m.Old, done)); err != nil {
			return err
		}
		done = append(done, m)
	}
	return nil
}

// followMoves maps a path through the moves already applied, in order.
func followMoves(rel string, done []move) string {
	for _, d := range done {
		if d.Rm {
			continue
		}
		if rel == d.Old {
			rel = d.New
		} else if strings.HasPrefix(rel, d.Old+"/") {
			rel = d.New + rel[len(d.Old):]
		}
	}
	return rel
}

func (p *plan) applyMove(m move, cur string) error {
	if m.Rm {
		return p.removeDir(cur)
	}
	if !p.exists(cur) && !(p.DryRun && p.exists(m.Old)) {
		if p.exists(m.New) {
			p.Out("skip   %s -> %s (already moved)", m.Old, m.New)
			return nil
		}
		return fmt.Errorf("move %s: neither %s nor %s exists", m.Old, cur, m.New)
	}
	if p.exists(m.New) {
		return fmt.Errorf("move %s: destination %s already exists", m.Old, m.New)
	}
	p.Out("git mv %s -> %s", cur, m.New)
	if p.DryRun {
		return nil
	}
	if err := os.MkdirAll(filepath.Join(p.Root, filepath.Dir(m.New)), 0o755); err != nil {
		return err
	}
	if err := p.git("mv", cur, m.New); err != nil {
		return err
	}
	p.pruneEmptyParents(cur)
	return p.renamePackage(m)
}

func (p *plan) removeDir(cur string) error {
	if !p.exists(cur) {
		return nil
	}
	p.Out("git rm  %s", cur)
	if p.DryRun {
		return nil
	}
	if err := p.git("rm", "-rq", "--ignore-unmatch", cur); err != nil {
		return err
	}
	if left, _ := os.ReadDir(filepath.Join(p.Root, cur)); len(left) > 0 {
		p.Out("note   %s still holds %d untracked/ignored entries; delete them by hand", cur, len(left))
	}
	return nil
}

func (p *plan) git(args ...string) error {
	cmd := exec.Command("git", args...)
	cmd.Dir = p.Root
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("git %s: %w\n%s", strings.Join(args, " "), err, out)
	}
	return nil
}

// renamePackage rewrites the package clause of the moved directory (and of its external test package).
func (p *plan) renamePackage(m move) error {
	if m.Pkg == "" {
		return nil
	}
	files, _ := filepath.Glob(filepath.Join(p.Root, m.New, "*.go"))
	clause := regexp.MustCompile(`(?m)^package[ \t]+\w+?(_test)?[ \t]*$`)
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		out := clause.ReplaceAllStringFunc(string(data), func(s string) string {
			if strings.HasSuffix(strings.TrimSpace(s), "_test") {
				return "package " + m.Pkg + "_test"
			}
			return "package " + m.Pkg
		})
		if out != string(data) {
			if err := os.WriteFile(f, []byte(out), 0o644); err != nil {
				return err
			}
		}
	}
	return nil
}

// pruneEmptyParents removes the now-empty ancestors a move left behind (quant/ after quant/risk moved).
func (p *plan) pruneEmptyParents(rel string) {
	for dir := filepath.Dir(rel); dir != "." && dir != "/"; dir = filepath.Dir(dir) {
		if os.Remove(filepath.Join(p.Root, dir)) != nil {
			return
		}
	}
}
