package migrate

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// corpusCompileFloor is the number of corpus files (of corpusSize) that compile after migration. It only goes up:
// a rule change that loses a compiling file fails the test, a rule that gains one raises this number.
const (
	corpusSize = 77
	// corpusSilentCeiling is the number of non-compiling files for which the migrator reported nothing (no
	// manual site, no review note). Those are fixture defects (files that never compiled against any SDK) or
	// missing rules; the number only goes down.
	corpusSilentCeiling = 13
	corpusCompileFloor  = 53
	// corpusStableFloor is the number of corpus files that compile after migration AND name nothing outside the
	// stable import set: what a host that checks imports by symbol accepts without a manual edit. It only goes up.
	corpusStableFloor = 46
)

type corpusFile struct {
	Name string // group/file.go
	Src  []byte
}

// loadCorpus reads the real-world old-API strategies of testdata/corpus/old, grouped by their source package
// (ma, grid: banstrats packages; repo, tl: standalone strategy files).
func loadCorpus(t *testing.T) []corpusFile {
	t.Helper()
	paths, _ := filepath.Glob("testdata/corpus/old/*/*.go.txt")
	sort.Strings(paths)
	var out []corpusFile
	for _, p := range paths {
		src, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		rel, _ := filepath.Rel("testdata/corpus/old", p)
		out = append(out, corpusFile{Name: strings.TrimSuffix(filepath.ToSlash(rel), ".txt"), Src: src})
	}
	return out
}

var (
	pkgClause = regexp.MustCompile(`(?m)^package\s+\w+`)
	errLine   = regexp.MustCompile(`^(?:\./)?(\S+?\.go):(\d+):(\d+): (.*)$`)
)

// corpusUnit is the compile unit a corpus file belongs to: the files of the multi-file packages (ma, grid) are
// compiled together, every other file is a package of its own.
func corpusUnit(name string) string {
	if group, _, ok := strings.Cut(name, "/"); ok && (group == "ma" || group == "grid") {
		return group
	}
	return name
}

// compileEach builds the sources unit by unit (see corpusUnit) and returns the compiler messages per file name;
// a name without messages compiled.
func compileEach(t *testing.T, srcs map[string][]byte) map[string][]string {
	t.Helper()
	tmp := scratchModule(t)
	type unit struct{ files map[string]string } // file base name -> corpus name
	units := map[string]*unit{}                 // dir -> unit
	byUnit := map[string]string{}               // unit key -> dir
	var names []string
	for n := range srcs {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		key := corpusUnit(n)
		d, ok := byUnit[key]
		if !ok {
			d = fmt.Sprintf("p%03d", len(byUnit))
			byUnit[key] = d
			units[d] = &unit{files: map[string]string{}}
			if err := os.MkdirAll(filepath.Join(tmp, d), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		base := strings.ReplaceAll(filepath.Base(n), ".", "_") + ".go"
		units[d].files[base] = n
		body := pkgClause.ReplaceAll(srcs[n], []byte("package pk"))
		if err := os.WriteFile(filepath.Join(tmp, d, base), body, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	run := func(args ...string) string {
		cmd := exec.Command("go", args...)
		cmd.Dir = tmp
		cmd.Env = append(os.Environ(), "GOFLAGS=-mod=mod")
		out, _ := cmd.CombinedOutput()
		return string(out)
	}
	res := map[string][]string{}
	var pkgs []string
	for d, u := range units {
		// go list reports load errors (unknown import path, syntax errors) per package without stopping.
		out := run("list", "-e", "-f", "{{if or .Error .DepsErrors}}{{.Error}}{{range .DepsErrors}} {{.Err}}{{end}}{{end}}", "./"+d)
		if msg := strings.TrimSpace(out); msg != "" {
			for _, n := range u.files {
				res[n] = append(res[n], "load: "+firstLine(msg))
			}
			continue
		}
		pkgs = append(pkgs, "./"+d)
	}
	sort.Strings(pkgs)
	out := run(append([]string{"build", "-gcflags=-e", "-o", os.DevNull}, pkgs...)...)
	for _, line := range strings.Split(out, "\n") {
		m := errLine.FindStringSubmatch(strings.TrimSpace(line))
		if m == nil {
			continue
		}
		parts := strings.Split(filepath.ToSlash(m[1]), "/")
		if len(parts) < 2 {
			continue
		}
		if u := units[parts[len(parts)-2]]; u != nil {
			if n, ok := u.files[parts[len(parts)-1]]; ok {
				res[n] = append(res[n], fmt.Sprintf("%s: %s", m[2], m[4]))
			}
		}
	}
	return res
}

// scratchModule creates a module outside the repository (so no repo-wide source scan sees the sources) that
// requires the repository: its go.mod is the repository's with the module renamed and a replace to the checkout.
func scratchModule(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	mod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	sum, err := os.ReadFile(filepath.Join(root, "go.sum"))
	if err != nil {
		t.Fatal(err)
	}
	tmp := t.TempDir()
	gomod := regexp.MustCompile(`(?m)^module .*$`).ReplaceAllString(string(mod), "module corpuscheck")
	gomod += "\nrequire github.com/banbox/banbot v0.0.0\nreplace github.com/banbox/banbot => " + root + "\n"
	if err := os.WriteFile(filepath.Join(tmp, "go.mod"), []byte(gomod), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmp, "go.sum"), sum, 0o644); err != nil {
		t.Fatal(err)
	}
	return tmp
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

// errCategory reduces a compiler message to the missing thing, so counts group by symbol.
var categoryRes = []*regexp.Regexp{
	regexp.MustCompile(`(?:undefined|unknown field) ?:? ?(\S+)`),
}

func errCategory(msg string) string {
	if i := strings.Index(msg, ": "); i >= 0 && strings.Trim(msg[:i], "0123456789") == "" {
		msg = msg[i+2:]
	}
	switch {
	case strings.HasPrefix(msg, "load: "):
		return msg
	case strings.HasPrefix(msg, "undefined: "):
		return msg
	case strings.Contains(msg, " undefined (type "):
		f := strings.Fields(msg)[0]
		return f + " undefined"
	case strings.HasPrefix(msg, "unknown field "):
		return strings.Join(strings.Fields(msg)[:3], " ") + " " + strings.Join(strings.Fields(msg)[len(strings.Fields(msg))-1:], "")
	}
	if len(msg) > 90 {
		msg = msg[:90]
	}
	return msg
}

// TestCorpusCompiles migrates the whole corpus and compiles every file against the current module. The compile
// count is a floor; the error categories are logged so the next rule to write is visible.
func TestCorpusCompiles(t *testing.T) {
	if testing.Short() {
		t.Skip("compiles against the whole module")
	}
	files := loadCorpus(t)
	if len(files) != corpusSize {
		t.Fatalf("corpus has %d files, want %d", len(files), corpusSize)
	}
	srcs := map[string][]byte{}
	reported := map[string]bool{}
	unparsable := map[string]string{}
	for _, f := range files {
		out, res, err := MigrateSource(f.Name, f.Src)
		if err != nil {
			unparsable[f.Name] = err.Error()
			out = f.Src
			reported[f.Name] = true // the parse failure itself is reported (Report.Failed)
		} else {
			reported[f.Name] = len(res.Skipped)+len(res.Review) > 0
		}
		srcs[f.Name] = out
	}
	errs := compileEach(t, srcs)
	ok := corpusSize - len(errs)
	stable := 0
	for n, src := range srcs {
		if refs, err := OutsideStableSet(n, src); err == nil && len(refs) == 0 && len(errs[n]) == 0 {
			stable++
		}
	}
	cats := map[string]int{}
	for _, msgs := range errs {
		for _, m := range msgs {
			cats[errCategory(m)]++
		}
	}
	type kv struct {
		K string
		N int
	}
	var list []kv
	for k, n := range cats {
		list = append(list, kv{k, n})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].N > list[j].N || list[i].N == list[j].N && list[i].K < list[j].K })
	var rep strings.Builder
	fmt.Fprintf(&rep, "corpus: %d/%d compile after migration (%d unparsable)\n", ok, corpusSize, len(unparsable))
	fmt.Fprintf(&rep, "corpus: %d/%d compile and stay inside the stable import set\n", stable, corpusSize)
	for _, e := range list {
		fmt.Fprintf(&rep, "  %4d  %s\n", e.N, e.K)
	}
	if os.Getenv("CORPUS_FILES") == "1" {
		var ns []string
		for n := range errs {
			ns = append(ns, n)
		}
		sort.Strings(ns)
		for _, n := range ns {
			fmt.Fprintf(&rep, "FAIL %s: %s\n", n, strings.Join(errs[n][:min(3, len(errs[n]))], " | "))
		}
	}
	silent := 0
	for n := range errs {
		if !reported[n] {
			silent++
			if os.Getenv("CORPUS_FILES") == "1" {
				fmt.Fprintf(&rep, "SILENT %s\n", n)
			}
		}
	}
	fmt.Fprintf(&rep, "%d failing files have no reported site\n", silent)
	t.Log("\n" + rep.String())
	if silent > corpusSilentCeiling {
		t.Errorf("%d failing corpus files have no reported site, the ceiling is %d", silent, corpusSilentCeiling)
	}
	if stable < corpusStableFloor {
		t.Errorf("only %d of %d corpus files compile inside the stable import set, the floor is %d", stable, corpusSize, corpusStableFloor)
	}
	if ok < corpusCompileFloor {
		t.Errorf("only %d of %d corpus files compile after migration, the floor is %d", ok, corpusSize, corpusCompileFloor)
	}
}

// TestCorpusShowOne prints the migrated source and the reported sites of the corpus file named by CORPUS_ONE
// (for example `tl/tl23.go`); it is the way to see why one file still fails.
func TestCorpusShowOne(t *testing.T) {
	name := os.Getenv("CORPUS_ONE")
	if name == "" {
		t.Skip("set CORPUS_ONE=group/file.go")
	}
	src, err := os.ReadFile(filepath.Join("testdata/corpus/old", name+".txt"))
	if err != nil {
		t.Fatal(err)
	}
	out, res, err := MigrateSource(name, src)
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range res.Skipped {
		t.Logf("MANUAL %d %s: %s", it.Line, it.Rule, it.Reason)
	}
	for _, it := range res.Review {
		t.Logf("REVIEW %d %s: %s", it.Line, it.Rule, it.Reason)
	}
	if os.Getenv("CORPUS_SRC") == "1" {
		t.Logf("\n%s", out)
	}
}

// corpusGolden are the corpus files whose migration is checked against a golden output under
// testdata/new/corpus (the files the rules of this list were written for); the corpus compile test proves that
// they build.
var corpusGolden = []string{"repo/repo17.go", "tl/tl04.go", "tl/tl12.go", "tl/tl16.go", "tl/tl17.go", "tl/tl35.go", "tl/tl37.go"}

func TestCorpusGolden(t *testing.T) {
	for _, name := range corpusGolden {
		src, err := os.ReadFile(filepath.Join("testdata/corpus/old", name+".txt"))
		if err != nil {
			t.Fatal(err)
		}
		out, _, err := MigrateSource(name, src)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		checkGolden(t, filepath.Join("testdata/new/corpus", name+".txt"), out)
		again, res, err := MigrateSource(name, out)
		if err != nil || res.Changed || !bytes.Equal(again, out) {
			t.Errorf("%s is not a fixed point", name)
		}
	}
}

// Migrating the migrated corpus changes nothing.
func TestCorpusIsIdempotent(t *testing.T) {
	for _, f := range loadCorpus(t) {
		out, _, err := MigrateSource(f.Name, f.Src)
		if err != nil {
			continue // the fixture does not parse
		}
		again, res, err := MigrateSource(f.Name, out)
		if err != nil || res.Changed || !bytes.Equal(again, out) {
			t.Errorf("%s: a second run changed the file (err %v, applied %+v)", f.Name, err, res.Applied)
		}
	}
}
