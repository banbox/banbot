package tool

import (
	"bytes"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat/lint"
	"github.com/banbox/banbot/strat/migrate"
	"gopkg.in/yaml.v3"
)

// MigrationSchemaVersion is the version of the MigrationReport JSON shape. Version 4: a site's line is the line of
// the original file and new_line the line in the converted file (until version 3 a manual site carried the line of the
// converted file and a review site the line of the source of the rewrite pass that found it).
const MigrationSchemaVersion = 4

// File kinds and statuses of MigrationFile.
const (
	KindStrategy = "strategy"
	KindConfig   = "config"

	// StatusConverted: the file was rewritten and nothing is left to do by hand.
	StatusConverted = "converted"
	// StatusConvertedManual: the file has sites that need a human (see Sites with severity manual); a rewrite may
	// or may not have been applied around them.
	StatusConvertedManual = "converted_manual"
	// StatusUnchanged: the file is already current.
	StatusUnchanged = "unchanged"
	// StatusFailed: the file could not be read, parsed or written; Error says why.
	StatusFailed = "failed"

	// SeverityManual sites block the exit status: the converted file does not run, or means something else, until
	// they are edited. SeverityReview sites are rewrites or decisions worth a look; they do not block.
	SeverityManual = "manual"
	SeverityReview = "review"
)

// MigrationSite is one place that needs attention: a source line of a strategy or a key path of a configuration.
type MigrationSite struct {
	// Line is the line of the site in the original file, before the conversion (1-based).
	Line int `json:"line,omitempty"`
	// NewLine is the line of the same site in the converted file (--out target or the rewritten file; with --dry-run
	// the file that would be written). The converter rewrites lines, so it usually differs from Line. It is omitted
	// when the converted file has no counterpart (the conversion removed the code of the site) and for configuration
	// sites, which have a Key instead.
	NewLine  int    `json:"new_line,omitempty"`
	Key      string `json:"key,omitempty"`
	Severity string `json:"severity"`
	Rule     string `json:"rule"`
	Reason   string `json:"reason"`
	// Suggest is the replacement to put at the site, empty when the reason already says what to do.
	Suggest string `json:"suggest,omitempty"`
}

// MigrationNote is a statement about the converted file that asks for no decision (what a rule added and how to
// undo it).
type MigrationNote struct {
	Key     string `json:"key"`
	Message string `json:"message"`
}

// MigrationLint is one finding of the static strategy check (package strat/lint) on the converted source: a pattern
// that made recheck backtests meaningless. It is advisory: it never changes the file, never sets the exit status and
// is not a site.
type MigrationLint struct {
	Rule     string `json:"rule"`
	Severity string `json:"severity"` // high, medium or low
	// Line is the line in the converted file.
	Line    int    `json:"line"`
	Message string `json:"message"`
	Suggest string `json:"suggest,omitempty"`
}

// MigrationFile is the outcome for one file.
type MigrationFile struct {
	// Path is the input path as found under its argument.
	Path string `json:"path"`
	// Output is the written path (--out) or empty when the file was rewritten in place or nothing was written.
	Output  string          `json:"output,omitempty"`
	Kind    string          `json:"kind"`
	Status  string          `json:"status"`
	Applied int             `json:"applied"`
	Sites   []MigrationSite `json:"sites"`
	Notes   []MigrationNote `json:"notes"`
	// Lint lists the findings of the static strategy check on the converted source (strategies only).
	Lint  []MigrationLint `json:"lint,omitempty"`
	Error string          `json:"error,omitempty"`
}

// MigrationSummary counts the files per status and the sites per severity.
type MigrationSummary struct {
	Files           int `json:"files"`
	Converted       int `json:"converted"`
	ConvertedManual int `json:"converted_manual"`
	Unchanged       int `json:"unchanged"`
	Failed          int `json:"failed"`
	ManualSites     int `json:"manual_sites"`
	ReviewSites     int `json:"review_sites"`
}

// MigrationReport is the stable JSON contract of `tool migrate-strategy --json`. It lists paths, rule ids, lines,
// key paths and fixed reasons; it never carries source text or configuration values.
type MigrationReport struct {
	SchemaVersion int              `json:"schema_version"`
	DryRun        bool             `json:"dry_run"`
	Out           string           `json:"out,omitempty"`
	Files         []*MigrationFile `json:"files"`
	Summary       MigrationSummary `json:"summary"`
	// NeedsManual is true when any file failed or has a manual site: the exit status of the command is non-zero.
	NeedsManual bool `json:"needs_manual"`
}

// MigrationOptions are the settings of RunMigration.
type MigrationOptions struct {
	// Out is the directory the converted tree is written to; empty converts in place.
	Out    string
	DryRun bool
	// BtCompat is the config.UpgradeCompat* mode applied to configurations ("" = auto).
	BtCompat string
	Env      config.EnvPolicy
	// StakeAmount is the run's stake_amount: GetStakeAmount calls in strategies become this constant (0 = manual site).
	StakeAmount float64
	// Diff receives a unified diff of every file that changes, when set.
	Diff *bytes.Buffer
}

// configRootKeys identify a YAML file found in a directory as a banbot configuration (a docker-compose or CI file
// shares none of them). A file named on the command line is converted whatever it contains.
var configRootKeys = []string{"run_policy", "pairs", "exchange", "markets", "time_start", "time_end", "timerange", "wallet_amounts",
	"stake_amount", "stake_pct", "stake_currency", "market_type", "database", "accounts", "pairlists", "pairmgr", "run_timeframes",
	"api_server", "rpc_channels", "bt_net_cost", "base_currency", "venues"}

func looksLikeConfig(raw []byte) bool {
	var root map[string]any
	if yaml.Unmarshal(raw, &root) != nil || len(root) == 0 {
		return false
	}
	for _, key := range configRootKeys {
		if _, ok := root[key]; ok {
			return true
		}
	}
	return false
}

type migrationInput struct {
	root string // the argument the file was found under
	path string // absolute or as given
	rel  string // path relative to root ("" for a file argument)
	kind string
	// explicit marks a file named on the command line
	explicit bool
}

// collectMigrationInputs expands the arguments: a directory contributes its .go files and its YAML files that
// look like configurations (hidden directories, vendor and testdata are skipped); a file is taken as it is.
func collectMigrationInputs(paths []string) ([]migrationInput, error) {
	var out []migrationInput
	seen := map[string]bool{}
	add := func(in migrationInput) {
		abs, err := filepath.Abs(in.path)
		if err != nil {
			abs = in.path
		}
		if !seen[abs] {
			seen[abs] = true
			out = append(out, in)
		}
	}
	kindOf := func(path string) string {
		switch strings.ToLower(filepath.Ext(path)) {
		case ".go":
			return KindStrategy
		case ".yml", ".yaml":
			return KindConfig
		}
		return ""
	}
	for _, arg := range paths {
		info, err := os.Stat(arg)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", arg, err)
		}
		if !info.IsDir() {
			kind := kindOf(arg)
			if kind == "" {
				return nil, fmt.Errorf("%s: expected a .go, .yml or .yaml file or a directory", arg)
			}
			add(migrationInput{root: filepath.Dir(arg), path: arg, rel: filepath.Base(arg), kind: kind, explicit: true})
			continue
		}
		err = filepath.WalkDir(arg, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if path != arg && (strings.HasPrefix(d.Name(), ".") || d.Name() == "vendor" || d.Name() == "testdata" || d.Name() == "node_modules") {
					return filepath.SkipDir
				}
				return nil
			}
			if kind := kindOf(path); kind != "" {
				rel, _ := filepath.Rel(arg, path)
				add(migrationInput{root: arg, path: path, rel: filepath.ToSlash(rel), kind: kind})
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// RunMigration converts every strategy source and old configuration under paths. Strategies go through
// migrate.MigrateSource, configurations through config.UpgradeConfigWith. Nothing is written with DryRun; with
// Out the converted tree goes there (inputs stay untouched), otherwise the files are rewritten in place. A file
// that fails is reported and does not stop the others. Running it on its own output changes nothing.
func RunMigration(paths []string, opts MigrationOptions) (*MigrationReport, error) {
	inputs, err := collectMigrationInputs(paths)
	if err != nil {
		return nil, err
	}
	rep := &MigrationReport{SchemaVersion: MigrationSchemaVersion, DryRun: opts.DryRun, Out: opts.Out, Files: []*MigrationFile{}}
	multi := len(paths) > 1
	for _, in := range inputs {
		file := &MigrationFile{Path: displayPath(in, multi), Kind: in.kind, Status: StatusUnchanged, Sites: []MigrationSite{}, Notes: []MigrationNote{}}
		raw, err := os.ReadFile(in.path)
		if err != nil {
			file.Status, file.Error = StatusFailed, "could not read the file"
			rep.Files = append(rep.Files, file)
			continue
		}
		var out []byte
		switch in.kind {
		case KindStrategy:
			out = convertStrategy(file, in, raw, opts)
		default:
			if !in.explicit && !looksLikeConfig(raw) {
				continue // some other YAML file of the project
			}
			out = convertConfig(file, raw, opts)
		}
		if file.Status != StatusFailed {
			changed := !bytes.Equal(out, raw)
			if opts.Diff != nil && changed {
				writeUnifiedDiff(opts.Diff, file.Path, raw, out)
			}
			if err := writeMigrated(in, out, changed, opts, file, multi); err != nil {
				file.Status, file.Error = StatusFailed, "could not write the converted file"
			}
		}
		rep.Files = append(rep.Files, file)
	}
	sort.SliceStable(rep.Files, func(i, j int) bool { return rep.Files[i].Path < rep.Files[j].Path })
	rep.summarize()
	return rep, nil
}

// displayPath is the path a file is reported under: relative to its argument, prefixed with the argument's base
// name when several arguments were given (so equal names under different arguments stay distinct).
func displayPath(in migrationInput, multi bool) string {
	if multi {
		return filepath.ToSlash(filepath.Join(filepath.Base(in.root), in.rel))
	}
	return in.rel
}

func convertStrategy(file *MigrationFile, in migrationInput, raw []byte, opts MigrationOptions) []byte {
	out, res, err := migrate.MigrateSourceWith(in.path, raw, migrate.Options{StakeAmount: opts.StakeAmount})
	if err != nil {
		file.Status, file.Error = StatusFailed, strings.TrimPrefix(err.Error(), in.path+":")
		return raw
	}
	file.Applied = len(res.Applied)
	for _, item := range res.Skipped {
		file.Sites = append(file.Sites, MigrationSite{Line: item.Line, NewLine: item.NewLine, Severity: SeverityManual, Rule: item.Rule, Reason: item.Reason, Suggest: item.Suggest})
	}
	for _, item := range res.Review {
		file.Sites = append(file.Sites, MigrationSite{Line: item.Line, NewLine: item.NewLine, Severity: SeverityReview, Rule: item.Rule, Reason: item.Reason, Suggest: item.Suggest})
	}
	sort.SliceStable(file.Sites, func(i, j int) bool {
		if file.Sites[i].Line != file.Sites[j].Line {
			return file.Sites[i].Line < file.Sites[j].Line
		}
		return file.Sites[i].NewLine < file.Sites[j].NewLine
	})
	for _, f := range lint.Check(in.path, out) {
		file.Lint = append(file.Lint, MigrationLint{Rule: f.Rule, Severity: f.Severity, Line: f.Line, Message: f.Message, Suggest: f.Suggest})
	}
	file.finish(!bytes.Equal(out, raw))
	return out
}

func convertConfig(file *MigrationFile, raw []byte, opts MigrationOptions) []byte {
	out, rep, err := config.UpgradeConfigWith(raw, opts.Env, config.UpgradeOptions{BtCompat: opts.BtCompat})
	if err != nil {
		file.Status, file.Error = StatusFailed, "not a YAML mapping: "+err.Error()
		return raw
	}
	file.Applied = len(rep.Applied)
	for _, item := range rep.Removed {
		// a removed key is reported, never silently dropped
		file.Sites = append(file.Sites, MigrationSite{Key: item.Key, Severity: SeverityReview, Rule: "key-removed", Reason: item.Reason})
	}
	sev := SeverityReview
	if !rep.Valid {
		sev = SeverityManual // the converted file would not load: every open decision blocks
	}
	for _, item := range rep.Review {
		file.Sites = append(file.Sites, MigrationSite{Key: item.Key, Severity: sev, Rule: "config-review", Reason: item.Reason})
	}
	if !rep.Valid && len(rep.Review) == 0 {
		file.Sites = append(file.Sites, MigrationSite{Severity: SeverityManual, Rule: "config-invalid", Reason: "the converted configuration does not pass the strict configuration check"})
	}
	for _, n := range rep.Notes {
		file.Notes = append(file.Notes, MigrationNote{Key: n.Key, Message: n.Message})
	}
	file.finish(rep.Changed)
	return out
}

// finish sets the status from the applied rewrites and the sites.
func (f *MigrationFile) finish(changed bool) {
	manual := false
	for _, s := range f.Sites {
		manual = manual || s.Severity == SeverityManual
	}
	switch {
	case manual:
		f.Status = StatusConvertedManual
	case changed:
		f.Status = StatusConverted
	default:
		f.Status = StatusUnchanged
	}
}

// writeMigrated writes the converted bytes: to the --out tree (every processed file, so the tree is complete) or in
// place when the content changed. Nothing is written with DryRun.
func writeMigrated(in migrationInput, out []byte, changed bool, opts MigrationOptions, file *MigrationFile, multi bool) error {
	if opts.DryRun {
		return nil
	}
	target := in.path
	if opts.Out != "" {
		target = filepath.Join(opts.Out, filepath.FromSlash(file.Path))
		file.Output = filepath.ToSlash(target)
	} else if !changed {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return err
	}
	mode := fs.FileMode(0o644)
	if info, err := os.Stat(in.path); err == nil {
		mode = info.Mode().Perm()
	}
	return os.WriteFile(target, out, mode)
}

func (r *MigrationReport) summarize() {
	s := &r.Summary
	s.Files = len(r.Files)
	for _, f := range r.Files {
		switch f.Status {
		case StatusConverted:
			s.Converted++
		case StatusConvertedManual:
			s.ConvertedManual++
		case StatusUnchanged:
			s.Unchanged++
		case StatusFailed:
			s.Failed++
		}
		for _, site := range f.Sites {
			if site.Severity == SeverityManual {
				s.ManualSites++
			} else {
				s.ReviewSites++
			}
		}
	}
	r.NeedsManual = s.Failed > 0 || s.ConvertedManual > 0
}

// writeUnifiedDiff appends a unified diff (3 lines of context) of one file to w.
func writeUnifiedDiff(w *bytes.Buffer, name string, before, after []byte) {
	a, b := splitDiffLines(before), splitDiffLines(after)
	ops := diffLines(a, b)
	fmt.Fprintf(w, "--- a/%s\n+++ b/%s\n", name, name)
	const ctx = 3
	for i := 0; i < len(ops); {
		if ops[i].kind == ' ' {
			i++
			continue
		}
		start := max(i-ctx, 0)
		end := i
		for end < len(ops) {
			if ops[end].kind != ' ' {
				end++
				continue
			}
			j := end
			for j < len(ops) && ops[j].kind == ' ' {
				j++
			}
			if j-end > 2*ctx || j == len(ops) {
				end = min(end+ctx, len(ops))
				break
			}
			end = j
		}
		aStart, bStart, aLen, bLen := 1, 1, 0, 0
		for k := 0; k < start; k++ {
			if ops[k].kind != '+' {
				aStart++
			}
			if ops[k].kind != '-' {
				bStart++
			}
		}
		for k := start; k < end; k++ {
			if ops[k].kind != '+' {
				aLen++
			}
			if ops[k].kind != '-' {
				bLen++
			}
		}
		fmt.Fprintf(w, "@@ -%d,%d +%d,%d @@\n", aStart, aLen, bStart, bLen)
		for k := start; k < end; k++ {
			fmt.Fprintf(w, "%c%s\n", ops[k].kind, ops[k].text)
		}
		i = end
	}
}

type diffOp struct {
	kind byte // ' ', '-', '+'
	text string
}

func splitDiffLines(b []byte) []string {
	s := strings.TrimSuffix(string(b), "\n")
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

// diffLines is the line-level diff by the longest common subsequence.
func diffLines(a, b []string) []diffOp {
	n, m := len(a), len(b)
	lcs := make([][]int32, n+1)
	for i := range lcs {
		lcs[i] = make([]int32, m+1)
	}
	for i := n - 1; i >= 0; i-- {
		for j := m - 1; j >= 0; j-- {
			if a[i] == b[j] {
				lcs[i][j] = lcs[i+1][j+1] + 1
			} else {
				lcs[i][j] = max(lcs[i+1][j], lcs[i][j+1])
			}
		}
	}
	var ops []diffOp
	i, j := 0, 0
	for i < n && j < m {
		switch {
		case a[i] == b[j]:
			ops = append(ops, diffOp{' ', a[i]})
			i++
			j++
		case lcs[i+1][j] >= lcs[i][j+1]:
			ops = append(ops, diffOp{'-', a[i]})
			i++
		default:
			ops = append(ops, diffOp{'+', b[j]})
			j++
		}
	}
	for ; i < n; i++ {
		ops = append(ops, diffOp{'-', a[i]})
	}
	for ; j < m; j++ {
		ops = append(ops, diffOp{'+', b[j]})
	}
	return ops
}
