package research

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"slices"
	"strings"
)

type PrunePlan struct {
	SchemaVersion int         `json:"schema_version"`
	RunID         string      `json:"run_id"`
	MetricsSHA    string      `json:"metrics_sha256"`
	Pending       []PruneFile `json:"pending"`
	Deleted       []PruneFile `json:"deleted"`
}

type PruneFile struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Bytes  int64  `json:"bytes"`
	Action string `json:"action,omitempty"`
}

var redundantTrialOutputs = []string{
	"orders.gob", "assets.html", "enters.html", "events.jsonl",
	"equity.json", "equity.jsonl", "equity.csv", "daily_equity.json", "daily_equity.csv",
}

func (r *Run) markdownEvidenceReferences() (string, error) {
	var all strings.Builder
	err := fs.WalkDir(r.root.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && (name == "workspace" || strings.HasPrefix(entry.Name(), ".")) && name != "." {
			return fs.SkipDir
		}
		if !entry.Type().IsRegular() || path.Ext(name) != ".md" {
			return nil
		}
		raw, err := r.root.ReadFile(name)
		if err != nil {
			return err
		}
		all.Write(raw)
		all.WriteByte('\n')
		return nil
	})
	return all.String(), err
}

// planPrune: gates -> allowed deletions (pure) -> existing receipt validation or a fresh pending plan.
func (r *Run) planPrune(ctx context.Context) (PrunePlan, error) {
	var plan PrunePlan
	check, err := r.Check(ctx)
	if err != nil {
		return plan, err
	}
	stages, err := r.Stages()
	if err != nil {
		return plan, err
	}
	if stages.Stages["report"].Status != "done" {
		return plan, fmt.Errorf("finish the report before pruning")
	}
	if err := r.checkMetricsRegistration(); err != nil {
		return plan, err
	}
	metricsSHA, err := r.digest("metrics.json")
	if err != nil {
		return plan, err
	}
	binary := "workspace/" + BinaryName()
	_, rows, err := r.matrix()
	if err != nil {
		return plan, err
	}
	records, history, err := r.matrixRecords(rows)
	if err != nil {
		return plan, err
	}
	references, err := r.markdownEvidenceReferences()
	if err != nil {
		return plan, err
	}
	revalidation, err := r.records("revalidation/trials")
	if err != nil {
		return plan, err
	}
	allowed := allowedPrunes(check, records, history, revalidation, references, binary)
	err = r.readJSON("pruned.json", &plan)
	if err == nil {
		return plan, r.validatePruneReceipt(plan, metricsSHA, allowed)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return plan, err
	}
	return r.freshPrunePlan(metricsSHA, allowed)
}

// allowedPrunes lists the files that may be pruned: the unreferenced redundant outputs of unprotected
// trials, the binary, and gzip candidates for signal/visibility logs.
func allowedPrunes(check CheckResult, records, history, revalidation map[string]TrialRecord, references, binary string) map[string]PruneFile {
	allowed := make(map[string]PruneFile)
	if sum := records[check.Metrics.Primary].BinarySHA; sum != "" {
		allowed[binary] = PruneFile{Path: binary, SHA256: sum}
	}
	protected := make(map[string]bool)
	for _, group := range []map[string]TrialRecord{history, revalidation} {
		for _, rec := range group {
			protected[rec.Task.Path] = true
		}
	}
	for id, rec := range records {
		if id == check.Metrics.Primary || rec.Phase == "holdout" || rec.Phase == "prefix" {
			protected[rec.Task.Path] = true
		}
	}
	for _, rec := range records {
		if protected[rec.Task.Path] {
			continue
		}
		for _, name := range redundantTrialOutputs {
			ref := rec.Task.Path + "/" + name
			if !strings.Contains(references, ref) {
				file := "workspace/data/backtest/" + ref
				allowed[file] = PruneFile{Path: file}
			}
		}
	}
	for _, group := range []struct {
		records map[string]TrialRecord
		audit   map[string]TrialAudit
	}{{records, check.Audit.Trials}, {revalidation, check.Audit.Revalidation}} {
		for id, audit := range group.audit {
			reportDir := group.records[id].Task.Path
			digests := maps.Clone(audit.VisibilitySHA)
			if digests == nil {
				digests = make(map[string]string)
			}
			digests["signals.jsonl"] = audit.SignalsSHA
			for name, sum := range digests {
				if strings.Contains(references, reportDir+"/"+name) {
					continue
				}
				file := "workspace/data/backtest/" + reportDir + "/" + name
				allowed[file] = PruneFile{Path: file, SHA256: sum, Action: "gzip"}
			}
		}
	}
	return allowed
}

// validatePruneReceipt checks a saved receipt still matches this run and the allowed deletions.
func (r *Run) validatePruneReceipt(plan PrunePlan, metricsSHA string, allowed map[string]PruneFile) error {
	if plan.SchemaVersion != 2 || plan.RunID != r.Manifest.RunID || plan.MetricsSHA != metricsSHA {
		return fmt.Errorf("invalid or stale prune receipt")
	}
	seen := make(map[string]bool)
	for _, row := range append(slices.Clone(plan.Pending), plan.Deleted...) {
		want, found := allowed[row.Path]
		if !found || seen[row.Path] || row.Action != want.Action ||
			(want.SHA256 != "" && row.SHA256 != want.SHA256) || len(row.SHA256) != 64 {
			return fmt.Errorf("prune receipt differs from trial evidence")
		}
		seen[row.Path] = true
	}
	return nil
}

// freshPrunePlan stats each allowed file and queues the existing, large-enough ones.
func (r *Run) freshPrunePlan(metricsSHA string, allowed map[string]PruneFile) (PrunePlan, error) {
	plan := PrunePlan{2, r.Manifest.RunID, metricsSHA, []PruneFile{}, []PruneFile{}}
	for _, name := range slices.Sorted(maps.Keys(allowed)) {
		file := allowed[name]
		info, err := r.root.Lstat(name)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return plan, err
		}
		if !info.Mode().IsRegular() || (file.Action == "gzip" && info.Size() < 256*1024) {
			continue
		}
		if file.SHA256 == "" {
			file.SHA256, err = r.digest(name)
			if err != nil {
				return plan, err
			}
		}
		file.Bytes = info.Size()
		plan.Pending = append(plan.Pending, file)
	}
	return plan, nil
}

func (r *Run) Prune(ctx context.Context, apply bool) (PrunePlan, error) {
	if !apply {
		return r.planPrune(ctx)
	}
	var plan PrunePlan
	err := r.mutate(ctx, func() error {
		var err error
		plan, err = r.planPrune(ctx)
		if err != nil || len(plan.Pending) == 0 {
			return err
		}
		if err := r.saveJSON("pruned.json", plan); err != nil {
			return err
		}
		for len(plan.Pending) > 0 {
			file := plan.Pending[0]
			if err := r.applyPruneFile(file); err != nil {
				return err
			}
			plan.Deleted, plan.Pending = append(plan.Deleted, file), plan.Pending[1:]
			if err := r.saveJSON("pruned.json", plan); err != nil {
				return err
			}
		}
		return nil
	})
	return plan, err
}

func (r *Run) applyPruneFile(file PruneFile) error {
	for name := file.Path; name != "."; name = path.Dir(name) {
		info, err := r.root.Lstat(name)
		if errors.Is(err, os.ErrNotExist) && name == file.Path {
			continue
		}
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("prune path contains a symlink: %s", name)
		}
	}
	got, err := r.digest(file.Path)
	missing := errors.Is(err, os.ErrNotExist)
	if !missing && (err != nil || got != file.SHA256) {
		return fmt.Errorf("cleanup target changed: %s", file.Path)
	}
	if file.Action == "gzip" {
		err = r.verifyPruneArchive(file)
		if !missing && errors.Is(err, os.ErrNotExist) {
			raw, err := r.root.ReadFile(file.Path)
			if err != nil {
				return err
			}
			var data bytes.Buffer
			zip := gzip.NewWriter(&data)
			_, writeErr := zip.Write(raw)
			if err := errors.Join(writeErr, zip.Close()); err != nil {
				return err
			}
			if err := r.save(file.Path+".gz", data.Bytes()); err != nil {
				return err
			}
			err = r.verifyPruneArchive(file)
			if err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
	}
	if missing {
		return nil
	}
	return r.root.Remove(file.Path)
}

func (r *Run) verifyPruneArchive(file PruneFile) error {
	raw, err := r.root.Open(file.Path + ".gz")
	if err != nil {
		return err
	}
	defer raw.Close()
	gz, err := gzip.NewReader(raw)
	if err != nil {
		return err
	}
	defer gz.Close()
	sum, err := digestReader(io.LimitReader(gz, file.Bytes+1))
	if err != nil || sum != file.SHA256 {
		return fmt.Errorf("archive validation failed: %s", file.Path)
	}
	return nil
}
