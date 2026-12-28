package research

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"

	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/pkg/childenv"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/task/sched"
	"gopkg.in/yaml.v3"
)

const (
	factorArchiveLimit     = 128 << 20
	factorOutputLimit      = 64 << 20
	factorOutputRowLimit   = 1 << 20
	factorResearchTimeout  = 10 * time.Minute
	factorResearchJobLimit = 32
)

// FactorDeps is what the factor research jobs need from the server.
type FactorDeps struct {
	// DataDir is the data directory; jobs live in its factor-research folder.
	DataDir func() string
	// Admit registers one unit of background work with the server and returns its release function;
	// ok is false while the server is stopping.
	Admit func() (release func(), ok bool)
	// Context is cancelled when the server stops; it ends running jobs.
	Context context.Context
}

// FactorJobs runs factor research jobs one at a time and reads their results. It is disabled unless the
// server was started with the research switch.
type FactorJobs struct {
	Enabled bool
	deps    FactorDeps
	mu      sync.Mutex
	active  string
}

// NewFactorJobs builds the job runner.
func NewFactorJobs(enabled bool, deps FactorDeps) *FactorJobs {
	return &FactorJobs{Enabled: enabled, deps: deps}
}

// FactorStatus is the state of one research job.
type FactorStatus struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

// Submit prepares and launches one research job.
func (j *FactorJobs) Submit(config string) (FactorStatus, error) {
	if !j.Enabled {
		return FactorStatus{}, fail.WithStatus(403, "developer factor research is disabled")
	}
	if !j.mu.TryLock() {
		return FactorStatus{}, fail.WithStatus(409, "a factor research job is already being prepared")
	}
	defer j.mu.Unlock()
	if j.active != "" {
		return FactorStatus{}, fail.WithStatus(409, "a factor research job is already running")
	}
	release, ok := j.deps.Admit()
	if !ok {
		return FactorStatus{}, fail.WithStatus(503, "developer server is stopping")
	}
	launched := false
	defer func() {
		if !launched {
			release()
		}
	}()
	base := filepath.Join(j.deps.DataDir(), "factor-research")
	if err := os.Mkdir(base, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return FactorStatus{}, fail.WithStatus(500, "cannot initialize the research results directory")
	}
	if err := realDir(base); err != nil {
		return FactorStatus{}, fail.WithStatus(500, "invalid research results directory")
	}
	baseDir, err := os.Open(base)
	if err != nil {
		return FactorStatus{}, fail.WithStatus(500, "cannot inspect research results directory")
	}
	jobs, readErr := baseDir.ReadDir(factorResearchJobLimit)
	_ = baseDir.Close()
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return FactorStatus{}, fail.WithStatus(500, "cannot inspect research results directory")
	}
	if len(jobs) >= factorResearchJobLimit {
		return FactorStatus{}, fail.WithStatus(409, "research job directory has reached its 32-job limit")
	}
	id := rand.Text()
	dir := filepath.Join(base, id)
	if err := os.Mkdir(dir, 0700); err != nil {
		return FactorStatus{}, fail.WithStatus(500, "cannot create research job directory")
	}
	if err := prepareFactorResearch(j.deps.DataDir(), dir, config); err != nil {
		_ = os.RemoveAll(dir)
		return FactorStatus{}, fail.WithStatus(400, err.Error())
	}
	j.active = id
	launched = true
	goroutine.Detached("research.FactorJobs.Submit", func() { j.run(id, dir, release) })
	return FactorStatus{ID: id, Status: "running"}, nil
}

// prepareFactorResearch validates the submitted YAML, snapshots every referenced archive into the job
// directory and writes the private run configuration.
func prepareFactorResearch(dataDir, dir, raw string) error {
	var src map[string]any
	if err := decodeFactorWorkbenchYAML(raw, &src, false); err != nil {
		return err
	}
	policies, err := validateResearchSource(src)
	if err != nil {
		return err
	}
	run := researchRunConfig(src, policies)
	data, _ := run["data"].(map[string]any)
	for key := range data {
		if key != "archive" && key != "pit_policy" && key != "max_records" {
			return fmt.Errorf("research data supports archive, pit_policy and max_records")
		}
	}
	if err := checkFactorMaxRecords(data); err != nil {
		return err
	}
	archivesPath := filepath.Join(dataDir, "factor-archives")
	if err := realDir(archivesPath); err != nil {
		return fmt.Errorf("factor-archives must be a local directory under BanDataDir")
	}
	archives, err := os.OpenRoot(archivesPath)
	if err != nil {
		return fmt.Errorf("cannot open factor-archives")
	}
	defer archives.Close()
	snap := &archiveSnapshotter{root: archives, dir: dir, copies: make(map[string]string)}
	rootArchive := data["archive"]
	for i, value := range policies {
		if err := snap.rewritePolicy(i, value, rootArchive != nil); err != nil {
			return err
		}
	}
	if rootArchive != nil {
		snapshot, err := snap.copy(rootArchive)
		if err != nil {
			return err
		}
		data["archive"] = snapshot
	}
	body, err := yaml.Marshal(run)
	if err != nil {
		return fmt.Errorf("cannot create research configuration")
	}
	if err := os.WriteFile(filepath.Join(dir, "config.yml"), body, 0600); err != nil {
		return fmt.Errorf("cannot save private research configuration")
	}
	return nil
}

// validateResearchSource checks the account/execution sections and returns the 1-8 factor policies.
func validateResearchSource(src map[string]any) ([]any, error) {
	if src["accounts"] != nil {
		return nil, fmt.Errorf("research configuration must use the isolated default account")
	}
	if value, exists := src["execution"]; exists {
		execution, ok := value.(map[string]any)
		funding, _ := execution["funding_policy"].(string)
		if !ok || len(execution) != 1 || (funding != "explicit-zero" && funding != "required-stream") {
			return nil, fmt.Errorf("research execution accepts only funding_policy: explicit-zero or required-stream")
		}
	}
	policies, ok := src["run_policy"].([]any)
	if !ok || len(policies) == 0 || len(policies) > 8 {
		return nil, fmt.Errorf("research configuration requires 1–8 factor policies")
	}
	return policies, nil
}

// researchRunConfig keeps only the whitelisted sections of the submitted configuration.
func researchRunConfig(src map[string]any, policies []any) map[string]any {
	run := map[string]any{"run_policy": policies}
	for _, key := range []string{"config_version", "time_range", "run_timeframes", "wallet_amounts", "base_currency", "data", "execution"} {
		if value, ok := src[key]; ok {
			run[key] = value
		}
	}
	return run
}

// archiveSnapshotter copies referenced archives into the job directory once each, within the byte limit.
type archiveSnapshotter struct {
	root        *os.Root
	dir         string
	bytesCopied int64
	copies      map[string]string
}

// copy snapshots one archive reference (a relative path inside factor-archives) and returns the copy.
func (c *archiveSnapshotter) copy(raw any) (string, error) {
	name, ok := raw.(string)
	if !ok || !filepath.IsLocal(name) || HasParentComponent(name) || strings.ContainsAny(name, "\\$@\x00") {
		return "", fmt.Errorf("archives require relative paths inside factor-archives")
	}
	name = filepath.Clean(name)
	if path, ok := c.copies[name]; ok {
		return path, nil
	}
	path := filepath.Join(c.dir, fmt.Sprintf("archive-%d.gob", len(c.copies)))
	n, err := snapshotFactorArchive(c.root, name, path, factorArchiveLimit-c.bytesCopied)
	if err != nil {
		return "", err
	}
	c.bytesCopied += n
	c.copies[name] = path
	return path, nil
}

// rewritePolicy validates one factor policy and replaces its archive references by job-local copies.
// A policy needs exactly one archive source unless the root data section provides one.
func (c *archiveSnapshotter) rewritePolicy(i int, value any, hasRootArchive bool) error {
	policy, ok := value.(map[string]any)
	if !ok || policy["engine"] != config.EngineFactor || policy["account"] != nil && policy["account"] != "default" {
		return fmt.Errorf("run_policy[%d] must be a factor policy on the isolated default account", i)
	}
	legacy, _ := policy["factor"].(map[string]any)
	pathSet := false
	for _, fields := range []map[string]any{policy, legacy} {
		if err := checkFactorMaxRecords(fields); err != nil {
			return err
		}
		if err := checkResearchBuilder(policy, fields); err != nil {
			return err
		}
		if path, ok := fields["archive"]; ok {
			if pathSet {
				return fmt.Errorf("select one archive source per policy")
			}
			pathSet = true
			snapshot, err := c.copy(path)
			if err != nil {
				return err
			}
			fields["archive"] = snapshot
		}
		if value, ok := fields["chunks"]; ok {
			if pathSet {
				return fmt.Errorf("select one archive source per policy")
			}
			pathSet = true
			if err := c.rewriteChunks(value); err != nil {
				return err
			}
		}
	}
	if !pathSet && !hasRootArchive {
		return fmt.Errorf("run_policy[%d] requires an archive or archive slices", i)
	}
	return nil
}

// rewriteChunks validates the archive slices of a policy and points each at its job-local copy.
func (c *archiveSnapshotter) rewriteChunks(value any) error {
	chunks, ok := value.([]any)
	if !ok || len(chunks) == 0 || len(chunks) > 32 {
		return fmt.Errorf("chunks must contain 1–32 archive slices")
	}
	for _, chunk := range chunks {
		item, ok := chunk.(map[string]any)
		if !ok {
			return fmt.Errorf("invalid archive slice")
		}
		for key := range item {
			if key != "path" && key != "from" && key != "to" {
				return fmt.Errorf("archive slices support path, from and to")
			}
		}
		snapshot, err := c.copy(item["path"])
		if err != nil {
			return err
		}
		item["path"] = snapshot
	}
	return nil
}

func checkFactorMaxRecords(fields map[string]any) error {
	if raw, exists := fields["max_records"]; exists {
		n, ok := raw.(int)
		if !ok || n < 1 || n > 500000 {
			return fmt.Errorf("max_records must be an integer in [1, 500000]")
		}
	}
	return nil
}

func checkResearchBuilder(policy, fields map[string]any) error {
	definition := fields["definition"]
	if definition == nil && policy["expressions"] == nil && fields["expressions"] == nil {
		legacy, _ := policy["factor"].(map[string]any)
		if legacy["expressions"] == nil && legacy["definition"] == nil && policy["definition"] == nil {
			definition = policy["name"]
		}
	}
	if definition != nil && definition != "" && definition != "momentum-vol" && definition != "MomentumVol" {
		return fmt.Errorf("Web research supports expressions and the built-in momentum-vol definition")
	}
	manifest, _ := fields["manifest"].(map[string]any)
	for _, value := range []any{fields["portfolio"], manifest["portfolio"], manifest["Portfolio"]} {
		if portfolio, ok := value.(map[string]any); ok {
			for key, v := range portfolio {
				if strings.EqualFold(key, "builder") && v != nil && v != "" && v != "top-bottom-k-v1" {
					return fmt.Errorf("Web research supports the top-bottom-k-v1 portfolio builder")
				}
				if strings.EqualFold(strings.ReplaceAll(key, "_", ""), "policy") && v != nil && v != "" && v != "top-bottom-k-v1" {
					return fmt.Errorf("custom portfolio policies require the CLI")
				}
			}
		}
	}
	return nil
}

func snapshotFactorArchive(root *os.Root, name, target string, remaining int64) (int64, error) {
	info, err := root.Stat(name)
	if err != nil || !info.Mode().IsRegular() || info.Size() > remaining {
		return 0, fmt.Errorf("archive is unavailable or exceeds the 128 MiB job limit")
	}
	in, err := root.Open(name)
	if err != nil {
		return 0, fmt.Errorf("archive is unavailable")
	}
	defer in.Close()
	info, err = in.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > remaining {
		return 0, fmt.Errorf("archive is unavailable or exceeds the 128 MiB job limit")
	}
	out, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return 0, fmt.Errorf("cannot copy archive into the research job")
	}
	n, err := io.Copy(out, io.LimitReader(in, remaining+1))
	if closeErr := out.Close(); err != nil || closeErr != nil || n > remaining {
		return 0, fmt.Errorf("cannot copy archive within the 128 MiB job limit")
	}
	return n, nil
}

func (j *FactorJobs) command(ctx context.Context, exe, dir string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, exe, "research", "--no-default", "--net-off",
		"--level", "error", "--datadir", dir, "--config", filepath.Join(dir, "config.yml"))
	cmd.Dir = dir
	childenv.Exact(cmd, []string{"BanDataDir=" + dir, "GOMEMLIMIT=768MiB", "GOMAXPROCS=2"})
	sched.ConfigureProcessTree(cmd)
	return cmd
}

func (j *FactorJobs) run(id, dir string, release func()) {
	defer release()
	defer func() {
		j.mu.Lock()
		j.active = ""
		j.mu.Unlock()
	}()
	status := FactorStatus{ID: id, Status: "failed"}
	status.Error = j.execute(dir)
	if status.Error == "" {
		status.Status = "done"
	} else {
		_ = os.Remove(filepath.Join(dir, "output.jsonl"))
	}
	// Only published status and results survive the job.
	matches, _ := filepath.Glob(filepath.Join(dir, "archive-*.gob"))
	for _, path := range matches {
		_ = os.Remove(path)
	}
	_ = os.Remove(filepath.Join(dir, "config.yml"))
	body, _ := json.Marshal(status)
	pending := filepath.Join(dir, "status.tmp")
	if err := os.WriteFile(pending, body, 0600); err == nil {
		_ = os.Rename(pending, filepath.Join(dir, "status.json"))
	}
}

type factorOutputWriter struct {
	dst       io.Writer
	remaining int64
}

func (w *factorOutputWriter) Write(body []byte) (int, error) {
	if int64(len(body)) > w.remaining {
		w.remaining = -1
		return 0, fmt.Errorf("factor research exceeds the output limit")
	}
	n, err := w.dst.Write(body)
	w.remaining -= int64(n)
	return n, err
}

func (j *FactorJobs) execute(dir string) string {
	exe, err := os.Executable()
	if err != nil {
		return "Research executable unavailable."
	}
	ctx, cancel := context.WithTimeout(j.deps.Context, factorResearchTimeout)
	defer cancel()
	file, err := os.OpenFile(filepath.Join(dir, "output.jsonl"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "Research results are unavailable."
	}
	cmd := j.command(ctx, exe, dir)
	output := &factorOutputWriter{dst: file, remaining: factorOutputLimit}
	cmd.Stdout = output
	// CLI errors may contain configuration values or private filesystem paths.
	cmd.Stderr = io.Discard
	runErr := cmd.Run()
	closeErr := file.Close()
	switch {
	case output.remaining < 0:
		return "Research exceeded the 64 MiB output limit. Reduce the window or disable panel rows."
	case ctx.Err() != nil:
		return "Research timed out or stopped with the developer server."
	case runErr != nil || closeErr != nil:
		return "Research command failed. Check the archive, factor configuration and CLI diagnostics."
	}
	return ""
}

func validFactorResearchID(id string) bool {
	// rand.Text uses the unpadded upper-case base32 alphabet.
	return len(id) == 26 && strings.Trim(id, "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567") == ""
}

func (j *FactorJobs) job(id string) (*os.Root, FactorStatus, error) {
	status := FactorStatus{ID: id, Status: "failed", Error: "Research was interrupted before results were published."}
	if !validFactorResearchID(id) {
		return nil, status, os.ErrNotExist
	}
	base := filepath.Join(j.deps.DataDir(), "factor-research")
	if err := realDir(base); err != nil {
		return nil, status, os.ErrNotExist
	}
	baseRoot, err := os.OpenRoot(base)
	if err != nil {
		return nil, status, err
	}
	defer baseRoot.Close()
	info, err := baseRoot.Lstat(id)
	if err != nil || !info.IsDir() {
		return nil, status, os.ErrNotExist
	}
	root, err := baseRoot.OpenRoot(id)
	if err != nil {
		return nil, status, err
	}
	j.mu.Lock()
	active := j.active == id
	j.mu.Unlock()
	if active {
		return root, FactorStatus{ID: id, Status: "running"}, nil
	}
	if info, err := root.Lstat("status.json"); err == nil && info.Mode().IsRegular() && info.Size() <= 4096 {
		raw, _ := root.ReadFile("status.json")
		var saved FactorStatus
		if json.Unmarshal(raw, &saved) == nil && saved.ID == id && (saved.Status == "done" || saved.Status == "failed") {
			status = saved
		}
	}
	return root, status, nil
}

// Status reads the state of a job.
func (j *FactorJobs) Status(id string) (FactorStatus, error) {
	if !j.Enabled {
		return FactorStatus{}, fail.WithStatus(403, "developer factor research is disabled")
	}
	root, status, err := j.job(id)
	if err != nil {
		return FactorStatus{}, fail.WithStatus(404, "research job not found")
	}
	defer root.Close()
	return status, nil
}

// openOutput opens the output of a finished job.
func (j *FactorJobs) openOutput(id string) (*os.File, error) {
	if !j.Enabled {
		return nil, fail.WithStatus(403, "developer factor research is disabled")
	}
	root, status, err := j.job(id)
	if err != nil {
		return nil, fail.WithStatus(404, "research job not found")
	}
	defer root.Close()
	if status.Status != "done" {
		return nil, fail.WithStatus(409, "research results are unavailable")
	}
	info, err := root.Lstat("output.jsonl")
	if err != nil || !info.Mode().IsRegular() || info.Size() > factorOutputLimit {
		return nil, fail.WithStatus(404, "research output is unavailable")
	}
	file, err := root.Open("output.jsonl")
	if err != nil {
		return nil, fail.WithStatus(404, "research output is unavailable")
	}
	return file, nil
}

// Artifact reads one page of a finished job's output; a negative offset is invalid.
func (j *FactorJobs) Artifact(id, kind string, offset int) (ArtifactPage, error) {
	switch kind {
	case "summary", "evaluation", "portfolio", "panel":
	default:
		return ArtifactPage{}, fail.WithStatus(400, "unknown research artifact")
	}
	if offset < 0 || offset > factorOutputLimit {
		return ArtifactPage{}, fail.WithStatus(400, "invalid artifact offset")
	}
	file, err := j.openOutput(id)
	if err != nil {
		return ArtifactPage{}, err
	}
	defer file.Close()
	result, err := readFactorArtifact(file, kind, offset)
	if err != nil {
		return ArtifactPage{}, fail.WithStatus(422, "research output contains an unreadable row")
	}
	return result, nil
}

// Analysis builds the single-factor analysis (the same research.Analysis `banbot tool factor-analysis` prints) from
// the evaluation events of a finished job.
func (j *FactorJobs) Analysis(id string) (*research.Analysis, error) {
	file, err := j.openOutput(id)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	out, err := research.AnalyzeEvaluationEvents(io.LimitReader(file, factorOutputLimit))
	if err != nil {
		return nil, fail.WithStatus(422, "research output contains an unreadable row")
	}
	return out, nil
}

// ArtifactPage is one page of result rows; Next is the offset of the following page, zero at the end.
type ArtifactPage struct {
	Rows []json.RawMessage `json:"rows"`
	Next int               `json:"next,omitempty"`
}

func readFactorArtifact(reader io.Reader, kind string, offset int) (ArtifactPage, error) {
	result := ArtifactPage{Rows: []json.RawMessage{}}
	scanner := bufio.NewScanner(io.LimitReader(reader, factorOutputLimit))
	scanner.Buffer(make([]byte, 32768), factorOutputRowLimit)
	matched, size := 0, 0
	for scanner.Scan() {
		line := scanner.Bytes()
		if !json.Valid(line) {
			continue
		}
		if factorArtifactKind(line) != kind {
			continue
		}
		if matched >= offset {
			if len(result.Rows) >= 25 || len(result.Rows) > 0 && size+len(line) > factorOutputRowLimit {
				result.Next = matched
				break
			}
			result.Rows = append(result.Rows, append(json.RawMessage(nil), line...))
			size += len(line)
		}
		matched++
	}
	return result, scanner.Err()
}

func factorArtifactKind(line []byte) string {
	if line[0] == '[' {
		var rows []struct{ ManifestID string }
		if json.Unmarshal(line, &rows) == nil && len(rows) > 0 && rows[0].ManifestID != "" {
			return "summary"
		}
		return ""
	}
	var row struct{ Kind, Column, ManifestID string }
	if json.Unmarshal(line, &row) != nil {
		return ""
	}
	switch row.Kind {
	case "evaluation":
		return "evaluation"
	case "decision", "allocation-decision", "target-accepted", "allocation-accepted":
		return "portfolio"
	}
	if row.Column != "" {
		return "panel"
	}
	if row.ManifestID != "" {
		return "summary"
	}
	return ""
}

// realDir checks that dir is a directory and not a symbolic link.
func realDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fail.WithStatus(400, "invalid results directory")
	}
	return nil
}

var jobIDPattern = regexp.MustCompile(`^[A-Za-z0-9]{8,64}$`)

// CheckJobID rejects text that is not the ID of a factor research job.
func CheckJobID(id string) error {
	if !jobIDPattern.MatchString(id) {
		return fail.Invalid("id", "expected a research job ID")
	}
	return nil
}
