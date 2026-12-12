package dev

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/gofiber/fiber/v2"
	"gopkg.in/yaml.v3"
)

const (
	factorArchiveLimit     = 128 << 20
	factorOutputLimit      = 64 << 20
	factorOutputRowLimit   = 1 << 20
	factorResearchTimeout  = 10 * time.Minute
	factorResearchJobLimit = 32
)

type factorResearchService struct {
	mu      sync.Mutex
	enabled bool
	active  string
}

type factorResearchStatus struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

func (s *DevServer) regFactorResearchAPI(api fiber.Router) {
	api.Post("/factor_draft", requireFactorWorkbenchAuth, handleWorkbenchDraft)
	api.Post("/factor_validate", requireFactorWorkbenchAuth, validateWorkbenchExpression)
	api.Get("/factor_research", requireFactorWorkbenchAuth, func(c *fiber.Ctx) error {
		return c.JSON(fiber.Map{"data": fiber.Map{"enabled": s.factorResearch.enabled}})
	})
	api.Post("/factor_research", requireFactorWorkbenchAuth, s.submitFactorResearch)
	api.Get("/factor_research/id", requireFactorWorkbenchAuth, s.getFactorResearch)
	api.Get("/factor_research/artifact", requireFactorWorkbenchAuth, s.getFactorArtifact)
}

func requireFactorWorkbenchAuth(c *fiber.Ctx) error {
	// Set by the developer Basic Auth middleware after credential verification.
	if c.Locals(devWebAuthUserKey{}) != "banbot" {
		return factorWorkbenchError(c, 403, fmt.Errorf("start the developer Web server with --password to use the factor workbench"))
	}
	return c.Next()
}

func (s *DevServer) submitFactorResearch(c *fiber.Ctx) error {
	if !s.factorResearch.enabled {
		return factorWorkbenchError(c, 403, fmt.Errorf("developer factor research is disabled"))
	}
	if origin := c.Get(fiber.HeaderOrigin); origin != "" {
		u, err := url.Parse(origin)
		if err != nil || u.Host != c.Hostname() || (u.Scheme != "http" && u.Scheme != "https") {
			return factorWorkbenchError(c, 403, fmt.Errorf("research requests must come from the developer Web origin"))
		}
	}
	var req factorResearchSubmitIn
	if err := c.BodyParser(&req); err != nil {
		return factorWorkbenchError(c, 400, fmt.Errorf("invalid research request"))
	}
	status, err := s.submitFactorResearchCore(req)
	if err != nil {
		return workbenchReply(c, err)
	}
	return c.Status(fiber.StatusAccepted).JSON(fiber.Map{"data": status})
}

type factorResearchSubmitIn struct {
	Config string `json:"config"`
}

// submitFactorResearchCore prepares and launches one research job.
func (s *DevServer) submitFactorResearchCore(req factorResearchSubmitIn) (factorResearchStatus, error) {
	if !s.factorResearch.enabled {
		return factorResearchStatus{}, failWorkbench(403, "developer factor research is disabled")
	}
	if !s.factorResearch.mu.TryLock() {
		return factorResearchStatus{}, failWorkbench(409, "a factor research job is already being prepared")
	}
	defer s.factorResearch.mu.Unlock()
	if s.factorResearch.active != "" {
		return factorResearchStatus{}, failWorkbench(409, "a factor research job is already running")
	}
	s.wsMu.Lock()
	if s.stopped.Load() {
		s.wsMu.Unlock()
		return factorResearchStatus{}, failWorkbench(503, "developer server is stopping")
	}
	s.wg.Add(1)
	s.wsMu.Unlock()
	launched := false
	defer func() {
		if !launched {
			s.wg.Done()
		}
	}()
	base := filepath.Join(s.DataDir(), "factor-research")
	if err := os.Mkdir(base, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return factorResearchStatus{}, failWorkbench(500, "cannot initialize the research results directory")
	}
	if err := optimizeRealDir(base); err != nil {
		return factorResearchStatus{}, failWorkbench(500, "invalid research results directory")
	}
	baseDir, err := os.Open(base)
	if err != nil {
		return factorResearchStatus{}, failWorkbench(500, "cannot inspect research results directory")
	}
	jobs, readErr := baseDir.ReadDir(factorResearchJobLimit)
	_ = baseDir.Close()
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return factorResearchStatus{}, failWorkbench(500, "cannot inspect research results directory")
	}
	if len(jobs) >= factorResearchJobLimit {
		return factorResearchStatus{}, failWorkbench(409, "research job directory has reached its 32-job limit")
	}
	id := rand.Text()
	dir := filepath.Join(base, id)
	if err := os.Mkdir(dir, 0700); err != nil {
		return factorResearchStatus{}, failWorkbench(500, "cannot create research job directory")
	}
	if err := prepareFactorResearch(s.DataDir(), dir, req.Config); err != nil {
		_ = os.RemoveAll(dir)
		return factorResearchStatus{}, &workbenchFail{status: 400, err: err}
	}
	s.factorResearch.active = id
	launched = true
	go s.runFactorResearch(id, dir)
	return factorResearchStatus{ID: id, Status: "running"}, nil
}

func prepareFactorResearch(dataDir, dir, raw string) error {
	var src map[string]any
	if err := decodeFactorWorkbenchYAML(raw, &src, false); err != nil {
		return err
	}
	if src["accounts"] != nil {
		return fmt.Errorf("research configuration must use the isolated default account")
	}
	if value, exists := src["execution"]; exists {
		execution, ok := value.(map[string]any)
		funding, _ := execution["funding_policy"].(string)
		if !ok || len(execution) != 1 || (funding != "explicit-zero" && funding != "required-stream") {
			return fmt.Errorf("research execution accepts only funding_policy: explicit-zero or required-stream")
		}
	}
	policies, ok := src["run_policy"].([]any)
	if !ok || len(policies) == 0 || len(policies) > 8 {
		return fmt.Errorf("research configuration requires 1–8 factor policies")
	}
	run := map[string]any{"run_policy": policies}
	for _, key := range []string{"config_version", "time_range", "run_timeframes", "wallet_amounts", "base_currency", "data", "execution"} {
		if value, ok := src[key]; ok {
			run[key] = value
		}
	}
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
	if err := optimizeRealDir(archivesPath); err != nil {
		return fmt.Errorf("factor-archives must be a local directory under BanDataDir")
	}
	archives, err := os.OpenRoot(archivesPath)
	if err != nil {
		return fmt.Errorf("cannot open factor-archives")
	}
	defer archives.Close()
	var bytesCopied int64
	copies := make(map[string]string)
	copyArchive := func(raw any) (string, error) {
		name, ok := raw.(string)
		if !ok || !filepath.IsLocal(name) || hasParentPathComponent(name) || strings.ContainsAny(name, "\\$@\x00") {
			return "", fmt.Errorf("archives require relative paths inside factor-archives")
		}
		name = filepath.Clean(name)
		if path, ok := copies[name]; ok {
			return path, nil
		}
		path := filepath.Join(dir, fmt.Sprintf("archive-%d.gob", len(copies)))
		n, err := snapshotFactorArchive(archives, name, path, factorArchiveLimit-bytesCopied)
		if err != nil {
			return "", err
		}
		bytesCopied += n
		copies[name] = path
		return path, nil
	}
	rootArchive := data["archive"]
	for i, value := range policies {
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
				snapshot, err := copyArchive(path)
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
					snapshot, err := copyArchive(item["path"])
					if err != nil {
						return err
					}
					item["path"] = snapshot
				}
			}
		}
		if !pathSet && rootArchive == nil {
			return fmt.Errorf("run_policy[%d] requires an archive or archive slices", i)
		}
	}
	if rootArchive != nil {
		snapshot, err := copyArchive(rootArchive)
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

func newFactorResearchCommand(ctx context.Context, exe, dir string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, exe, "research", "--no-default", "--net-off",
		"--level", "error", "--datadir", dir, "--config", filepath.Join(dir, "config.yml"))
	cmd.Dir = dir
	cmd.Env = []string{"BanDataDir=" + dir, "GOMEMLIMIT=768MiB", "GOMAXPROCS=2"}
	configureOptimizeProcess(cmd)
	return cmd
}

func (s *DevServer) runFactorResearch(id, dir string) {
	defer s.wg.Done()
	defer func() {
		s.factorResearch.mu.Lock()
		s.factorResearch.active = ""
		s.factorResearch.mu.Unlock()
	}()
	status := factorResearchStatus{ID: id, Status: "failed"}
	status.Error = executeFactorResearch(s.ctx, dir)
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

func executeFactorResearch(parent context.Context, dir string) string {
	exe, err := os.Executable()
	if err != nil {
		return "Research executable unavailable."
	}
	ctx, cancel := context.WithTimeout(parent, factorResearchTimeout)
	defer cancel()
	file, err := os.OpenFile(filepath.Join(dir, "output.jsonl"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "Research results are unavailable."
	}
	cmd := newFactorResearchCommand(ctx, exe, dir)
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

func (s *DevServer) factorResearchJob(id string) (*os.Root, factorResearchStatus, error) {
	status := factorResearchStatus{ID: id, Status: "failed", Error: "Research was interrupted before results were published."}
	if !validFactorResearchID(id) {
		return nil, status, os.ErrNotExist
	}
	base := filepath.Join(s.DataDir(), "factor-research")
	if err := optimizeRealDir(base); err != nil {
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
	s.factorResearch.mu.Lock()
	active := s.factorResearch.active == id
	s.factorResearch.mu.Unlock()
	if active {
		return root, factorResearchStatus{ID: id, Status: "running"}, nil
	}
	if info, err := root.Lstat("status.json"); err == nil && info.Mode().IsRegular() && info.Size() <= 4096 {
		raw, _ := root.ReadFile("status.json")
		var saved factorResearchStatus
		if json.Unmarshal(raw, &saved) == nil && saved.ID == id && (saved.Status == "done" || saved.Status == "failed") {
			status = saved
		}
	}
	return root, status, nil
}

func (s *DevServer) getFactorResearch(c *fiber.Ctx) error {
	out, err := s.getFactorResearchCore(c.Query("id"))
	if err != nil {
		return workbenchReply(c, err)
	}
	return c.JSON(out)
}

func (s *DevServer) getFactorResearchCore(id string) (fiber.Map, error) {
	if !s.factorResearch.enabled {
		return nil, failWorkbench(403, "developer factor research is disabled")
	}
	root, status, err := s.factorResearchJob(id)
	if err != nil {
		return nil, failWorkbench(404, "research job not found")
	}
	defer root.Close()
	return fiber.Map{"data": status}, nil
}

func (s *DevServer) getFactorArtifact(c *fiber.Ctx) error {
	if !s.factorResearch.enabled {
		return factorWorkbenchError(c, 403, fmt.Errorf("developer factor research is disabled"))
	}
	offset, err := strconv.Atoi(c.Query("offset", "0"))
	if err != nil {
		offset = -1
	}
	out, err := s.getFactorArtifactCore(c.Query("id"), c.Query("kind"), offset)
	if err != nil {
		return workbenchReply(c, err)
	}
	return c.JSON(out)
}

// getFactorArtifactCore reads one page of a finished job's output; a negative offset is invalid.
func (s *DevServer) getFactorArtifactCore(id, kind string, offset int) (fiber.Map, error) {
	if !s.factorResearch.enabled {
		return nil, failWorkbench(403, "developer factor research is disabled")
	}
	switch kind {
	case "summary", "evaluation", "portfolio", "panel":
	default:
		return nil, failWorkbench(400, "unknown research artifact")
	}
	if offset < 0 || offset > factorOutputLimit {
		return nil, failWorkbench(400, "invalid artifact offset")
	}
	root, status, err := s.factorResearchJob(id)
	if err != nil {
		return nil, failWorkbench(404, "research job not found")
	}
	defer root.Close()
	if status.Status != "done" {
		return nil, failWorkbench(409, "research results are unavailable")
	}
	info, err := root.Lstat("output.jsonl")
	if err != nil || !info.Mode().IsRegular() || info.Size() > factorOutputLimit {
		return nil, failWorkbench(404, "research output is unavailable")
	}
	file, err := root.Open("output.jsonl")
	if err != nil {
		return nil, failWorkbench(404, "research output is unavailable")
	}
	defer file.Close()
	result, err := readFactorArtifact(file, kind, offset)
	if err != nil {
		return nil, failWorkbench(422, "research output contains an unreadable row")
	}
	return fiber.Map{"data": result}, nil
}

type factorArtifactPage struct {
	Rows []json.RawMessage `json:"rows"`
	Next int               `json:"next,omitempty"`
}

func readFactorArtifact(reader io.Reader, kind string, offset int) (factorArtifactPage, error) {
	result := factorArtifactPage{Rows: []json.RawMessage{}}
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
