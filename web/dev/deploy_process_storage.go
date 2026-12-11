package dev

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/lifecycle"
	"gopkg.in/yaml.v3"
)

var (
	errDeployStorage     = errors.New("deployment storage is unavailable")
	deployJournalPattern = regexp.MustCompile(`^[0-9a-f]{64}\.json$`)
)

type deployRecord struct {
	ID              string `json:"id"`
	Account         string `json:"account"`
	Status          string `json:"status"`
	Journal         string `json:"journal"`
	StartedMS       int64  `json:"started_ms"`
	ExitCode        *int   `json:"exit_code,omitempty"`
	Diagnostics     uint32 `json:"diagnostics,omitempty"`
	StartupTimedOut bool   `json:"startup_timed_out,omitempty"`

	Port              int    `json:"-"`
	Failure           string `json:"-"`
	PersistenceFailed bool   `json:"-"`
}

// load restores observation without adopting operating-system processes.
func (m *deployManager) load(dataDir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.loadLocked(dataDir)
}

func (m *deployManager) loadLocked(dataDir string) error {
	if dataDir == "" {
		return errDeployStorage
	}
	base, err := filepath.EvalSymlinks(dataDir)
	if err != nil {
		return errDeployStorage
	}
	base, err = filepath.Abs(base)
	if err != nil {
		return errDeployStorage
	}
	dir := filepath.Join(base, "deploy")
	if m.dir != "" {
		if m.dir != dir {
			return errDeployStorage
		}
		return nil
	}
	parent, err := os.OpenRoot(base)
	if err != nil {
		return errDeployStorage
	}
	defer parent.Close()
	if !ensurePrivateDeployDir(parent, "deploy") {
		return errDeployStorage
	}
	root, err := parent.OpenRoot("deploy")
	if err != nil {
		return errDeployStorage
	}
	defer root.Close()
	if !ensurePrivateDeployDir(root, "runs") || !ensurePrivateDeployDir(root, "robot") {
		return errDeployStorage
	}
	runs, err := root.Open("runs")
	if err != nil {
		return errDeployStorage
	}
	defer runs.Close()
	entries, err := runs.ReadDir(-1)
	if err != nil {
		return errDeployStorage
	}
	m.dir = dir
	m.runs = make(map[string]deployRecord)
	for _, entry := range entries {
		id := entry.Name()
		if entry.IsDir() && deployIDPattern.MatchString(id) {
			if run, ok := readDeployRecord(root, id); ok {
				m.runs[id] = run
			}
		}
	}
	return nil
}

func ensurePrivateDeployDir(root *os.Root, path string) bool {
	if err := root.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return false
	}
	return isPrivateDeployDir(root, path)
}

func isPrivateDeployDir(root *os.Root, path string) bool {
	info, err := root.Lstat(path)
	return err == nil && info.IsDir() && info.Mode().Perm()&0077 == 0
}

func openDeployRoot(dir string) (*os.Root, error) {
	parent, err := os.OpenRoot(filepath.Dir(dir))
	if err != nil {
		return nil, errDeployStorage
	}
	defer parent.Close()
	if !isPrivateDeployDir(parent, "deploy") {
		return nil, errDeployStorage
	}
	return parent.OpenRoot("deploy")
}

func writeDeployConfig(root *os.Root, path string, cfg []byte) bool {
	file, err := root.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return false
	}
	_, writeErr := file.Write(cfg)
	return errors.Join(writeErr, file.Close()) == nil
}

func writeDeployRecord(root *os.Root, record deployRecord) bool {
	runDir := filepath.Join("runs", record.ID)
	if !isPrivateDeployDir(root, runDir) {
		return false
	}
	path := filepath.Join(runDir, "result.json")
	tmp := filepath.Join(runDir, ".result.tmp")
	file, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return false
	}
	defer root.Remove(tmp)
	writeErr := json.NewEncoder(file).Encode(record)
	syncErr := file.Sync()
	closeErr := file.Close()
	return errors.Join(writeErr, syncErr, closeErr) == nil && root.Rename(tmp, path) == nil
}

func readDeployRecord(root *os.Root, id string) (deployRecord, bool) {
	runDir := filepath.Join("runs", id)
	var record deployRecord
	if !isPrivateDeployDir(root, runDir) ||
		!readDeployJSON(root, filepath.Join(runDir, "result.json"), &record) ||
		record.ID != id || !deployAccountPattern.MatchString(record.Account) ||
		!deployJournalPattern.MatchString(record.Journal) {
		return deployRecord{}, false
	}
	switch record.Status {
	case deployStopped, deployExited:
		return record, true
	case deployStarting:
		record.Status = deployStatusFailed
		record.Failure = "The previous web supervisor did not record an exit. Child process state is unknown."
		return record, true
	case deployStatusFailed:
		record.Failure = "deployment failed"
		if record.StartupTimedOut {
			record.Failure = deployTimeoutError
		}
		return record, true
	default:
		return deployRecord{}, false
	}
}

func readDeployJSON(root *os.Root, path string, value any) bool {
	const maxFile = 32 << 10
	info, err := root.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxFile {
		return false
	}
	file, err := root.Open(path)
	if err != nil {
		return false
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxFile+1))
	return err == nil && len(data) <= maxFile && json.Unmarshal(data, value) == nil
}

func deployJournalName(id, account string, port int, cfg []byte) (string, error) {
	var spec struct {
		Name      string                          `yaml:"name"`
		Env       string                          `yaml:"env"`
		Currency  string                          `yaml:"base_currency"`
		Markets   map[string]*config.MarketConfig `yaml:"markets"`
		Dashboard struct {
			Enable bool   `yaml:"enable"`
			BindIP string `yaml:"bind_ip"`
			Port   int    `yaml:"port"`
		} `yaml:"api_server"`
	}
	if yaml.Unmarshal(cfg, &spec) != nil {
		return "", errors.New("invalid paper deployment configuration")
	}
	_, market := soleDeployMarket(&config.Config{Markets: spec.Markets})
	if market == nil || spec.Name != "deploy-"+id || spec.Env != "dry_run" || spec.Currency == "" ||
		!spec.Dashboard.Enable || spec.Dashboard.BindIP != "127.0.0.1" || spec.Dashboard.Port != port {
		return "", errors.New("invalid paper deployment configuration")
	}
	identity, _ := json.Marshal([]string{spec.Name, spec.Env, market.TradeVenue() + "/" + market.Type + "/dry_run", account, spec.Currency})
	return fmt.Sprintf("%x.json", sha256.Sum256(identity)), nil
}

func readDeployJournal(dir string, record deployRecord) *lifecycle.Snapshot {
	if record.StartedMS == 0 {
		return nil
	}
	root, err := openDeployRoot(dir)
	if err != nil {
		return nil
	}
	defer root.Close()
	journalDir := filepath.Join("robot", "execution", "robot-lifecycle")
	for _, path := range []string{"robot", filepath.Join("robot", "execution"), journalDir} {
		info, err := root.Lstat(path)
		if err != nil || !info.IsDir() {
			return nil
		}
	}
	var snapshot lifecycle.Snapshot
	if !readDeployJSON(root, filepath.Join(journalDir, record.Journal), &snapshot) ||
		snapshot.Current == nil || snapshot.Current.StartedMS < record.StartedMS ||
		snapshot.Current.StoppedMS < 0 || len(snapshot.Current.Events) > 64 {
		return nil
	}
	run := snapshot.Current
	events := make([]lifecycle.Event, 0, len(run.Events))
	for _, event := range run.Events {
		switch event.Kind {
		case "startup", "recovery", "disconnect", "error", "stop_requested", "cancel_orders", "order_finality", "positions", "stopped":
			switch event.Result {
			case "started", "ok", "failed", "not_performed", "unconfirmed":
				if event.AtMS >= run.StartedMS {
					events = append(events, event)
				}
			}
		}
	}
	run.Events = events
	return &lifecycle.Snapshot{Current: run}
}

func deployCleanShutdown(snapshot *lifecycle.Snapshot) bool {
	if snapshot == nil || snapshot.Current.StoppedMS == 0 {
		return false
	}
	requested := false
	for _, event := range snapshot.Current.Events {
		if event.Kind == "stop_requested" && event.Result == "started" {
			requested = true
		}
		if event.Kind == "stopped" {
			return requested && event.Result == "ok" && event.AtMS == snapshot.Current.StoppedMS
		}
	}
	return false
}
