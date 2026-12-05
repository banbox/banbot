package dev

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/banbox/banbot/internal/lifecycle"
)

const (
	deployStarting     = "starting"
	deployRunning      = "running"
	deployStopping     = "stopping"
	deployStopped      = "stopped"
	deployStatusFailed = "failed"
	deployExited       = "exited"
	deployTimeoutError = "deployment dashboard startup timed out"
)

var (
	deployIDPattern      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)
	deployAccountPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
	errDeployID          = errors.New("invalid deployment ID")
	errDeployNotFound    = errors.New("deployment not found")
	errDeployBusy        = errors.New("a deployment is already active")
	errDeployClosed      = errors.New("deployment manager is closed")
)

type deployRun struct {
	ID        string              `json:"id"`
	Account   string              `json:"account"`
	Status    string              `json:"status"`
	Log       string              `json:"log"`
	Error     string              `json:"error,omitempty"`
	Lifecycle *lifecycle.Snapshot `json:"lifecycle,omitempty"`
	DashURL   string              `json:"dash_url,omitempty"`
	ExitCode  *int                `json:"exit_code,omitempty"`
}

type deployManager struct {
	mu       sync.Mutex
	dir      string
	runs     map[string]deployRecord
	active   *deployChild
	closed   bool
	revision string

	// The zero value always launches the current executable.
	command        func(string, ...string) *exec.Cmd
	startupTimeout time.Duration
}

type deployChild struct {
	id     string
	cmd    *exec.Cmd
	done   chan struct{}
	output *deployOutput
}

func (m *deployManager) start(id, account string, port int, cfg []byte, dataDir, strategyDir string) (deployRun, error) {
	if !deployIDPattern.MatchString(id) {
		return deployRun{}, errDeployID
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return deployRun{}, errDeployClosed
	}
	if err := m.loadLocked(dataDir); err != nil {
		return deployRun{}, err
	}
	if run, ok := m.runs[id]; ok {
		return m.view(run), nil
	}
	if m.active != nil {
		return deployRun{}, errDeployBusy
	}
	if !deployAccountPattern.MatchString(account) || port < 1 || port > 65535 {
		return deployRun{}, errors.New("invalid deployment account or dashboard port")
	}
	journal, err := deployJournalName(id, account, port, cfg)
	if err != nil {
		return deployRun{}, err
	}
	exe, err := os.Executable()
	if err != nil {
		return deployRun{}, errors.New("cannot locate deployment executable")
	}
	root, err := openDeployRoot(m.dir)
	if err != nil {
		return deployRun{}, errDeployStorage
	}
	defer root.Close()
	if !isPrivateDeployDir(root, "runs") || !isPrivateDeployDir(root, "robot") {
		return deployRun{}, errDeployStorage
	}
	lease, err := acquireDeployLease(root)
	if err != nil {
		return deployRun{}, err
	}
	defer func() {
		if lease != nil {
			_ = lease.Close()
		}
	}()

	runDir := filepath.Join("runs", id)
	// An existing ID is reserved even when the previous owner left no exit status.
	if err := root.Mkdir(runDir, 0700); err != nil {
		if errors.Is(err, os.ErrExist) {
			if run, ok := readDeployRecord(root, id); ok {
				m.runs[id] = run
				return m.view(run), nil
			}
			return deployRun{}, errors.New("deployment ID is already reserved")
		}
		return deployRun{}, errDeployStorage
	}
	cfgPath := filepath.Join(runDir, "config.yml")
	record := deployRecord{ID: id, Account: account, Status: deployStarting, Journal: journal}
	m.runs[id] = record
	if err := copyDeployAssets(root, filepath.Dir(m.dir)); err != nil {
		return m.failStart(root, record, "cannot prepare dashboard assets")
	}
	if !writeDeployConfig(root, cfgPath, cfg) {
		return m.failStart(root, record, "cannot write deployment configuration")
	}

	command := m.command
	if command == nil {
		command = exec.Command
	}
	cmd := command(exe, "trade", "--no-default", "--config", filepath.Join(m.dir, cfgPath),
		"--datadir", filepath.Join(m.dir, "robot"))
	cmd.Env = deployChildEnv(strategyDir)
	address := fmt.Sprintf("http://127.0.0.1:%d", port)
	output := &deployOutput{bound: make(chan struct{})}
	stdout := &deployStream{output: output, address: address}
	stderr := &deployStream{output: output}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	cmd.WaitDelay = time.Second
	// Keep the lease held by the child even if its web process goes away.
	cmd.ExtraFiles = append(cmd.ExtraFiles, lease)
	record.StartedMS = time.Now().UnixMilli()
	if !writeDeployRecord(root, record) {
		return m.failStart(root, record, "cannot record deployment start")
	}
	if m.revision != "" {
		revision, err := deployFileRevision(exe)
		if err != nil || revision != m.revision {
			return m.failStart(root, record, "deployment binary revision changed")
		}
	}
	if err := cmd.Start(); err != nil {
		return m.failStart(root, record, "cannot launch deployment process")
	}
	record.Port = port
	m.runs[id] = record
	child := &deployChild{id: id, cmd: cmd, done: make(chan struct{}), output: output}
	m.active = child
	go m.wait(child, lease, stdout, stderr)
	go m.awaitDashboard(child, address)
	lease = nil
	return m.view(record), nil
}

func deployChildEnv(strategyDir string) []string {
	env := []string{"BanStratDir=" + strategyDir, "BANBOT_LIFECYCLE=on"}
	for _, key := range []string{"LANG", "LC_ALL", "LC_CTYPE", "LC_MESSAGES", "TZ"} {
		if value, ok := os.LookupEnv(key); ok {
			env = append(env, key+"="+value)
		}
	}
	return env
}

func (m *deployManager) failStart(root *os.Root, record deployRecord, message string) (deployRun, error) {
	record.Status = deployStatusFailed
	record.Failure = message
	_ = root.Remove(filepath.Join("runs", record.ID, "config.yml"))
	m.runs[record.ID] = record
	if !writeDeployRecord(root, record) {
		record.PersistenceFailed = true
		m.runs[record.ID] = record
	}
	return m.view(record), errors.New(message)
}

func (m *deployManager) wait(child *deployChild, lease *os.File, stdout, stderr *deployStream) {
	err := child.cmd.Wait()
	stdout.flush()
	stderr.flush()
	m.mu.Lock()
	defer m.mu.Unlock()
	defer close(child.done)
	defer lease.Close()
	record := m.runs[child.id]
	record.Diagnostics = child.output.diagnostics.Load()
	if code := child.cmd.ProcessState.ExitCode(); code >= 0 {
		record.ExitCode = &code
	}
	switch {
	case record.StartupTimedOut:
		record.Status = deployStatusFailed
		record.Failure = deployTimeoutError
	case record.Status == deployStopping && (err == nil ||
		(record.ExitCode != nil && *record.ExitCode == 1 && deployCleanShutdown(readDeployJournal(m.dir, record)))):
		record.Status = deployStopped
	case err != nil:
		record.Status = deployStatusFailed
		record.Failure = "deployment process ended abnormally"
	default:
		record.Status = deployExited
	}
	record.Port = 0
	root, openErr := openDeployRoot(m.dir)
	if openErr == nil {
		defer root.Close()
		_ = root.Remove(filepath.Join("runs", record.ID, "config.yml"))
	}
	record.PersistenceFailed = openErr != nil || !writeDeployRecord(root, record)
	m.runs[child.id] = record
	m.active = nil
}

func (m *deployManager) get(id string) (deployRun, error) {
	if !deployIDPattern.MatchString(id) {
		return deployRun{}, errDeployID
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	run, ok := m.runs[id]
	if !ok {
		return deployRun{}, errDeployNotFound
	}
	return m.view(run), nil
}

func (m *deployManager) stop(id string) (deployRun, error) {
	if !deployIDPattern.MatchString(id) {
		return deployRun{}, errDeployID
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.runs[id]; !ok {
		return deployRun{}, errDeployNotFound
	}
	err := m.stopLocked(id)
	return m.view(m.runs[id]), err
}

func (m *deployManager) stopLocked(id string) error {
	if m.active == nil || m.active.id != id || m.runs[id].Status == deployStopping {
		return nil
	}
	err := m.active.cmd.Process.Signal(syscall.SIGTERM)
	if errors.Is(err, os.ErrProcessDone) {
		return nil
	}
	if err != nil {
		return errors.New("cannot signal deployment process")
	}
	run := m.runs[id]
	run.Status = deployStopping
	run.Port = 0
	m.runs[id] = run
	return nil
}

func (m *deployManager) list() []deployRun {
	m.mu.Lock()
	defer m.mu.Unlock()
	records := make([]deployRecord, 0, len(m.runs))
	for _, run := range m.runs {
		records = append(records, run)
	}
	sort.Slice(records, func(i, j int) bool {
		if records[i].StartedMS != records[j].StartedMS {
			return records[i].StartedMS > records[j].StartedMS
		}
		return records[i].ID < records[j].ID
	})
	runs := make([]deployRun, 0, min(len(records), 50))
	for _, record := range records[:cap(runs)] {
		runs = append(runs, m.view(record))
	}
	return runs
}

func (m *deployManager) close() {
	m.mu.Lock()
	m.closed = true
	child := m.active
	if child != nil {
		_ = m.stopLocked(child.id)
	}
	m.mu.Unlock()
	if child != nil {
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		select {
		case <-child.done:
		case <-timer.C:
		}
	}
}

func (m *deployManager) view(record deployRecord) deployRun {
	run := deployRun{ID: record.ID, Account: record.Account, Status: record.Status, Error: record.Failure}
	switch record.Status {
	case deployStarting:
		run.Log = "Waiting for the deployment dashboard."
	case deployRunning:
		run.Log = "Deployment process started."
		run.DashURL = fmt.Sprintf("http://127.0.0.1:%d/dash/", record.Port)
	case deployStopping:
		run.Log = "Graceful stop requested."
	case deployStopped:
		run.Log = "Deployment process stopped."
	case deployExited:
		run.Log = "Deployment process exited."
	case deployStatusFailed:
		run.Log = "Deployment failed."
	}
	if record.ExitCode != nil {
		code := *record.ExitCode
		run.ExitCode = &code
		run.Log += fmt.Sprintf(" Exit code %d.", code)
	}
	if record.PersistenceFailed {
		run.Log += " Could not save terminal status."
	}
	flags := record.Diagnostics
	if m.active != nil && m.active.id == record.ID {
		flags = m.active.output.diagnostics.Load()
	}
	var diagnostics strings.Builder
	diagnostics.WriteString(run.Log)
	for i, diagnostic := range deployDiagnostics {
		if flags&(1<<i) != 0 {
			diagnostics.WriteByte(' ')
			diagnostics.WriteString(diagnostic.message)
		}
	}
	run.Log = diagnostics.String()
	run.Lifecycle = readDeployJournal(m.dir, record)
	return run
}
