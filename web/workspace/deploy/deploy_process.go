package deploy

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

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/banbox/banbot/pkg/childenv"
)

const (
	deployStarting     = "starting"
	Running            = "running"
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

// RunMarket is the run's view of one market: its paper account and that account's lifecycle journal.
type RunMarket struct {
	Label     string              `json:"label,omitempty"`
	Venue     string              `json:"venue,omitempty"`
	Type      string              `json:"type,omitempty"`
	Account   string              `json:"account"`
	Lifecycle *lifecycle.Snapshot `json:"lifecycle,omitempty"`
}

// Run is the view of one managed run. Markets has one section per market; Account and Lifecycle are those of the
// first section (the only one of a single-market run). Records of runs started before sections existed show one
// section without label, venue and type.
type Run struct {
	ID        string              `json:"id"`
	Account   string              `json:"account"`
	Markets   []RunMarket         `json:"markets"`
	Status    string              `json:"status"`
	Log       string              `json:"log"`
	Error     string              `json:"error,omitempty"`
	Lifecycle *lifecycle.Snapshot `json:"lifecycle,omitempty"`
	DashURL   string              `json:"dash_url,omitempty"`
	ExitCode  *int                `json:"exit_code,omitempty"`
}

type Manager struct {
	mu       sync.Mutex
	dir      string
	runs     map[string]Record
	active   *deployChild
	closed   bool
	Revision string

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

func (m *Manager) Start(id string, port int, cfg []byte, dataDir, strategyDir string) (Run, error) {
	if !deployIDPattern.MatchString(id) {
		return Run{}, errDeployID
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return Run{}, errDeployClosed
	}
	if err := m.loadLocked(dataDir); err != nil {
		return Run{}, err
	}
	if run, ok := m.runs[id]; ok {
		return m.view(run), nil
	}
	if m.active != nil {
		return Run{}, errDeployBusy
	}
	if port < 1 || port > 65535 {
		return Run{}, errors.New("invalid deployment dashboard port")
	}
	sections, err := deploySections(id, port, cfg)
	if err != nil {
		return Run{}, err
	}
	exe, err := os.Executable()
	if err != nil {
		return Run{}, errors.New("cannot locate deployment executable")
	}
	root, err := openDeployRoot(m.dir)
	if err != nil {
		return Run{}, errDeployStorage
	}
	defer root.Close()
	if !isPrivateDeployDir(root, "runs") || !isPrivateDeployDir(root, "robot") {
		return Run{}, errDeployStorage
	}
	lease, err := acquireDeployLease(root)
	if err != nil {
		return Run{}, err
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
			return Run{}, errors.New("deployment ID is already reserved")
		}
		return Run{}, errDeployStorage
	}
	cfgPath := filepath.Join(runDir, "config.yml")
	record := Record{ID: id, Status: deployStarting, Markets: sections}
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
	childenv.Exact(cmd, deployChildEnv(strategyDir))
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
	if m.Revision != "" {
		revision, err := FileRevision(exe)
		if err != nil || revision != m.Revision {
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
	// the arguments are bound now: lease is cleared below, after ownership moved to the waiter
	owned := lease
	goroutine.Detached("deploy.Manager.Start", func() { m.wait(child, owned, stdout, stderr) })
	goroutine.Detached("deploy.Manager.Start#2", func() { m.awaitDashboard(child, address) })
	lease = nil
	return m.view(record), nil
}

func deployChildEnv(strategyDir string) []string {
	env := []string{"BanStratDir=" + strategyDir}
	for _, key := range []string{"LANG", "LC_ALL", "LC_CTYPE", "LC_MESSAGES", "TZ"} {
		if value, ok := os.LookupEnv(key); ok {
			env = append(env, key+"="+value)
		}
	}
	return env
}

func (m *Manager) failStart(root *os.Root, record Record, message string) (Run, error) {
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

func (m *Manager) wait(child *deployChild, lease *os.File, stdout, stderr *deployStream) {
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
		(record.ExitCode != nil && *record.ExitCode == 1 && deployCleanShutdowns(readDeployJournals(m.dir, record)))):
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

func (m *Manager) Get(id string) (Run, error) {
	if !deployIDPattern.MatchString(id) {
		return Run{}, errDeployID
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	run, ok := m.runs[id]
	if !ok {
		return Run{}, errDeployNotFound
	}
	return m.view(run), nil
}

func (m *Manager) Stop(id string) (Run, error) {
	if !deployIDPattern.MatchString(id) {
		return Run{}, errDeployID
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.runs[id]; !ok {
		return Run{}, errDeployNotFound
	}
	err := m.stopLocked(id)
	return m.view(m.runs[id]), err
}

func (m *Manager) stopLocked(id string) error {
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

func (m *Manager) List() []Run {
	m.mu.Lock()
	defer m.mu.Unlock()
	records := make([]Record, 0, len(m.runs))
	for _, run := range m.runs {
		records = append(records, run)
	}
	sort.Slice(records, func(i, j int) bool {
		if records[i].StartedMS != records[j].StartedMS {
			return records[i].StartedMS > records[j].StartedMS
		}
		return records[i].ID < records[j].ID
	})
	runs := make([]Run, 0, min(len(records), 50))
	for _, record := range records[:cap(runs)] {
		runs = append(runs, m.view(record))
	}
	return runs
}

func (m *Manager) Close() {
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

func (m *Manager) view(record Record) Run {
	run := Run{ID: record.ID, Status: record.Status, Error: record.Failure}
	switch record.Status {
	case deployStarting:
		run.Log = "Waiting for the deployment dashboard."
	case Running:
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
	snapshots := readDeployJournals(m.dir, record)
	run.Markets = make([]RunMarket, len(record.Markets))
	for i, market := range record.Markets {
		run.Markets[i] = RunMarket{Label: market.Label, Venue: market.Venue, Type: market.Type, Account: market.Account, Lifecycle: snapshots[i]}
	}
	if len(record.Markets) > 0 {
		run.Account, run.Lifecycle = record.Markets[0].Account, snapshots[0]
	}
	return run
}
