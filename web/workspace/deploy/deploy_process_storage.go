package deploy

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/lifecycle"
	"gopkg.in/yaml.v3"
)

var (
	errDeployStorage     = errors.New("deployment storage is unavailable")
	deployJournalPattern = regexp.MustCompile(`^[0-9a-f]{64}\.json$`)
)

// RecordMarket is the part of a run's record that belongs to one market: the paper account that trades it and the
// journals its account can have written (one per settlement currency the account may settle in; the robot's journal
// name hashes the settlement currency, which is known only to the running robot).
type RecordMarket struct {
	Label    string   `json:"label"`
	Venue    string   `json:"venue,omitempty"`
	Type     string   `json:"type,omitempty"`
	Account  string   `json:"account"`
	Journals []string `json:"journals"`
}

// Record is the stored result of one run. A run has one section per market; records written before runs could span
// several markets carry the single account and journal at the top (legacy fields, read once into Markets and never
// written back).
type Record struct {
	ID              string         `json:"id"`
	Status          string         `json:"status"`
	Markets         []RecordMarket `json:"markets"`
	StartedMS       int64          `json:"started_ms"`
	ExitCode        *int           `json:"exit_code,omitempty"`
	Diagnostics     uint32         `json:"diagnostics,omitempty"`
	StartupTimedOut bool           `json:"startup_timed_out,omitempty"`

	LegacyAccount string `json:"account,omitempty"`
	LegacyJournal string `json:"journal,omitempty"`

	Port              int    `json:"-"`
	Failure           string `json:"-"`
	PersistenceFailed bool   `json:"-"`
}

// load restores observation without adopting operating-system processes.
func (m *Manager) Load(dataDir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.loadLocked(dataDir)
}

func (m *Manager) loadLocked(dataDir string) error {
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
	m.runs = make(map[string]Record)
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

func writeDeployRecord(root *os.Root, record Record) bool {
	runDir := filepath.Join("runs", record.ID)
	if !isPrivateDeployDir(root, runDir) {
		return false
	}
	path := filepath.Join(runDir, "result.json")
	tmp := filepath.Join(runDir, ".result.tmp")
	_ = root.Remove(tmp) // left by a killed supervisor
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

func readDeployRecord(root *os.Root, id string) (Record, bool) {
	runDir := filepath.Join("runs", id)
	var record Record
	if !isPrivateDeployDir(root, runDir) ||
		!readDeployJSON(root, filepath.Join(runDir, "result.json"), &record) ||
		record.ID != id || !normalizeRecord(&record) {
		return Record{}, false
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
		return Record{}, false
	}
}

// normalizeRecord moves a legacy single-market record into the market sections and checks every section.
func normalizeRecord(record *Record) bool {
	if len(record.Markets) == 0 && (record.LegacyAccount != "" || record.LegacyJournal != "") {
		record.Markets = []RecordMarket{{Account: record.LegacyAccount, Journals: []string{record.LegacyJournal}}}
	}
	record.LegacyAccount, record.LegacyJournal = "", ""
	if len(record.Markets) == 0 || len(record.Markets) > maxDeployMarkets {
		return false
	}
	for _, market := range record.Markets {
		if !deployAccountPattern.MatchString(market.Account) || len(market.Journals) == 0 || len(market.Journals) > maxJournalCandidates ||
			(market.Label != "" && !deployAccountPattern.MatchString(market.Label)) {
			return false
		}
		for _, journal := range market.Journals {
			if !deployJournalPattern.MatchString(journal) {
				return false
			}
		}
	}
	return true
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

// maxJournalCandidates bounds the settlement currencies one account's journal name is tried under.
const maxJournalCandidates = 8

// deploySections validates the generated configuration of a run and returns its market sections: one per market,
// each with the paper account that trades it (the account whose `venue` is the market's trade venue; the only
// account when none names a venue) and the journal names that account's robot can use.
func deploySections(id string, port int, cfg []byte) ([]RecordMarket, error) {
	var spec struct {
		Name      string                           `yaml:"name"`
		Env       string                           `yaml:"env"`
		Currency  string                           `yaml:"base_currency"`
		Wallets   map[string]float64               `yaml:"wallet_amounts"`
		Markets   map[string]*config.MarketConfig  `yaml:"markets"`
		Accounts  map[string]*config.AccountConfig `yaml:"accounts"`
		Dashboard struct {
			Enable bool   `yaml:"enable"`
			BindIP string `yaml:"bind_ip"`
			Port   int    `yaml:"port"`
		} `yaml:"api_server"`
	}
	invalid := errors.New("invalid paper deployment configuration")
	if yaml.Unmarshal(cfg, &spec) != nil {
		return nil, invalid
	}
	refs := DeployMarkets(&config.Config{Markets: spec.Markets})
	if len(refs) == 0 || spec.Name != "deploy-"+id || spec.Env != "dry_run" || spec.Currency == "" || len(spec.Accounts) == 0 ||
		!spec.Dashboard.Enable || spec.Dashboard.BindIP != "127.0.0.1" || spec.Dashboard.Port != port {
		return nil, invalid
	}
	// the settlement currency of an account is the base currency or one of the funded currencies
	currencies := []string{spec.Currency}
	for _, currency := range slices.Sorted(maps.Keys(spec.Wallets)) {
		if !slices.Contains(currencies, currency) {
			currencies = append(currencies, currency)
		}
	}
	if len(currencies) > maxJournalCandidates {
		return nil, invalid
	}
	sections := make([]RecordMarket, 0, len(refs))
	for _, ref := range refs {
		venue := ref.Venue()
		var account string
		for _, name := range slices.Sorted(maps.Keys(spec.Accounts)) {
			declared := spec.Accounts[name]
			if declared != nil && declared.Venue == venue {
				account = name
				break
			}
		}
		if account == "" && len(spec.Accounts) == 1 {
			for name, declared := range spec.Accounts {
				if declared != nil && declared.Venue == "" {
					account = name
				}
			}
		}
		if !deployAccountPattern.MatchString(account) {
			return nil, invalid
		}
		journals := make([]string, 0, len(currencies))
		for _, currency := range currencies {
			identity, _ := json.Marshal([]string{spec.Name, spec.Env, venue + "/" + ref.Market.Type + "/dry_run", account, currency})
			journals = append(journals, fmt.Sprintf("%x.json", sha256.Sum256(identity)))
		}
		sections = append(sections, RecordMarket{Label: ref.Label, Venue: venue, Type: ref.Market.Type, Account: account, Journals: journals})
	}
	return sections, nil
}

// readDeployJournals reads the lifecycle journal of every market section of a run (nil where the robot wrote none).
func readDeployJournals(dir string, record Record) []*lifecycle.Snapshot {
	snapshots := make([]*lifecycle.Snapshot, len(record.Markets))
	for i, market := range record.Markets {
		for _, journal := range market.Journals {
			if snapshots[i] = readDeployJournal(dir, record, journal); snapshots[i] != nil {
				break
			}
		}
	}
	return snapshots
}

func readDeployJournal(dir string, record Record, journal string) *lifecycle.Snapshot {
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
	if !readDeployJSON(root, filepath.Join(journalDir, journal), &snapshot) ||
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

// deployCleanShutdowns reports whether every account of the run (one journal each) recorded a clean stop.
func deployCleanShutdowns(snapshots []*lifecycle.Snapshot) bool {
	for _, snapshot := range snapshots {
		if !deployCleanShutdown(snapshot) {
			return false
		}
	}
	return len(snapshots) > 0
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
