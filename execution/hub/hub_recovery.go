package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
)

type HubRecoveryStatus = account.HubRecoveryStatus

const (
	HubWaitingAuthentication = account.HubWaitingAuthentication
	HubAccountInitializing   = account.HubAccountInitializing
	HubAccountActive         = account.HubAccountActive
	HubAccountStopped        = account.HubAccountStopped
)

type hubRecoveryRegistry struct {
	path    string
	records map[ledger.AccountKey]HubRecoveryStatus
	// own, when not nil, names the only accounts whose manifest records are reported (ScopeRecovery).
	own map[string]bool
}

// NewHubWithRecovery remembers recovery obligations, not secrets. On restart
// each account is explicitly waiting for a robot (or a credential provider) to
// authenticate with Register. No private connection is opened from YAML.
func NewHubWithRecovery(factory HubAccountFactory, path string) (*Hub, error) {
	if !filepath.IsAbs(path) {
		return nil, errors.New("execution: recovery registry requires an absolute path")
	}
	parent, err := os.Stat(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	if !parent.IsDir() || parent.Mode().Perm()&0077 != 0 {
		return nil, errors.New("execution: recovery registry requires a private directory")
	}
	h, err := NewHub(factory)
	if err != nil {
		return nil, err
	}
	r := &hubRecoveryRegistry{path: path, records: map[ledger.AccountKey]HubRecoveryStatus{}}
	if info, statErr := os.Lstat(path); statErr == nil {
		if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
			_ = h.Close()
			return nil, errors.New("execution: recovery registry must be a private regular file")
		}
		records, readErr := readHubRecoveryFile(path)
		if readErr != nil {
			_ = h.Close()
			return nil, readErr
		}
		for _, record := range records {
			r.records[record.Account] = record
		}
	} else if !os.IsNotExist(statErr) {
		_ = h.Close()
		return nil, statErr
	}
	h.recovery = r
	return h, nil
}

// ScopeRecovery limits the manifest records RecoveryStatuses reports to the named accounts. A Hub hosted for one
// run calls it before serving: the manifest is shared by every run of the data directory, and the other records
// belong to those runs. They stay on disk; accounts registered with this Hub are always reported.
func (h *Hub) ScopeRecovery(accounts []string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.recovery == nil {
		return
	}
	h.recovery.own = make(map[string]bool, len(accounts))
	for _, account := range accounts {
		h.recovery.own[account] = true
	}
}

// readHubRecoveryFile decodes and validates the registry file: every record is waiting for authentication.
// ReadRecoveryRegistry reads the accounts a Hub of this data directory has registered; none when no file exists.
func ReadRecoveryRegistry(path string) ([]HubRecoveryStatus, error) {
	records, err := readHubRecoveryFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return records, err
}

func readHubRecoveryFile(path string) ([]HubRecoveryStatus, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var records []HubRecoveryStatus
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&records) != nil || records == nil || decoder.Decode(new(any)) != io.EOF {
		return nil, errors.New("execution: invalid recovery registry")
	}
	seen := make(map[ledger.AccountKey]bool, len(records))
	for i, record := range records {
		if record.Account.Validate() != nil || !ValidEnv(record.Env) || seen[record.Account] {
			return nil, errors.New("execution: invalid recovery account identity")
		}
		seen[record.Account] = true
		records[i].State = HubWaitingAuthentication
	}
	return records, nil
}

// rememberAccountLocked runs before account initialization while h.mu is held.
//
// The registry file is shared by every process of one data directory (several `bot trade` processes each host
// a Hub in it), so the update is a read-merge-write under an exclusive file lock: the records another process
// added since this one loaded the file are kept, never overwritten by this process's own view.
func (h *Hub) rememberAccountLocked(request HubAccountRegistration) error {
	r := h.recovery
	if r == nil {
		return nil
	}
	if prior, ok := r.records[request.Account]; ok {
		if prior.Env != request.Env {
			return errors.New("execution: recovery account environment cannot change")
		}
		// A preceding rename may have succeeded while its directory fsync
		// failed. Recheck durability before allowing a retry to start trading.
		return syncHubRecoveryDirectory(r.path)
	}
	unlock, err := lockHubRecoveryRegistry(r.path)
	if err != nil {
		return err
	}
	defer unlock()
	merged := make(map[ledger.AccountKey]HubRecoveryStatus, len(r.records)+1)
	for key, row := range r.records {
		merged[key] = row
	}
	if info, statErr := os.Lstat(r.path); statErr == nil {
		if !info.Mode().IsRegular() {
			return errors.New("execution: recovery registry must be a private regular file")
		}
		onDisk, readErr := readHubRecoveryFile(r.path)
		if readErr != nil {
			return readErr
		}
		for _, row := range onDisk {
			if row.Account == request.Account && row.Env != request.Env {
				return errors.New("execution: recovery account environment cannot change")
			}
			if _, held := merged[row.Account]; !held {
				merged[row.Account] = row
			}
		}
	} else if !os.IsNotExist(statErr) {
		return statErr
	}
	record := HubRecoveryStatus{Account: request.Account, Env: request.Env, State: HubWaitingAuthentication}
	merged[request.Account] = record
	rows := make([]HubRecoveryStatus, 0, len(merged))
	for _, row := range merged {
		rows = append(rows, row)
	}
	data, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(r.path), ".hub-recovery-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, writeErr := f.Write(data)
	if writeErr == nil {
		writeErr = f.Sync()
	}
	err = errors.Join(writeErr, f.Close())
	if err != nil {
		return err
	}
	if err := os.Rename(f.Name(), r.path); err != nil {
		return err
	}
	// Keep the in-memory obligation even if directory fsync fails after rename.
	for key, row := range merged {
		r.records[key] = row
	}
	return syncHubRecoveryDirectory(r.path)
}

// lockHubRecoveryRegistry takes the exclusive lock of the registry (a sibling `.lock` file, created private),
// waiting for another process that is updating it. The returned function releases it.
func lockHubRecoveryRegistry(path string) (func(), error) {
	file, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := lockHubRecoveryFile(file); err != nil {
		_ = file.Close()
		return nil, err
	}
	return func() {
		_ = unlockHubRecoveryFile(file)
		_ = file.Close()
	}, nil
}

func syncHubRecoveryDirectory(path string) error {
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}

func (h *Hub) RecoveryStatuses(ctx context.Context) ([]HubRecoveryStatus, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	rows := map[ledger.AccountKey]HubRecoveryStatus{}
	if h.recovery != nil {
		for key, row := range h.recovery.records {
			if h.recovery.own == nil || h.recovery.own[key.Account] {
				rows[key] = row
			}
		}
	}
	for key, entry := range h.accounts {
		row := rows[key]
		row.Account = key
		row.Env = entry.env
		row.State = HubAccountInitializing
		select {
		case <-entry.done:
			if entry.err == nil {
				row.State = HubAccountActive
			} else {
				row.State = HubWaitingAuthentication
			}
		default:
		}
		rows[key] = row
	}
	result := make([]HubRecoveryStatus, 0, len(rows))
	for _, row := range rows {
		if h.closed {
			row.State = HubAccountStopped
		}
		result = append(result, row)
	}
	sort.Slice(result, func(i, j int) bool {
		a, _ := json.Marshal(result[i].Account)
		b, _ := json.Marshal(result[j].Account)
		return string(a) < string(b)
	})
	return result, nil
}
