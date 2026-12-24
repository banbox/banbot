package entry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/execution/store"
)

// NewLedgerReport is the data of `tool new-ledger --json`.
type NewLedgerReport struct {
	Name    string   `json:"name"`
	Archive string   `json:"archive,omitempty"`
	Moved   []string `json:"moved"` // paths relative to the data directory
	DryRun  bool     `json:"dry_run,omitempty"`
}

// ErrNewLedgerRunning means a process still uses the robot's ledger or state.
var ErrNewLedgerRunning = errors.New("the robot is running: stop it first")

// StartNewLedger sets aside everything a robot named name keeps about its account under dataDir, so that its next
// start opens a new ledger: the account ledgers (execution/<hash>/ of accounts name and name_*), the robot's
// journals of those accounts (execution/robots/ts-*.json) and its order database (orders_<name>.db). A ledger alone
// cannot be replaced: the journal's cursor would outlive it. Nothing is deleted: the files move together into
// <dataDir>/execution-archive/<name>-<time>/. It refuses while a process holds any of their locks.
func StartNewLedger(ctx context.Context, dataDir, name string, dryRun bool) (*NewLedgerReport, error) {
	if name == "" || strings.ContainsAny(name, `/\`) {
		return nil, errors.New("a robot name is required")
	}
	dataDir, err := filepath.Abs(dataDir)
	if err != nil {
		return nil, err
	}
	owns := func(account string) bool { return account == name || strings.HasPrefix(account, name+"_") }
	report := &NewLedgerReport{Name: name, Moved: []string{}, DryRun: dryRun}
	var releases []func() error
	defer func() {
		for _, release := range slices.Backward(releases) {
			_ = release()
		}
	}()
	// hold takes the lock a running process would hold, at <path without .lock>.lock
	hold := func(dir, id string) error {
		release, err := store.AcquireStoreLease(id, dir)
		if errors.Is(err, store.ErrLeaseHeld) {
			return fmt.Errorf("%w (%s)", ErrNewLedgerRunning, filepath.Join(dir, id+".lock"))
		}
		if err != nil {
			return err
		}
		releases = append(releases, release)
		return nil
	}
	files, err := ledgerFiles(filepath.Join(dataDir, "execution"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	for _, file := range files {
		key, err := readLedgerKey(ctx, file)
		if err != nil {
			return nil, fmt.Errorf("cannot tell whose ledger %s is: %w", file, err)
		}
		if !owns(key.Account) {
			continue
		}
		dir := filepath.Dir(file)
		locks, err := filepath.Glob(filepath.Join(dir, "*.lock"))
		if err != nil {
			return nil, err
		}
		for _, lock := range locks {
			if err := hold(dir, strings.TrimSuffix(filepath.Base(lock), ".lock")); err != nil {
				return nil, err
			}
		}
		for _, leases := range []string{filepath.Join(dataDir, DefaultSenderLeaseDirName), filepath.Join(os.TempDir(), "banbot", "execution-owner")} {
			if _, err := os.Stat(leases); err != nil {
				continue
			}
			release, err := store.AcquireSenderLeases(key, []string{key.SettlementDomain}, leases)
			if errors.Is(err, store.ErrLeaseHeld) {
				return nil, fmt.Errorf("%w (account lease of %s)", ErrNewLedgerRunning, key.Account)
			}
			if err != nil {
				return nil, err
			}
			releases = append(releases, release)
		}
		report.Moved = append(report.Moved, dir)
	}
	journals, err := filepath.Glob(filepath.Join(dataDir, "execution", "robots", "*.json"))
	if err != nil {
		return nil, err
	}
	for _, path := range journals {
		var journal struct {
			Account struct{ Account string }
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		if json.Unmarshal(body, &journal) != nil || !owns(journal.Account.Account) {
			continue
		}
		if err := hold(filepath.Dir(path), filepath.Base(path)); err != nil {
			return nil, err
		}
		report.Moved = append(report.Moved, path)
	}
	for _, suffix := range []string{"", "-wal", "-shm"} {
		path := filepath.Join(dataDir, "orders_"+name+".db"+suffix)
		if _, err := os.Stat(path); err == nil {
			report.Moved = append(report.Moved, path)
		}
	}
	sources := report.Moved
	report.Moved = make([]string, len(sources))
	for n, path := range sources {
		if report.Moved[n], err = filepath.Rel(dataDir, path); err != nil {
			return nil, err
		}
	}
	if dryRun || len(sources) == 0 {
		return report, nil
	}
	root := filepath.Join(dataDir, "execution-archive")
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	if report.Archive, err = os.MkdirTemp(root, name+"-"+time.UnixMilli(btime.UTCStamp()).UTC().Format("20060102T150405")+"-"); err != nil {
		return nil, err
	}
	// all or nothing: a move that fails puts the earlier ones back
	for n, from := range sources {
		to := filepath.Join(report.Archive, report.Moved[n])
		err = os.MkdirAll(filepath.Dir(to), 0o700)
		if err == nil {
			err = os.Rename(from, to)
		}
		if err != nil {
			for back := n - 1; back >= 0; back-- {
				err = errors.Join(err, os.Rename(filepath.Join(report.Archive, report.Moved[back]), sources[back]))
			}
			return nil, fmt.Errorf("archive %s: %w", from, err)
		}
	}
	return report, nil
}
