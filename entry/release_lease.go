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
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/store"
)

// LeaseReleaseAudit is the file next to a ledger that records each release of its lease bindings.
const LeaseReleaseAudit = "lease-release.jsonl"

// ReleaseLeaseReport is the data of `tool release-lease --json`.
type ReleaseLeaseReport struct {
	Name     string          `json:"name"`
	DryRun   bool            `json:"dry_run,omitempty"`
	Released []ReleasedLease `json:"released"`
}

// ReleasedLease is a lease binding the tool removed (or, in a dry run, would remove).
type ReleasedLease struct {
	Account string `json:"account"`
	account.StoredLease
}

// ErrLeaseStillValid means a bound lease file still grants its placement: that bot counts as alive.
var ErrLeaseStillValid = errors.New("a bound placement lease is still valid: the bot it belongs to is alive; stop it (and whoever renews the lease) first")

// ReleaseLease removes the placement lease bindings from the account ledgers of the robot named name under dataDir,
// so that it can be run without the supervisor that bound them. It refuses while a process holds any lock of those
// ledgers (ErrNewLedgerRunning) or a bound lease is valid (ErrLeaseStillValid), changes nothing then, and appends
// one line per ledger to its lease-release.jsonl. Positions, orders and protections are left as they are.
func ReleaseLease(ctx context.Context, dataDir, name string, dryRun bool) (*ReleaseLeaseReport, error) {
	if name == "" || strings.ContainsAny(name, `/\`) {
		return nil, errors.New("a robot name is required")
	}
	dataDir, err := filepath.Abs(dataDir)
	if err != nil {
		return nil, err
	}
	var releases []func() error
	defer func() {
		for _, release := range slices.Backward(releases) {
			_ = release()
		}
	}()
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
	// every ledger of the robot is locked and read before any is changed
	private, err := os.MkdirTemp("", "banbot-release-lease-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(private)
	report := &ReleaseLeaseReport{Name: name, DryRun: dryRun, Released: []ReleasedLease{}}
	type target struct {
		file   string
		st     *store.Store
		leases []account.StoredLease
	}
	var targets []target
	for _, file := range files {
		key, err := readLedgerKey(ctx, file)
		if err != nil {
			return nil, fmt.Errorf("cannot tell whose ledger %s is: %w", file, err)
		}
		plan := &NewLedgerReport{}
		if err := holdLedger(ctx, dataDir, name, file, hold, &releases, plan); err != nil {
			return nil, err
		}
		if len(plan.Moved) == 0 {
			continue // another robot's
		}
		st, err := store.OpenStoreWithLeaseDir(file, key, private)
		if err != nil {
			return nil, err
		}
		releases = append(releases, st.Close)
		leases, err := account.StoredLeases(ctx, st)
		if err != nil {
			return nil, err
		}
		for _, lease := range leases {
			if lease.Valid {
				return nil, fmt.Errorf("%w (strategy %s, lease file %s)", ErrLeaseStillValid, lease.Strategy, lease.Path)
			}
			report.Released = append(report.Released, ReleasedLease{Account: key.Account, StoredLease: lease})
		}
		if len(leases) > 0 {
			targets = append(targets, target{file, st, leases})
		}
	}
	if dryRun {
		return report, nil
	}
	for _, t := range targets {
		line, err := json.Marshal(map[string]any{"at": time.UnixMilli(btime.UTCStamp()).UTC().Format(time.RFC3339), "name": name, "released": t.leases})
		if err != nil {
			return nil, err
		}
		// the audit is written first: a release without its record must not happen
		if err := appendLine(filepath.Join(filepath.Dir(t.file), LeaseReleaseAudit), line); err != nil {
			return nil, err
		}
		if err := account.ReleaseStoredLeases(ctx, t.st); err != nil {
			return nil, err
		}
	}
	return report, nil
}

func appendLine(path string, line []byte) error {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = file.Write(append(line, '\n'))
	return errors.Join(err, file.Sync(), file.Close())
}
