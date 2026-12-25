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
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// NewLedgerReport is the data of `tool new-ledger --json`.
type NewLedgerReport struct {
	Name    string   `json:"name"`
	Archive string   `json:"archive,omitempty"`
	Moved   []string `json:"moved"` // paths relative to the data directory
	DryRun  bool     `json:"dry_run,omitempty"`
	// Unmanaged is what the archived ledgers still hold at the venue: nobody manages it after the move.
	Unmanaged []UnmanagedHolding `json:"unmanaged,omitempty"`
}

// UnmanagedHolding is an open lot ("position") or an order that may still be on the venue ("order").
type UnmanagedHolding struct {
	Kind       string `json:"kind"`
	Account    string `json:"account"`
	Instrument string `json:"instrument"`
	Strategy   string `json:"strategy,omitempty"`
	Side       string `json:"side"` // position: long, short; order: buy, sell
	Quantity   string `json:"quantity"`
	OrderID    string `json:"order_id,omitempty"`
	ExchangeID string `json:"exchange_id,omitempty"`
	State      string `json:"state,omitempty"`
}

func (h UnmanagedHolding) String() string {
	if h.Kind == "order" {
		return fmt.Sprintf("%s: %s order %s of %s %s (exchange id %s, %s)", h.Account, h.Side, h.OrderID, h.Quantity, h.Instrument, h.ExchangeID, h.State)
	}
	return fmt.Sprintf("%s: %s position of %s %s (strategy %s)", h.Account, h.Side, h.Quantity, h.Instrument, h.Strategy)
}

// ErrNewLedgerOpen means the ledgers hold open positions or working orders and force was not given.
var ErrNewLedgerOpen = errors.New("the ledger holds open positions or working orders that would become unmanaged")

// ErrNewLedgerRunning means a process still uses the robot's ledger or state.
var ErrNewLedgerRunning = errors.New("the robot is running: stop it first")

// StartNewLedger sets aside everything a robot named name keeps about its account under dataDir, so that its next
// start opens a new ledger: the account ledgers (execution/<hash>/ of accounts name and name_*), the robot's
// journals of those accounts (execution/robots/ts-*.json) and its order database (orders_<name>.db). A ledger alone
// cannot be replaced: the journal's cursor would outlive it. Nothing is deleted: the files move together into
// <dataDir>/execution-archive/<name>-<time>/. It refuses while a process holds any of their locks.
//
// A ledger with open lots or orders on the venue is refused with ErrNewLedgerOpen (the report lists them) unless
// force is set; a dry run lists them.
func StartNewLedger(ctx context.Context, dataDir, name string, dryRun, force bool) (*NewLedgerReport, error) {
	dataDir, files, locks, err := robotLedgers(dataDir, name)
	if err != nil {
		return nil, err
	}
	defer locks.release()
	report := &NewLedgerReport{Name: name, Moved: []string{}, DryRun: dryRun}
	for _, file := range files {
		if err := holdLedger(ctx, dataDir, name, file, locks, report); err != nil {
			return nil, err
		}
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
		if json.Unmarshal(body, &journal) != nil || !ownsAccount(name, journal.Account.Account) ||
			journal.Account.Account != name && fileExists(filepath.Join(dataDir, "orders_"+journal.Account.Account+".db")) {
			continue
		}
		if err := locks.hold(filepath.Dir(path), filepath.Base(path)); err != nil {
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
	if len(report.Unmanaged) > 0 && !force {
		report.Moved = []string{}
		return report, ErrNewLedgerOpen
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

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func holdings(account string, lots []ledger.VirtualLot, orders []ledger.StoredOrder) (out []UnmanagedHolding) {
	quantity := func(steps int64, instrument ledger.Instrument) string {
		return dnum.NewFromInt(ledger.AbsSteps(steps)).Mul(instrument.QuantityStep).Mul(instrument.ContractSize).String()
	}
	for _, lot := range lots {
		side := "long"
		if lot.SignedSteps < 0 {
			side = "short"
		}
		out = append(out, UnmanagedHolding{Kind: "position", Account: account, Instrument: lot.Instrument.ID, Strategy: string(lot.Strategy),
			Side: side, Quantity: quantity(lot.SignedSteps, lot.Instrument)})
	}
	for _, order := range orders {
		out = append(out, UnmanagedHolding{Kind: "order", Account: account, Instrument: order.Intent.Instrument.ID,
			Side: strings.ToLower(string(order.Intent.Side)), Quantity: quantity(order.Intent.Steps-order.FilledSteps, order.Intent.Instrument),
			OrderID: order.Intent.ID, ExchangeID: order.ExchangeID, State: string(order.State)})
	}
	return out
}

// robotLocks are the locks taken on a stopped robot's state; release gives them back.
type robotLocks struct{ releases []func() error }

func (l *robotLocks) release() {
	for _, release := range slices.Backward(l.releases) {
		_ = release()
	}
}

// hold takes the lock a running process would hold, at <path without .lock>.lock.
func (l *robotLocks) hold(dir, id string) error {
	release, err := store.AcquireStoreLease(id, dir)
	if errors.Is(err, store.ErrLeaseHeld) {
		return fmt.Errorf("%w (%s)", ErrNewLedgerRunning, filepath.Join(dir, id+".lock"))
	}
	if err != nil {
		return err
	}
	l.releases = append(l.releases, release)
	return nil
}

// robotLedgers checks a robot name and lists the ledgers under the data directory, whoever owns them; dir is the
// absolute data directory.
func robotLedgers(dataDir, name string) (dir string, files []string, locks *robotLocks, err error) {
	if name == "" || strings.ContainsAny(name, `/\`) {
		return "", nil, nil, errors.New("a robot name is required")
	}
	if dir, err = filepath.Abs(dataDir); err != nil {
		return "", nil, nil, err
	}
	if files, err = ledgerFiles(filepath.Join(dir, "execution")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", nil, nil, err
	}
	return dir, files, &robotLocks{}, nil
}

// ownsAccount reports an account of the robot name: its own or a sub-account of it.
func ownsAccount(name, account string) bool {
	return account == name || strings.HasPrefix(account, name+"_")
}

// holdLedger takes the locks of the ledger at file when it is the robot's, lists what it holds and plans its move.
func holdLedger(ctx context.Context, dataDir, name, file string, locks *robotLocks, report *NewLedgerReport) error {
	key, err := readLedgerKey(ctx, file)
	if err != nil {
		return fmt.Errorf("cannot tell whose ledger %s is: %w", file, err)
	}
	// another robot named <name>_x has its own order database
	if !ownsAccount(name, key.Account) || key.Account != name && fileExists(filepath.Join(dataDir, "orders_"+key.Account+".db")) {
		return nil
	}
	dir := filepath.Dir(file)
	held, err := filepath.Glob(filepath.Join(dir, "*.lock"))
	if err != nil {
		return err
	}
	for _, lock := range held {
		if err := locks.hold(dir, strings.TrimSuffix(filepath.Base(lock), ".lock")); err != nil {
			return err
		}
	}
	for _, leases := range []string{filepath.Join(dataDir, DefaultSenderLeaseDirName), filepath.Join(os.TempDir(), "banbot", "execution-owner")} {
		if _, err := os.Stat(leases); err != nil {
			continue
		}
		release, err := store.AcquireSenderLeases(key, []string{key.SettlementDomain}, leases)
		if errors.Is(err, store.ErrLeaseHeld) {
			return fmt.Errorf("%w (account lease of %s)", ErrNewLedgerRunning, key.Account)
		}
		if err != nil {
			return err
		}
		locks.releases = append(locks.releases, release)
	}
	report.Moved = append(report.Moved, dir)
	lots, orders, err := store.ReadHoldings(ctx, file)
	if err != nil {
		return fmt.Errorf("cannot tell what %s holds: %w", file, err)
	}
	report.Unmanaged = append(report.Unmanaged, holdings(key.Account, lots, orders)...)
	return nil
}
