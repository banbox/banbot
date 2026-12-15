package entry

import (
	"context"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/entry/preflight"
	"github.com/banbox/banbot/execution/ledger"
)

// CheckAccounts is `tool check-account`: it loads the configuration the way a live start does (no time range
// needed), normalizes a copy, and runs preflight.CheckAccounts on it. It needs no database and takes no account
// lease, so it never disturbs a running bot.
func CheckAccounts(ctx context.Context, load *config.LoadOptions, opts preflight.AccountsOptions) (*preflight.AccountsReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	spec, err := config.LoadSpec(load, false)
	if err != nil {
		return nil, err
	}
	cfg := spec.View().Clone()
	if normErr := cfg.NormalizeRuntime(); normErr != nil {
		return nil, &config.IssueList{Issues: config.IssueOf(normErr, config.CodeConfigInvalid, spec.SecretValues())}
	}
	return preflight.CheckAccounts(ctx, cfg, spec.SecretValues(), withLedgerLookup(spec, opts))
}

// withLedgerLookup decides how the existence of an account's ledger is known: as the caller stated it
// (opts.LedgerExists, source "flag"), else by looking under the data directory of spec (source "datadir").
func withLedgerLookup(spec *config.Spec, opts preflight.AccountsOptions) preflight.AccountsOptions {
	if opts.LedgerExists == nil {
		opts.LedgerExists = func(account string) bool { return ledgerStoreExists(spec, account) }
		opts.LedgerSource = preflight.LedgerSourceDataDir
	} else if opts.LedgerSource == "" {
		opts.LedgerSource = preflight.LedgerSourceFlag
	}
	return opts
}

// ledgerStoreExists tells whether the execution ledger of an account exists under the data directory of spec: the
// store file a start of the account would open, found by os.Stat only (nothing is opened or locked). The path is the
// one the start uses: the account's Hub keeps it at <data dir>/execution/<hash of the account key>/ledger.db
// (hubAccountDirectory; the key is the venue session identity, the account and the settlement currency of the static
// derivation), an embedded account at its derived (or written) `store`.
func ledgerStoreExists(spec *config.Spec, account string) bool {
	path := ledgerStorePath(spec, account)
	if path == "" {
		return false
	}
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular()
}

func ledgerStorePath(spec *config.Spec, account string) string {
	u := spec.View()
	decl, _ := resolveTSExecution(spec, u, account)
	if decl == nil {
		return ""
	}
	if !timeSeriesUsesHub(spec, []string{account}) {
		return decl.Execution.StorePath
	}
	binding, issue := u.BindAccount(account)
	if issue != nil || decl.Settlement == "" {
		return ""
	}
	key := ledger.AccountKey{VenueSessionIdentity: venueSessionIdentity(binding.Venue, binding.Type, u.Env), Account: account, SettlementDomain: decl.Settlement}
	return filepath.Join(hubAccountDirectory(filepath.Join(spec.DataDir(), "execution"), key), "ledger.db")
}

// SwitchPositionMode is `tool position-mode`: it loads the configuration the way CheckAccounts does and switches
// the exchange account's position mode with preflight.SwitchAccountPositionMode, under the account lease a running
// bot of the account holds (preflight.ErrAccountBusy while one does).
func SwitchPositionMode(ctx context.Context, load *config.LoadOptions, account, mode string, opts preflight.AccountsOptions) ([]preflight.PositionModeSwitch, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	spec, err := config.LoadSpec(load, false)
	if err != nil {
		return nil, err
	}
	cfg := spec.View().Clone()
	if normErr := cfg.NormalizeRuntime(); normErr != nil {
		return nil, &config.IssueList{Issues: config.IssueOf(normErr, config.CodeConfigInvalid, spec.SecretValues())}
	}
	if opts.LeaseDir == "" {
		leaseDir, leaseErr := senderLeaseDir(spec, spec.DataDir())
		if leaseErr != nil {
			return nil, &config.IssueList{Issues: config.IssueOf(leaseErr, config.CodeConfigInvalid, spec.SecretValues())}
		}
		opts.LeaseDir = leaseDir
	}
	return preflight.SwitchAccountPositionMode(ctx, cfg, account, mode, opts)
}
