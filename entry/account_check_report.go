package entry

import (
	"context"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/entry/preflight"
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
	return preflight.CheckAccounts(ctx, cfg, spec.SecretValues(), opts)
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
