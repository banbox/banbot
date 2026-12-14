package preflight

import (
	"context"
	"errors"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// AccountCheckSchemaVersion is the schema_version of AccountsReport (`tool check-account --json`).
const AccountCheckSchemaVersion = 1

// Statuses of one checked account.
const (
	AccountPassed  = "passed"
	AccountFailed  = "failed"
	AccountSkipped = "skipped"
)

// Reasons of a skipped account.
const (
	// SkipNoCredentials: the account carries no production credentials (a paper account).
	SkipNoCredentials = "no_credentials"
	// SkipNoTradingVenue: no market with a broker is bound to the account, so there is no venue to check.
	SkipNoTradingVenue = "no_trading_venue"
	// SkipDryRunEnv: the checked environment is dry_run, whose accounts hold no credentials; pass env prod or test.
	SkipDryRunEnv = "dry_run_env"
)

// AccountResult is the check of one account. Texts are redacted: no credential value and no connection string.
type AccountResult struct {
	Account string `json:"account"`
	Venue   string `json:"venue,omitempty"`
	Status  string `json:"status"`
	// Reason says why an account was skipped.
	Reason          string   `json:"reason,omitempty"`
	PositionMode    string   `json:"position_mode,omitempty"`
	AccountMode     string   `json:"account_mode,omitempty"`
	MarginMode      string   `json:"margin_mode,omitempty"`
	TradeAllowed    *bool    `json:"trade_allowed,omitempty"`
	WithdrawAllowed *bool    `json:"withdraw_allowed,omitempty"`
	IPAny           *bool    `json:"ip_any,omitempty"`
	Summary         string   `json:"summary,omitempty"`
	Errors          []string `json:"errors"`
	Warnings        []string `json:"warnings"`
}

// AccountsReport is the data of `tool check-account --json`.
type AccountsReport struct {
	SchemaVersion int `json:"schema_version"`
	// Env is the environment whose credentials were checked: prod, test (against the testnet) or dry_run (nothing
	// to check).
	Env string `json:"env"`
	// OK is true when no checked account failed.
	OK      bool            `json:"ok"`
	Checked int             `json:"checked"`
	Failed  int             `json:"failed"`
	Skipped int             `json:"skipped"`
	Results []AccountResult `json:"accounts"`
}

// AccountsOptions tunes CheckAccounts.
type AccountsOptions struct {
	// Account restricts the check to one account; "" checks every tradable account.
	Account string
	// Env selects the credentials and the venue environment: "prod" or "test"; "" follows the configuration's env.
	// A dry_run environment holds no credentials, so every account is skipped (SkipDryRunEnv).
	Env string
	// NewVenue replaces the venue constructor (exgmarket.MarketOptions.New); nil = the banexg registry.
	NewVenue func(name string, options map[string]interface{}) (banexg.Venue, *errs.Error)
}

// ErrUnknownAccount is returned for an AccountsOptions.Account the configuration does not declare as tradable.
var ErrUnknownAccount = errors.New("account is not a tradable account of the configuration")

// CheckAccounts runs CheckAccount, with the arguments the live start passes, for the tradable accounts of a
// normalized configuration against their venues with the credentials of opts.Env (default: the configuration's env; test checks the testnet). It is read-only: it opens the
// venue sessions of the configuration only (no database, no execution store, no account lease, no order, no
// cancel), so it can run beside a live bot of the same account. Every text of the report is scrubbed of the
// credentials of the configuration.
func CheckAccounts(ctx context.Context, cfg *config.Config, secrets []string, opts AccountsOptions) (*AccountsReport, error) {
	names := tradableAccounts(cfg)
	if opts.Account != "" {
		if !slices.Contains(names, opts.Account) {
			return nil, ErrUnknownAccount
		}
		names = []string{opts.Account}
	}
	env := opts.Env
	if env == "" {
		env = cfg.Env
	}
	if env != core.RunEnvProd && env != core.RunEnvTest {
		env = core.RunEnvDryRun
	}
	check := cfg.Clone()
	check.Env = env
	if env == core.RunEnvDryRun {
		report := &AccountsReport{SchemaVersion: AccountCheckSchemaVersion, Env: env, OK: true, Results: []AccountResult{}}
		for _, name := range names {
			report.Results = append(report.Results, AccountResult{Account: name, Status: AccountSkipped, Reason: SkipDryRunEnv, Errors: []string{}, Warnings: []string{}})
		}
		report.Skipped = len(names)
		return report, nil
	}
	markets, err := exgmarket.NewMarkets(check, exgmarket.MarketOptions{Env: env, RealAccounts: true, New: opts.NewVenue})
	if err != nil {
		return nil, err
	}
	defer markets.Close()
	for _, name := range names {
		if account := check.Accounts[name]; account != nil {
			secrets = append(secrets, account.Secret("", env).SecretValues()...)
		}
	}
	scrub := func(texts []string) []string {
		out := make([]string, 0, len(texts))
		for _, text := range texts {
			// venue errors carry their call stack (file paths of the machine): one line is the message
			text, _, _ = strings.Cut(text, "\n  at ")
			out = append(out, config.Scrub(text, secrets))
		}
		return out
	}
	report := &AccountsReport{SchemaVersion: AccountCheckSchemaVersion, Env: env, Results: []AccountResult{}}
	loaded := map[banexg.Venue]error{}
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		result := AccountResult{Account: name, Errors: []string{}, Warnings: []string{}}
		trading := markets.AccountMarkets(name)
		exchange, exgErr := markets.AccountExchange(name)
		switch {
		case len(trading) == 0 || exgErr != nil:
			result.Status, result.Reason = AccountSkipped, SkipNoTradingVenue
		case check.Accounts[name].Secret(trading[0].Trade.ID, env).Empty():
			result.Venue = trading[0].Trade.ID
			result.Status, result.Reason = AccountSkipped, SkipNoCredentials
		default:
			result.Venue = trading[0].Trade.ID
			checkOne(ctx, &result, exchange, name, check, markets, loaded)
			result.Errors, result.Warnings, result.Summary = scrub(result.Errors), scrub(result.Warnings), scrub([]string{result.Summary})[0]
		}
		switch result.Status {
		case AccountFailed:
			report.Failed++
		case AccountSkipped:
			report.Skipped++
		}
		report.Results = append(report.Results, result)
	}
	report.Checked = len(report.Results) - report.Skipped
	report.OK = report.Failed == 0
	return report, nil
}

// checkOne loads the market table of the account's venue once (a public read, as at a live start) and runs the
// account check.
func checkOne(ctx context.Context, result *AccountResult, exchange banexg.Venue, name string, cfg *config.Config, markets *exgmarket.Markets, loaded map[banexg.Venue]error) {
	loadErr, seen := loaded[exchange]
	if !seen {
		if _, err := exchange.LoadMarkets(false, map[string]any{banexg.ParamContext: ctx}); err != nil {
			loadErr = errors.New(err.Error())
		}
		loaded[exchange] = loadErr
	}
	if loadErr != nil {
		result.Status = AccountFailed
		result.Errors = append(result.Errors, "market table could not be loaded: "+loadErr.Error())
		return
	}
	report := CheckAccount(exchange, name, cfg.WalletAmounts, cfg.QuoteCurrencies(), AccountMarginAware(markets, name))
	result.PositionMode, result.AccountMode, result.MarginMode = report.PosMode, report.AccountMode, report.MarginMode
	result.TradeAllowed, result.WithdrawAllowed, result.IPAny = report.TradeAllowed, report.WithdrawAllowed, report.IPAny
	result.Summary = report.Summary
	result.Errors = append(result.Errors, report.Errors...)
	result.Warnings = append(result.Warnings, report.Warns...)
	result.Status = AccountPassed
	if len(report.Errors) > 0 {
		result.Status = AccountFailed
	}
}

// tradableAccounts lists, sorted, the accounts a live run trades (not NoTrade).
func tradableAccounts(cfg *config.Config) []string {
	var names []string
	for name, account := range cfg.Accounts {
		if account != nil && !account.NoTrade {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}
