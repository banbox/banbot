package preflight

import (
	"context"
	"errors"
	"fmt"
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
const AccountCheckSchemaVersion = 2

// Statuses of one checked account or market type.
const (
	AccountPassed  = "passed"
	AccountFailed  = "failed"
	AccountSkipped = "skipped"
)

// Reasons of a skipped account or market type.
const (
	// SkipNoCredentials: the account carries no production credentials (a paper account).
	SkipNoCredentials = "no_credentials"
	// SkipNoTradingVenue: no market with a broker is bound to the account, so there is no venue to check.
	SkipNoTradingVenue = "no_trading_venue"
	// SkipDryRunEnv: the checked environment is dry_run, whose accounts hold no credentials; pass env prod or test.
	SkipDryRunEnv = "dry_run_env"
	// SkipTypeNotOffered: the requested market type is neither declared by the configuration nor one whose account
	// the venue's adapter reads (banexg Description.AccountMarkets), so there is nothing to probe.
	SkipTypeNotOffered = "market_type_not_offered"
)

// Market type selections of a check (AccountsReport.Selection).
const (
	// SelectDeclared: the market types of the markets the configuration binds to the account.
	SelectDeclared = "declared"
	// SelectAll: every market type whose account the venue's adapter reads. It is also the value of
	// AccountsOptions.MarketTypes that asks for it.
	SelectAll = "all"
	// SelectExplicit: the market types named by the caller.
	SelectExplicit = "explicit"
)

// MarketTypeResult is the check of one account on one market type of its venue. Texts are redacted: no credential
// value and no connection string.
type MarketTypeResult struct {
	// MarketType is the venue market type the session was set to (spot / margin / linear / inverse / option): a
	// market that declares none reports the venue's default.
	MarketType string `json:"market_type"`
	// Markets are the labels of the configured markets of the account with this type; empty when the type was only
	// selected by the caller.
	Markets []string `json:"markets"`
	Status  string   `json:"status"`
	// Reason says why the market type was skipped.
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

// AccountResult is the check of one account: one MarketTypeResult per selected market type of its venue.
type AccountResult struct {
	Account string `json:"account"`
	Venue   string `json:"venue,omitempty"`
	// Status is failed when a market type failed, else passed when one passed, else skipped.
	Status string `json:"status"`
	// Reason says why the whole account was skipped (no market type was probed).
	Reason      string             `json:"reason,omitempty"`
	MarketTypes []MarketTypeResult `json:"market_types"`
}

// AccountsReport is the data of `tool check-account --json`.
type AccountsReport struct {
	SchemaVersion int `json:"schema_version"`
	// Env is the environment whose credentials were checked: prod, test (against the testnet) or dry_run (nothing
	// to check).
	Env string `json:"env"`
	// Selection says which market types were checked: declared, all or explicit (the Select* constants).
	Selection string `json:"selection"`
	// OK is true when no market type of any account failed.
	OK bool `json:"ok"`
	// Checked, Failed and Skipped count accounts.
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
	// MarketTypes selects the venue market types every account is checked on, each reported on its own: empty =
	// the types of the markets the configuration binds to the account, {SelectAll} = every type whose account the
	// venue's adapter reads, else the named types (banexg market types).
	MarketTypes []string
	// NewVenue replaces the venue constructor (exgmarket.MarketOptions.New); nil = the banexg registry.
	NewVenue func(name string, options map[string]interface{}) (banexg.Venue, *errs.Error)
	// VenueTypes replaces the lookup of the market types whose account a venue's adapter reads; nil =
	// exgmarket.AccountMarketTypes (banexg).
	VenueTypes func(venue string) []string
}

// ErrUnknownAccount is returned for an AccountsOptions.Account the configuration does not declare as tradable.
var ErrUnknownAccount = errors.New("account is not a tradable account of the configuration")

// ErrUnknownMarketType is returned for an AccountsOptions.MarketTypes entry that is no banexg market type.
var ErrUnknownMarketType = errors.New("unknown market type")

// typeProbe is one (venue, market type) session an account is checked on.
type typeProbe struct {
	label      string   // label of the probe market in the check configuration
	labels     []string // configured markets of the account's venue with this type
	notOffered bool
}

// accountPlan is what is checked for one account.
type accountPlan struct {
	name, venue string
	probes      []*typeProbe
}

// CheckAccounts runs CheckAccount, with the arguments the live start passes, for the tradable accounts of a
// normalized configuration against their venues with the credentials of opts.Env (default: the configuration's
// env; test checks the testnet), once per selected market type of the account's venue (opts.MarketTypes), each on
// a venue session of that type as a live start opens it. It is read-only: it opens the trading venue sessions
// only (no database, no execution store, no account lease, no order, no cancel), so it can run beside a live bot
// of the same account. Every text of the report is scrubbed of the credentials of the configuration.
func CheckAccounts(ctx context.Context, cfg *config.Config, secrets []string, opts AccountsOptions) (*AccountsReport, error) {
	names := tradableAccounts(cfg)
	if opts.Account != "" {
		if !slices.Contains(names, opts.Account) {
			return nil, ErrUnknownAccount
		}
		names = []string{opts.Account}
	}
	selection, err := marketTypeSelection(opts.MarketTypes)
	if err != nil {
		return nil, err
	}
	env := opts.Env
	if env == "" {
		env = cfg.Env
	}
	if env != core.RunEnvProd && env != core.RunEnvTest {
		env = core.RunEnvDryRun
	}
	report := &AccountsReport{SchemaVersion: AccountCheckSchemaVersion, Env: env, Selection: selection, Results: []AccountResult{}}
	if env == core.RunEnvDryRun {
		for _, name := range names {
			report.Results = append(report.Results, AccountResult{Account: name, Status: AccountSkipped, Reason: SkipDryRunEnv, MarketTypes: []MarketTypeResult{}})
		}
		report.Skipped, report.OK = len(names), true
		return report, nil
	}
	check := cfg.Clone()
	check.Env = env
	plans := planAccountChecks(check, names, selection, opts)
	var markets *exgmarket.Markets
	if len(check.Markets) > 0 {
		var mErr *errs.Error
		// TradeOnly: the account lives on the broker; the data venues of the configuration are not opened
		if markets, mErr = exgmarket.NewMarkets(check, exgmarket.MarketOptions{Env: env, RealAccounts: true, TradeOnly: true, New: opts.NewVenue}); mErr != nil {
			return nil, mErr
		}
		defer markets.Close()
	}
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
	loaded := map[banexg.Venue]error{}
	for _, plan := range plans {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		result := AccountResult{Account: plan.name, Venue: plan.venue, MarketTypes: []MarketTypeResult{}}
		switch {
		case len(plan.probes) == 0:
			result.Venue = ""
			result.Status, result.Reason = AccountSkipped, SkipNoTradingVenue
		case check.Accounts[plan.name].Secret(plan.venue, env).Empty():
			result.Status, result.Reason = AccountSkipped, SkipNoCredentials
		default:
			// the balance floor of wallet_amounts is one amount for the account: it is checked where the configuration
			// trades the account on a single market type. With several declared types the funds may sit in any of
			// their wallets, so no single wallet is held to the floor.
			declared := map[string]bool{}
			for _, probe := range plan.probes {
				if len(probe.labels) > 0 && !probe.notOffered {
					declared[sessionMarketType(markets.Get(probe.label).Trade.Exchange())] = true
				}
			}
			for _, probe := range plan.probes {
				one := MarketTypeResult{Markets: append([]string{}, probe.labels...), Errors: []string{}, Warnings: []string{}}
				if probe.notOffered {
					one.MarketType, one.Status, one.Reason = probe.label, AccountSkipped, SkipTypeNotOffered
					result.MarketTypes = append(result.MarketTypes, one)
					continue
				}
				exchange := markets.Get(probe.label).Trade.Exchange()
				one.MarketType = sessionMarketType(exchange)
				if at := slices.IndexFunc(result.MarketTypes, func(r MarketTypeResult) bool { return r.MarketType == one.MarketType }); at >= 0 {
					// a market without a type and one that names the venue's default are the same account
					result.MarketTypes[at].Markets = append(result.MarketTypes[at].Markets, one.Markets...)
					continue
				}
				var expected map[string]float64
				if len(probe.labels) > 0 && len(declared) == 1 {
					expected = check.WalletAmounts
				} else if len(probe.labels) > 0 && len(check.WalletAmounts) > 0 {
					one.Warnings = append(one.Warnings, fmt.Sprintf("wallet_amounts floor not checked: the account trades %d market types and the amount is not split between their wallets", len(declared)))
				}
				checkOne(ctx, &one, exchange, plan.name, expected, check.QuoteCurrencies(), loaded)
				one.Errors, one.Warnings, one.Summary = scrub(one.Errors), scrub(one.Warnings), scrub([]string{one.Summary})[0]
				result.MarketTypes = append(result.MarketTypes, one)
			}
			result.Status = accountStatus(result.MarketTypes)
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

// marketTypeSelection validates the requested market types and names the selection.
func marketTypeSelection(types []string) (string, error) {
	if len(types) == 0 {
		return SelectDeclared, nil
	}
	if slices.Contains(types, SelectAll) {
		if len(types) > 1 {
			return "", fmt.Errorf("%w: %q stands alone", ErrUnknownMarketType, SelectAll)
		}
		return SelectAll, nil
	}
	for _, marketType := range types {
		if _, ok := banexg.AllMarketTypes[marketType]; !ok {
			return "", fmt.Errorf("%w: %q", ErrUnknownMarketType, marketType)
		}
	}
	return SelectExplicit, nil
}

// planAccountChecks decides the market types every account is probed on and replaces check.Markets by exactly
// the probe markets: per (venue, type) the first configured market of that venue and type, so the session is the
// one a live start opens, else a copy of the venue's first market set to the type.
func planAccountChecks(check *config.Config, names []string, selection string, opts AccountsOptions) []accountPlan {
	venueTypes := opts.VenueTypes
	if venueTypes == nil {
		venueTypes = exgmarket.AccountMarketTypes
	}
	labels := check.MarketLabels()
	probeMarkets := make(map[string]*config.MarketConfig)
	plans := make([]accountPlan, 0, len(names))
	for _, name := range names {
		plan := accountPlan{name: name}
		if account := check.Accounts[name]; account != nil {
			plan.venue = account.Venue
		}
		// declared: market type -> labels, in label order
		var declared []string
		byType := make(map[string][]string)
		for _, label := range labels {
			market := check.Markets[label]
			if plan.venue == "" || market.TradeVenue() != plan.venue {
				continue
			}
			if _, ok := byType[market.Type]; !ok {
				declared = append(declared, market.Type)
			}
			byType[market.Type] = append(byType[market.Type], label)
		}
		if len(declared) == 0 {
			plans = append(plans, plan)
			continue
		}
		offered := venueTypes(plan.venue)
		types := declared
		switch selection {
		case SelectExplicit:
			types = opts.MarketTypes
		case SelectAll:
			if len(offered) > 0 {
				types = offered
			}
		}
		for _, marketType := range types {
			probe := &typeProbe{label: plan.venue + "|" + marketType, labels: byType[marketType]}
			if len(probe.labels) == 0 && len(offered) > 0 && !slices.Contains(offered, marketType) {
				probe.label, probe.notOffered = marketType, true
			} else if probeMarkets[probe.label] == nil {
				template := byType[declared[0]][0]
				if len(probe.labels) > 0 {
					template = probe.labels[0]
				}
				market := check.Markets[template].Clone()
				if market.Profile == "" {
					market.Profile = template
				}
				if len(probe.labels) == 0 {
					// another type of the venue: the instrument filter of the template does not apply
					market.Type, market.Asset, market.Kind, market.Quote, market.Settle = marketType, nil, nil, nil, nil
				}
				probeMarkets[probe.label] = market
			}
			plan.probes = append(plan.probes, probe)
		}
		plans = append(plans, plan)
	}
	check.Markets = probeMarkets
	return plans
}

// sessionMarketType is the market type a venue session is set to.
func sessionMarketType(exchange banexg.Venue) (marketType string) {
	defer func() { _ = recover() }()
	if info := exchange.Info(); info != nil {
		marketType = info.MarketType
	}
	return marketType
}

// accountStatus folds the market types of an account: failed when one failed, else passed when one passed.
func accountStatus(results []MarketTypeResult) string {
	status := AccountSkipped
	for _, one := range results {
		switch one.Status {
		case AccountFailed:
			return AccountFailed
		case AccountPassed:
			status = AccountPassed
		}
	}
	return status
}

// checkOne loads the market table of the session once (a public read, as at a live start) and runs the account
// check on it.
func checkOne(ctx context.Context, result *MarketTypeResult, exchange banexg.Venue, name string, expected map[string]float64, settleCoins []string, loaded map[banexg.Venue]error) {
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
	marginAware := banexg.IsContract(result.MarketType) || result.MarketType == banexg.MarketMargin
	report := CheckAccount(exchange, name, expected, settleCoins, marginAware)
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
