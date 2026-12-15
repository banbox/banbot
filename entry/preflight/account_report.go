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
	"github.com/banbox/banbot/execution/venue"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// AccountCheckSchemaVersion is the schema_version of AccountsReport (`tool check-account --json`).
const AccountCheckSchemaVersion = 3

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
	Reason       string `json:"reason,omitempty"`
	PositionMode string `json:"position_mode,omitempty"`
	// ClockOffsetMS is the venue clock minus the host clock, measured around one request to the venue's time
	// endpoint; absent when the venue offers none. A difference beyond execution/venue.ClockToleranceMS is also a
	// warning: the venue's books would be judged against a wrong clock without the correction the engine applies.
	ClockOffsetMS *int64 `json:"clock_offset_ms,omitempty"`
	// PositionPolicy is accounts.<name>.position_mode (oneway, hedge or auto) the type was checked against;
	// PositionIssue is why the reported position mode fails it (also among Errors), absent when it passes or no
	// position mode applies to the session.
	PositionPolicy string             `json:"position_policy,omitempty"`
	PositionIssue  *PositionModeIssue `json:"position_issue,omitempty"`
	// CapitalIssue is present when the balance read on the declared market types is below the capital the
	// configuration declares for the account in its settlement currency (additive, schema_version stays 3).
	CapitalIssue    *CapitalIssue `json:"capital_issue,omitempty"`
	AccountMode     string        `json:"account_mode,omitempty"`
	MarginMode      string        `json:"margin_mode,omitempty"`
	TradeAllowed    *bool         `json:"trade_allowed,omitempty"`
	WithdrawAllowed *bool         `json:"withdraw_allowed,omitempty"`
	IPAny           *bool         `json:"ip_any,omitempty"`
	Summary         string        `json:"summary,omitempty"`
	Errors          []string      `json:"errors"`
	Warnings        []string      `json:"warnings"`
	// balances is the balance read on the type, for the floor over several types.
	balances *banexg.Balances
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
	// LeaseDir is the directory of the account leases a production runtime's fenced order sender holds. When set,
	// SwitchAccountPositionMode takes the lease of every session it switches first (ErrAccountBusy while a
	// running bot holds it); CheckAccounts only reads and ignores it. Empty = no lease is taken.
	LeaseDir string
	// LedgerExists tells whether the execution ledger of an account already exists, by looking at its derived store
	// file only (no open, no lock). It decides what a declared capital above the balance is (CapitalIssue): a
	// warning for an account whose ledger exists (a start does not bootstrap it again), an error for one without.
	// nil = unknown, taken as absent. entry.CheckAccounts fills it from the data directory of the configuration.
	LedgerExists func(account string) bool
	// LedgerSource says how LedgerExists decides (LedgerSourceFlag, LedgerSourceDataDir); reported as
	// CapitalIssue.LedgerSource. "" with a nil LedgerExists.
	LedgerSource string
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
	// the capital of an account in its settlement currency; read before the probes clear the market types
	wallets := make(map[string]map[string]float64, len(names))
	for _, name := range names {
		wallets[name] = check.AccountWallet(name)
	}
	for _, account := range check.Accounts {
		if account != nil {
			// the probes were chosen from the account's market type; every probe session carries its credentials
			account.MarketType = ""
		}
	}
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
			sessions := make([]typeSession, 0, len(plan.probes))
			for _, probe := range plan.probes {
				session := typeSession{labels: probe.labels}
				if probe.notOffered {
					session.notOffered = probe.label
				} else {
					session.exchange = markets.Get(probe.label).Trade.Exchange()
				}
				sessions = append(sessions, session)
			}
			result.MarketTypes = checkAccountTypes(ctx, "", plan.name, sessions, wallets[plan.name], check.QuoteCurrencies(), loaded, check.PositionModeOf(plan.name), true, opts.LedgerExists != nil && opts.LedgerExists(plan.name))
			for i := range result.MarketTypes {
				if issue := result.MarketTypes[i].CapitalIssue; issue != nil {
					issue.LedgerSource = opts.LedgerSource
				}
			}
			for i := range result.MarketTypes {
				one := &result.MarketTypes[i]
				one.Errors, one.Warnings, one.Summary = scrub(one.Errors), scrub(one.Warnings), scrub([]string{one.Summary})[0]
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

// typeSession is one venue session an account is checked on: one market type of its venue.
type typeSession struct {
	exchange banexg.Venue
	// marketType is the declared type of the session's markets, used when the session does not report its own.
	marketType string
	// labels are the markets of the account on the session; empty when the type was only selected by the caller.
	labels []string
	// notOffered names a market type the venue's adapter reads no account for: it is reported as skipped.
	notOffered string
}

// checkAccountTypes is THE account check: a live start (VerifyLiveAccounts) and `tool check-account`
// (CheckAccounts) both run it over the venue sessions of an account, one per market type, and get one result per
// type. Sessions of the same type fold into one result. Each session's market table is loaded once (a public
// read; cached when the session already holds it), then balance, permissions, position, account and margin mode
// are read with CheckAccount's rules. The texts are not scrubbed: the caller knows the secrets.
//
// The balance floor of wallet (`wallet_amounts`, one amount per coin for the whole account) applies to the
// declared market types (sessions with labels) only. With one declared type its wallet must hold a third of the
// amount. With several, the largest of their wallets must: a unified account reports the same balance on every
// type, so adding the wallets up would count it several times, and the amount is not split between wallets by
// the configuration. A floor that is missed fails every declared type.
//
// capitalFails says what a balance between the 1/3 floor and the declared capital is (see CapitalIssue): an error
// (`tool check-account` on an account without a ledger: the start would create it) or a warning (the ledger exists,
// or a live start, where the creation of the ledger decides with the typed account.ErrCapitalExceedsBalance).
func checkAccountTypes(ctx context.Context, lang, account string, sessions []typeSession, wallet map[string]float64, settleCoins []string, loaded map[banexg.Venue]error, positionPolicy string, capitalFails, ledgerExists bool) []MarketTypeResult {
	results := make([]MarketTypeResult, 0, len(sessions))
	types := make([]string, len(sessions))
	declared := map[string]bool{}
	for i, session := range sessions {
		if session.notOffered != "" {
			continue
		}
		if types[i] = sessionMarketType(session.exchange); types[i] == "" {
			types[i] = session.marketType
		}
		if len(session.labels) > 0 {
			declared[types[i]] = true
		}
	}
	for i, session := range sessions {
		one := MarketTypeResult{MarketType: types[i], Markets: append([]string{}, session.labels...), Errors: []string{}, Warnings: []string{}}
		if session.notOffered != "" {
			one.MarketType, one.Status, one.Reason = session.notOffered, AccountSkipped, SkipTypeNotOffered
			results = append(results, one)
			continue
		}
		if at := slices.IndexFunc(results, func(r MarketTypeResult) bool { return r.MarketType == one.MarketType && r.Status != AccountSkipped }); at >= 0 {
			// a market without a type and one that names the venue's default are the same account
			results[at].Markets = append(results[at].Markets, one.Markets...)
			continue
		}
		var expected map[string]float64
		if len(session.labels) > 0 && len(declared) == 1 {
			expected = wallet
		}
		checkOne(ctx, lang, &one, session.exchange, account, expected, settleCoins, loaded, positionPolicy)
		results = append(results, one)
	}
	if len(declared) > 1 {
		jointBalanceFloor(lang, results, wallet)
	}
	capitalIssues(lang, results, wallet, capitalFails && !ledgerExists, ledgerExists)
	return results
}

// capitalIssues compares the declared capital of the account (wallet, one amount in its settlement currency) with the
// largest balance of the declared market types, per coin, and attaches the typed CapitalIssue to every declared type
// that was not skipped when the balance is below the capital. Between the 1/3 floor and the capital the text joins
// Errors (capitalFails) or Warnings; below the floor the floor error is already there and is not repeated.
func capitalIssues(lang string, results []MarketTypeResult, wallet map[string]float64, capitalFails, ledgerExists bool) {
	coins := make([]string, 0, len(wallet))
	for coin, amount := range wallet {
		if amount > 0 {
			coins = append(coins, coin)
		}
	}
	sort.Strings(coins)
	for _, coin := range coins {
		best, read := 0.0, false
		for _, one := range results {
			if len(one.Markets) == 0 || one.balances == nil || one.Status == AccountSkipped {
				continue
			}
			if total := balanceTotal(one.balances, coin); !read || total > best {
				best = total
			}
			read = true
		}
		capital := wallet[coin]
		if !read || best >= capital {
			continue
		}
		issue := &CapitalIssue{Code: CodeCapitalExceedsBalance, Currency: coin, Capital: capital, Balance: best, Floor: capital / 3, BelowFloor: best < capital/3, LedgerExists: ledgerExists}
		issue.Message = fmt.Sprintf(accMsg(lang, "capital_exceeds_balance", "Declared capital exceeds the balance: %s wallet_amounts %.8g > balance %.8g (a start that creates the account's ledger is refused; a ledger that exists keeps running down to 1/3 of the capital)"),
			coin, capital, best)
		for i := range results {
			one := &results[i]
			if len(one.Markets) == 0 || one.Status == AccountSkipped || one.balances == nil {
				continue
			}
			if one.CapitalIssue == nil {
				one.CapitalIssue = issue
			}
			if issue.BelowFloor {
				continue
			}
			text := "[" + issue.Code + "] " + issue.Message
			if capitalFails {
				one.Errors = append(one.Errors, text)
				one.Status = AccountFailed
			} else {
				one.Warnings = append(one.Warnings, text)
			}
		}
	}
}

// jointBalanceFloor holds an account that trades several market types to wallet_amounts: per coin, the largest
// wallet of the declared types must reach a third of the amount. A type whose balance could not be read has
// already failed and takes no part.
func jointBalanceFloor(lang string, results []MarketTypeResult, wallet map[string]float64) {
	coins := make([]string, 0, len(wallet))
	for coin, amount := range wallet {
		if amount > 0 {
			coins = append(coins, coin)
		}
	}
	sort.Strings(coins)
	for _, coin := range coins {
		best, bestType, read := 0.0, "", false
		for _, one := range results {
			if len(one.Markets) == 0 || one.balances == nil {
				continue
			}
			if total := balanceTotal(one.balances, coin); !read || total > best {
				best, bestType = total, one.MarketType
			}
			read = true
		}
		if !read || best >= wallet[coin]/3 {
			continue
		}
		text := fmt.Sprintf(accMsg(lang, "balance_below_wallet_amounts_third_all", "Balance below 1/3 of wallet_amounts on every market type: %s largest %.8g (%s) < %.8g"),
			coin, best, bestType, wallet[coin]/3)
		for i := range results {
			if len(results[i].Markets) > 0 && results[i].Status != AccountSkipped {
				results[i].Errors = append(results[i].Errors, text)
				results[i].Status = AccountFailed
			}
		}
	}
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
			if plan.venue == "" || market.TradeVenue() != plan.venue || !check.Accounts[name].TradesSession(plan.venue, market.Type) {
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
// check on it. A table that cannot be loaded fails the type: the venue could not be asked.
func checkOne(ctx context.Context, lang string, result *MarketTypeResult, exchange banexg.Venue, name string, expected map[string]float64, settleCoins []string, loaded map[banexg.Venue]error, positionPolicy string) {
	if exchange == nil {
		result.Status = AccountFailed
		result.Errors = append(result.Errors, "exchange is not configured")
		return
	}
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
	res := runAccountCheck(lang, exchange, name, expected, settleCoins, marginAware, positionPolicy)
	report := accountReport(lang, name, res)
	result.balances = res.balances
	result.PositionMode, result.AccountMode, result.MarginMode = report.PosMode, report.AccountMode, report.MarginMode
	if res.posCheck.Applies {
		result.PositionPolicy, result.PositionIssue = report.PositionPolicy, report.PositionIssue
	}
	result.TradeAllowed, result.WithdrawAllowed, result.IPAny = report.TradeAllowed, report.WithdrawAllowed, report.IPAny
	result.Summary = report.Summary
	result.Errors = append(result.Errors, report.Errors...)
	result.Warnings = append(result.Warnings, report.Warns...)
	result.Status = AccountPassed
	if len(report.Errors) > 0 {
		result.Status = AccountFailed
	}
	if offset, ok := venue.MeasureClockOffset(ctx, exchange); ok {
		result.ClockOffsetMS = &offset
		if max(offset, -offset) > venue.ClockToleranceMS {
			result.Warnings = append(result.Warnings, fmt.Sprintf("the host clock differs from the venue clock by %d ms (tolerance %d ms): synchronise the host clock (NTP); quotes are corrected by the measured offset", offset, venue.ClockToleranceMS))
		}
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
