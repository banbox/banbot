// Package preflight holds the checks a live runtime passes before it starts trading: the account access, margin
// mode and balance verification of every real account.
package preflight

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/internal/startfail"
	"github.com/banbox/banbot/notify"
	rpc "github.com/banbox/banbot/notify/channel"
	"github.com/banbox/banexg"
	"go.uber.org/zap"
)

type accCheckResult struct {
	tradeAllowed    bool
	tradeKnown      bool
	withdrawAllowed bool
	withdrawKnown   bool
	ipAny           bool
	ipKnown         bool
	posMode         string
	posCheck        PositionModeCheck
	acctMode        string
	acctLv          string
	marginMode      string
	balanceSummary  string
	// balances is the balance the venue reported, nil when it could not be read.
	balances *banexg.Balances
	errors   []string
	warns    []string
}

const marginModeMixed = "mixed"

// VerifyLiveAccounts is the account check of a live start. It runs, for every account the runtime's markets bind
// to a broker, the check of `tool check-account` (checkAccountTypes) on every venue session the account trades:
// one per market type. It reports failures instead of setting NoTrade: the execution-backed order managers do
// not honour AccountConfig.NoTrade, so a failed check stops the start (fail closed).
//
// The rule is per account: one failing market type fails the whole account, so an account never trades the
// market that passed while the one that failed is ignored. A check that cannot be performed (the venue is
// unreachable or rejects the credentials, the market table cannot be loaded, the runtime state is missing) is a
// failure. Nothing is checked only where nothing can be traded: a run that is not real (dry_run) and an account
// no market with a broker is bound to.
func VerifyLiveAccounts(deps *biz.RuntimeDeps) error {
	failed, issues := checkLiveAccounts(deps)
	if len(failed) == 0 {
		return nil
	}
	accounts := make([]string, 0, len(failed))
	for account := range failed {
		accounts = append(accounts, account)
	}
	sort.Strings(accounts)
	parts := make([]string, 0, len(accounts))
	for _, account := range accounts {
		parts = append(parts, account+": "+failed[account])
	}
	return startfail.Refuse(fmt.Errorf("live account check failed: %s", strings.Join(parts, " | ")), checkReason(issues),
		map[string]any{"accounts": issues})
}

// AccountIssue is one failed market type of an account: the fields of an account_check_* start refusal.
type AccountIssue struct {
	Account    string `json:"account"`
	MarketType string `json:"market_type,omitempty"`
	// Code is a position_mode_* code, capital_below_floor, not_checked or check_failed.
	Code    string        `json:"code"`
	Message string        `json:"message"`
	Capital *CapitalIssue `json:"capital,omitempty"`
}

const (
	issueCapitalFloor = "capital_below_floor"
	issueNotChecked   = "not_checked"
	issueCheckFailed  = "check_failed"
)

// checkReason names the whole failure: the position mode, else the capital floor, else any other.
func checkReason(issues []AccountIssue) string {
	reason := "account_check_failed"
	for _, one := range issues {
		if strings.HasPrefix(one.Code, "position_mode_") {
			return "position_mode"
		}
		if one.Code == issueCapitalFloor {
			reason = "capital_floor"
		}
	}
	return reason
}

// liveRuntimeKey names a failure of the runtime itself in the result of checkLiveAccounts.
const liveRuntimeKey = "(runtime)"

// checkLiveAccounts returns the failing accounts with their error text and their issues, scrubbed of the
// accounts' credentials.
func checkLiveAccounts(deps *biz.RuntimeDeps) (map[string]string, []AccountIssue) {
	failed := make(map[string]string)
	var issues []AccountIssue
	if deps == nil || deps.Env == nil || deps.Core == nil {
		// without the runtime state nothing says whether the run is real: the check could not be performed
		failed[liveRuntimeKey] = "runtime state is not available: the accounts cannot be checked"
		return failed, []AccountIssue{{Account: liveRuntimeKey, Code: issueNotChecked, Message: failed[liveRuntimeKey]}}
	}
	if !deps.Core.IsReal() {
		// a simulated run sends nothing to a venue
		return failed, nil
	}
	logger := deps.Logger()
	cfg := deps.ConfigView()
	accounts := deps.AccountConfigs()
	var settleCoins []string
	lang := ""
	if cfg != nil {
		settleCoins = cfg.QuoteCurrencies()
		lang = cfg.ShowLangCode
	}
	// what decides is the market set: an account is checked when orders can reach a broker under its name,
	// whatever the account book says about it
	names := make([]string, 0, len(accounts))
	for account := range accounts {
		names = append(names, account)
	}
	var secrets []string
	for _, market := range deps.Markets.List() {
		if market.CanTrade() {
			names = append(names, market.Accounts...)
		}
	}
	sort.Strings(names)
	names = slices.Compact(names)
	for _, account := range names {
		if accountCfg := accounts[account]; accountCfg != nil {
			secrets = append(secrets, accountCfg.Secret("", core.RunEnvProd).SecretValues()...)
			secrets = append(secrets, accountCfg.Secret("", core.RunEnvTest).SecretValues()...)
		}
	}
	loaded := map[banexg.Venue]error{}
	for _, account := range names {
		sessions := liveSessions(deps.Markets, account)
		if len(sessions) == 0 {
			// no market with a broker is bound to the account: it cannot trade, there is nothing to check
			logger.Info("live account check: no trading venue, nothing to check", zap.String("account", account))
			continue
		}
		// the capital of THIS account in its own settlement currency (config.AccountWallet), never the whole map
		results := checkAccountTypes(deps.Context(), lang, account, sessions, cfg.AccountWallet(account), settleCoins, loaded, cfg.PositionModeOf(account), false, false)
		var errors []string
		for _, one := range results {
			logger.Info("live account check", zap.String("account", account), zap.String("market_type", one.MarketType),
				zap.Strings("markets", one.Markets), zap.String("summary", scrubText(one.Summary, secrets)))
			if len(one.Warnings) > 0 {
				logger.Warn("live account check", zap.String("account", account), zap.String("market_type", one.MarketType),
					zap.String("warn", "WARN: "+scrubText(strings.Join(one.Warnings, "; "), secrets)))
			}
			if one.Status == AccountPassed {
				continue
			}
			// every session of the list is one the account trades: one that was not checked blocks like one
			// that failed
			text := strings.Join(one.Errors, "; ")
			issue := AccountIssue{Account: account, MarketType: one.MarketType, Code: issueCheckFailed}
			switch {
			case text == "":
				text, issue.Code = "not checked ("+one.Reason+")", issueNotChecked
			case one.PositionIssue != nil:
				issue.Code = one.PositionIssue.Code
			case one.CapitalIssue != nil && one.CapitalIssue.BelowFloor:
				issue.Code, issue.Capital = issueCapitalFloor, one.CapitalIssue
			}
			issue.Message = scrubText(text, secrets)
			issues = append(issues, issue)
			errors = append(errors, scrubText(one.MarketType+": "+text, secrets))
		}
		if len(errors) > 0 {
			errMsg := "ERROR: " + strings.Join(errors, "; ")
			logger.Error("account disabled", zap.String("account", account), zap.String("error", errMsg))
			if deps.Notifications != nil {
				notify.SendMap(deps.Context(), deps.Notifications, map[string]interface{}{
					"type":    rpc.MsgTypeException,
					"account": account,
					"status":  errMsg,
				})
			}
			failed[account] = strings.Join(errors, "; ")
		}
	}
	return failed, issues
}

// liveSessions lists the venue sessions the runtime's markets bind an account to, in label order: one per
// market type of its broker.
func liveSessions(markets *exgmarket.Markets, account string) []typeSession {
	var sessions []typeSession
	var seen []*exgmarket.Venue
	for _, market := range markets.AccountMarkets(account) {
		if at := slices.Index(seen, market.Trade); at >= 0 {
			sessions[at].labels = append(sessions[at].labels, market.Label)
			continue
		}
		seen = append(seen, market.Trade)
		sessions = append(sessions, typeSession{exchange: market.Trade.Exchange(), marketType: market.Type, labels: []string{market.Label}})
	}
	return sessions
}

// scrubText is one line of a venue message without the credentials: venue errors carry their call stack (file
// paths of the machine) after the message.
func scrubText(text string, secrets []string) string {
	text, _, _ = strings.Cut(text, "\n  at ")
	return config.Scrub(text, secrets)
}

// AccountCheckReport is the outcome of the startup checks for one account.
// Texts never contain credentials.
//
// The venue-reported facts are nil / empty when the venue does not report them: a missing fact is unknown,
// never false.
type AccountCheckReport struct {
	Errors  []string
	Warns   []string
	PosMode string
	Summary string
	// AccountMode is the venue account mode (banexg.AcctMode*), empty when unknown.
	AccountMode string
	// MarginMode is banexg.MarginCross, banexg.MarginIsolated or "mixed", empty when unknown.
	MarginMode string
	// PositionPolicy is accounts.<name>.position_mode of the check (oneway, hedge or auto); PositionEffective the
	// mode the account trades in, "" when the policy does not accept the reported mode or no position mode applies.
	PositionPolicy    string
	PositionEffective string
	// PositionIssue is why the position mode fails the check (typed, also in Errors); nil when it passes.
	PositionIssue *PositionModeIssue
	// TradeAllowed, WithdrawAllowed and IPAny are the key permissions the venue reports.
	TradeAllowed    *bool
	WithdrawAllowed *bool
	IPAny           *bool
}

// CheckAccount runs the startup checks (trade permission, withdraw/IP warnings, balance against expected wallet
// amounts, account access capability) for one account on one venue session and reports the result without side
// effects such as notifications or NoTrade flags. positionPolicy is accounts.<name>.position_mode ("" = oneway):
// a position mode the policy does not accept is an error of the report.
func CheckAccount(exchange banexg.Venue, account string, expected map[string]float64, settleCoins []string, marginAware bool, positionPolicy string) AccountCheckReport {
	// texts in the default language: the caller has no runtime configuration
	const lang = ""
	return accountReport(lang, account, runAccountCheck(lang, exchange, account, expected, settleCoins, marginAware, positionPolicy))
}

func accountReport(lang, account string, res *accCheckResult) AccountCheckReport {
	known := func(known, value bool) *bool {
		if !known {
			return nil
		}
		return &value
	}
	return AccountCheckReport{Errors: res.errors, Warns: res.warns, PosMode: res.posMode, Summary: buildAccSummary(lang, account, res),
		AccountMode: res.acctMode, MarginMode: res.marginMode, PositionPolicy: res.posCheck.Policy, PositionEffective: res.posCheck.Effective,
		PositionIssue: res.posCheck.Issue, TradeAllowed: known(res.tradeKnown, res.tradeAllowed),
		WithdrawAllowed: known(res.withdrawKnown, res.withdrawAllowed), IPAny: known(res.ipKnown, res.ipAny)}
}

func runAccountCheck(lang string, exchange banexg.Venue, account string, expected map[string]float64, settleCoins []string, marginAware bool, positionPolicy string) *accCheckResult {
	res := &accCheckResult{balanceSummary: balanceUnknownSummary(lang)}
	balances := fetchAccountBalance(lang, exchange, account, res)
	if balances != nil {
		balances.Init()
		res.balances = balances
		res.balanceSummary, res.errors = buildBalanceSummary(lang, balances, expected)
	}
	access, err := exgvenue.FetchAccountAccess(exchange, map[string]interface{}{
		banexg.ParamAccount: account,
		banexg.ParamBalance: balances,
	})
	if err != nil {
		res.errors = append(res.errors, fmt.Sprintf(accMsg(lang, "account_access_fetch_failed", "Account access check failed: %v"), err))
	}
	applyAccountAccess(res, access)
	if res.marginMode == "" && marginAware {
		res.marginMode = fetchMarginModeFromPositions(exchange, account, settleCoins)
	}
	checkPositionMode(res, exchange, account, positionPolicy)
	if res.tradeKnown && !res.tradeAllowed {
		res.errors = append(res.errors, accMsg(lang, "no_trade_permission", "No trading permission"))
	}
	if err == nil && !res.tradeKnown {
		// Decision: an unknown trading permission does not stop a start. The venue reports no permission (or the
		// report is incomplete), and a key without it only makes orders fail, loudly and typed, at the venue; a
		// start that required the answer would block every venue that has no permission endpoint. It is a typed
		// warning, so check-account and the start log show it.
		res.warns = append(res.warns, accMsg(lang, "trade_permission_unknown", "[trade_permission_unknown] The venue did not report the trading permission of the key; orders are refused by the venue if it lacks it"))
	}
	if res.withdrawKnown && res.withdrawAllowed {
		res.warns = append(res.warns, accMsg(lang, "withdraw_permission_enabled", "Withdrawals enabled"))
	}
	if res.ipKnown && res.ipAny {
		res.warns = append(res.warns, accMsg(lang, "ip_any_warning", "IP restriction: any"))
	}
	return res
}

// checkPositionMode applies the account's position-mode policy to the position mode the venue reports (the
// access report, else the venue's own position-mode call): the single place every live path and `tool
// check-account` get their verdict from. Sessions without a position mode (spot, margin, options) are not
// checked.
func checkPositionMode(res *accCheckResult, exchange banexg.Venue, account, policy string) {
	if marketType := sessionMarketType(exchange); exchange == nil || marketType != "" && !contractSession(marketType) {
		res.posCheck = PositionModeCheck{Policy: normalizedPolicy(policy)}
		return
	}
	if res.posMode == "" {
		if mode, err := ReadPositionMode(context.Background(), exchange, account); err == nil {
			res.posMode = mode
		}
	}
	res.posCheck = EvaluatePositionMode(policy, res.posMode, exchange)
	if issue := res.posCheck.Issue; issue != nil {
		res.errors = append(res.errors, "["+issue.Code+"] "+issue.Message)
	}
}

func fetchAccountBalance(lang string, exchange banexg.Venue, account string, res *accCheckResult) *banexg.Balances {
	if exchange == nil {
		res.errors = append(res.errors, "exchange is not configured")
		return nil
	}
	fetcher, err := exgvenue.Require[banexg.BalanceFetcher](exchange)
	var balances *banexg.Balances
	if err == nil {
		balances, err = fetcher.FetchBalance(map[string]interface{}{
			banexg.ParamAccount: account,
		})
	}
	if err != nil {
		res.errors = append(res.errors, fmt.Sprintf(accMsg(lang, "balance_fetch_failed", "Balance fetch failed: %v"), err))
		return nil
	}
	return balances
}

func applyAccountAccess(res *accCheckResult, access *banexg.AccountAccess) {
	if res == nil || access == nil {
		return
	}
	if access.TradeKnown {
		res.tradeKnown = true
		res.tradeAllowed = access.TradeAllowed
	}
	if access.WithdrawKnown {
		res.withdrawKnown = true
		res.withdrawAllowed = access.WithdrawAllowed
	}
	if access.IPKnown {
		res.ipKnown = true
		res.ipAny = access.IPAny
	}
	if access.PosMode != "" {
		res.posMode = access.PosMode
	}
	if access.AcctMode != "" {
		res.acctMode = access.AcctMode
	}
	if access.AcctLv != "" {
		res.acctLv = access.AcctLv
	}
	if access.MarginMode != "" {
		res.marginMode = access.MarginMode
	}
}

func buildBalanceSummary(lang string, bal *banexg.Balances, expected map[string]float64) (string, []string) {
	balanceLabel := accMsg(lang, "balance_label", "Balance")
	unknown := accMsg(lang, "unknown", "unknown")
	if bal == nil {
		return fmt.Sprintf("%s: %s", balanceLabel, unknown), nil
	}
	errs := make([]string, 0)
	if len(expected) == 0 {
		return fmt.Sprintf("%s: %s", balanceLabel, topBalanceSummary(lang, bal, 3)), errs
	}
	coins := make([]string, 0, len(expected))
	for coin := range expected {
		coins = append(coins, coin)
	}
	sort.Strings(coins)
	parts := make([]string, 0, len(coins))
	for _, coin := range coins {
		exp := expected[coin]
		total := balanceTotal(bal, coin)
		if exp > 0 && total < exp/3 {
			errs = append(errs, fmt.Sprintf(
				accMsg(lang, "balance_below_wallet_amounts_third", "Balance below 1/3 of wallet_amounts: %s %.8g < %.8g"),
				coin, total, exp/3,
			))
		}
		if exp > 0 {
			parts = append(parts, fmt.Sprintf("%s %.8g/%.8g", coin, total, exp))
		} else {
			parts = append(parts, fmt.Sprintf("%s %.8g", coin, total))
		}
	}
	return fmt.Sprintf("%s: %s", balanceLabel, strings.Join(parts, ", ")), errs
}

func topBalanceSummary(lang string, bal *banexg.Balances, max int) string {
	if bal == nil || len(bal.Assets) == 0 {
		return accMsg(lang, "unknown", "unknown")
	}
	type pair struct {
		coin  string
		total float64
	}
	arr := make([]pair, 0, len(bal.Assets))
	for coin, asset := range bal.Assets {
		total := asset.Total
		if total == 0 {
			total = asset.Free + asset.Used
		}
		arr = append(arr, pair{coin: coin, total: total})
	}
	sort.Slice(arr, func(i, j int) bool { return arr[i].total > arr[j].total })
	if len(arr) > max {
		arr = arr[:max]
	}
	parts := make([]string, 0, len(arr))
	for _, item := range arr {
		parts = append(parts, fmt.Sprintf("%s %.8g", item.coin, item.total))
	}
	return strings.Join(parts, ", ")
}

func balanceTotal(bal *banexg.Balances, coin string) float64 {
	if bal == nil {
		return 0
	}
	if bal.Total != nil {
		if val, ok := bal.Total[coin]; ok {
			return val
		}
	}
	if bal.Assets != nil {
		if asset, ok := bal.Assets[coin]; ok {
			if asset.Total != 0 {
				return asset.Total
			}
			return asset.Free + asset.Used
		}
	}
	return 0
}

func buildAccSummary(lang, account string, res *accCheckResult) string {
	tradeYes := accMsg(lang, "yes", "Yes")
	tradeNo := accMsg(lang, "no", "No")
	ipRestricted := accMsg(lang, "ip_restricted", "Restricted")
	ipAny := accMsg(lang, "ip_any", "Any")
	tradeStr := boolSummary(lang, res.tradeAllowed, res.tradeKnown, tradeYes, tradeNo)
	withdrawStr := boolSummary(lang, res.withdrawAllowed, res.withdrawKnown, tradeYes, tradeNo)
	ipStr := boolSummary(lang, !res.ipAny, res.ipKnown, ipRestricted, ipAny)
	posMode := displayPosMode(lang, res.posMode)
	acctStr := displayAccountMode(lang, res.acctMode)
	if res.acctLv != "" {
		acctStr = fmt.Sprintf("%s(%s)", acctStr, res.acctLv)
	}
	marginMode := displayMarginMode(lang, res.marginMode)
	return fmt.Sprintf("%s %s:%s %s:%s %s:%s %s:%s %s:%s/%s:%s %s",
		account,
		accMsg(lang, "trade_label", "Trade"), tradeStr,
		accMsg(lang, "withdraw_label", "Withdraw"), withdrawStr,
		accMsg(lang, "ip_label", "IP"), ipStr,
		accMsg(lang, "position_mode_label", "Position"), posMode,
		accMsg(lang, "account_mode_label", "Account"), acctStr,
		accMsg(lang, "margin_mode_label", "Margin"), marginMode,
		res.balanceSummary,
	)
}

func boolSummary(lang string, val bool, known bool, yes string, no string) string {
	if !known {
		return accMsg(lang, "unknown", "unknown")
	}
	if val {
		return yes
	}
	return no
}

func fetchMarginModeFromPositions(exchange banexg.Venue, account string, settleCoins []string) string {
	if exchange == nil {
		return ""
	}
	fetcher, err := exgvenue.Require[banexg.PositionFetcher](exchange)
	if err != nil {
		return ""
	}
	posList, err := fetcher.FetchAccountPositions(nil, map[string]interface{}{
		banexg.ParamAccount:     account,
		banexg.ParamSettleCoins: settleCoins,
	})
	if err != nil {
		return ""
	}
	hasCross := false
	hasIsolated := false
	for _, pos := range posList {
		if pos == nil {
			continue
		}
		if pos.MarginMode == banexg.MarginIsolated || pos.Isolated {
			hasIsolated = true
		} else if pos.MarginMode == banexg.MarginCross || !pos.Isolated {
			hasCross = true
		}
	}
	if hasCross && hasIsolated {
		return marginModeMixed
	}
	if hasIsolated {
		return banexg.MarginIsolated
	}
	if hasCross {
		return banexg.MarginCross
	}
	return ""
}

// accMsg is the display text of an account-check label: the default text, else the code. No message catalog
// is loaded in this build.
func accMsg(_, code, defVal string) string {
	if defVal != "" {
		return defVal
	}
	return code
}

func balanceUnknownSummary(lang string) string {
	return fmt.Sprintf("%s: %s", accMsg(lang, "balance_label", "Balance"), accMsg(lang, "unknown", "unknown"))
}

func displayPosMode(lang, mode string) string {
	switch mode {
	case banexg.PosModeHedge:
		return accMsg(lang, "pos_mode_hedge", "Hedge")
	case banexg.PosModeOneWay:
		return accMsg(lang, "pos_mode_oneway", "One-way")
	case "":
		return accMsg(lang, "unknown", "unknown")
	default:
		return mode
	}
}

func displayAccountMode(lang, mode string) string {
	switch mode {
	case banexg.AcctModeSpot:
		return accMsg(lang, "acct_mode_spot", "Spot")
	case banexg.AcctModeSingleCurrencyMargin:
		return accMsg(lang, "acct_mode_single_currency_margin", "Single-currency margin")
	case banexg.AcctModeMultiCurrencyMargin:
		return accMsg(lang, "acct_mode_multi_currency_margin", "Multi-currency margin")
	case banexg.AcctModePortfolioMargin:
		return accMsg(lang, "acct_mode_portfolio_margin", "Portfolio margin")
	case "":
		return accMsg(lang, "unknown", "unknown")
	default:
		return mode
	}
}

func displayMarginMode(lang, mode string) string {
	switch mode {
	case banexg.MarginCross:
		return accMsg(lang, "margin_mode_cross", "Cross")
	case banexg.MarginIsolated:
		return accMsg(lang, "margin_mode_isolated", "Isolated")
	case marginModeMixed:
		return accMsg(lang, "margin_mode_mixed", "Mixed")
	case "":
		return accMsg(lang, "unknown", "unknown")
	default:
		return mode
	}
}
