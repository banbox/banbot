// Package preflight holds the checks a live runtime passes before it starts trading: the account access, margin
// mode and balance verification of every real account.
package preflight

import (
	"fmt"
	"sort"
	"strings"

	"github.com/banbox/banbot/biz"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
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
	acctMode        string
	acctLv          string
	marginMode      string
	balanceSummary  string
	errors          []string
	warns           []string
}

const marginModeMixed = "mixed"

// VerifyLiveAccounts runs the same startup account checks but
// reports failures instead of setting NoTrade. The execution-backed order
// managers do not honour AccountConfig.NoTrade, so a failed check there must
// stop startup (fail closed) rather than be recorded in an ignored flag.
func VerifyLiveAccounts(deps *biz.RuntimeDeps) error {
	failed := checkLiveAccounts(deps)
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
	return fmt.Errorf("live account check failed: %s", strings.Join(parts, " | "))
}

// checkLiveAccounts returns the failing accounts with their
// error text.
func checkLiveAccounts(deps *biz.RuntimeDeps) map[string]string {
	failed := make(map[string]string)
	state := deps.Core
	if state == nil || !state.IsReal() || deps.Markets.Len() == 0 {
		return failed
	}
	logger := deps.Logger()
	cfg := deps.ConfigView()
	accounts := deps.AccountConfigs()
	var expected map[string]float64
	var settleCoins []string
	lang := ""
	if cfg != nil {
		expected = cfg.WalletAmounts
		settleCoins = cfg.QuoteCurrencies()
		lang = cfg.ShowLangCode
	}
	for account, accountCfg := range accounts {
		if accountCfg == nil || accountCfg.NoTrade {
			continue
		}
		// an account is checked on its own trading venue
		exchange, exgErr := deps.Markets.AccountExchange(account)
		if exgErr != nil {
			// no market with a broker is bound to the account: it cannot trade, there is nothing to check
			logger.Warn("live account check skipped", zap.String("account", account), zap.Error(exgErr))
			continue
		}
		res := runAccountCheck(lang, exchange, account, expected, settleCoins, AccountMarginAware(deps.Markets, account))
		summary := buildAccSummary(lang, account, res)
		logger.Info("live account check", zap.String("account", account), zap.String("summary", summary))
		if len(res.warns) > 0 {
			logger.Warn("live account check", zap.String("account", account), zap.String("warn", "WARN: "+strings.Join(res.warns, "; ")))
		}
		if len(res.errors) > 0 {
			errMsg := "ERROR: " + strings.Join(res.errors, "; ")
			logger.Error("account disabled", zap.String("account", account), zap.String("error", errMsg))
			if deps.Notifications != nil {
				notify.SendMap(deps.Context(), deps.Notifications, map[string]interface{}{
					"type":    rpc.MsgTypeException,
					"account": account,
					"status":  errMsg,
				})
			}
			failed[account] = strings.Join(res.errors, "; ")
		}
	}
	return failed
}

// AccountMarginAware reports whether one of the markets an account trades holds positions on margin (a contract
// or margin market), so its margin mode is worth reading from the positions.
func AccountMarginAware(markets *exgmarket.Markets, account string) bool {
	for _, market := range markets.List() {
		if market.TradedBy(account) && (banexg.IsContract(market.Type) || market.Type == banexg.MarketMargin) {
			return true
		}
	}
	return false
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
	// TradeAllowed, WithdrawAllowed and IPAny are the key permissions the venue reports.
	TradeAllowed    *bool
	WithdrawAllowed *bool
	IPAny           *bool
}

// CheckAccount runs the legacy startup checks (trade permission,
// withdraw/IP warnings, balance against expected wallet amounts, account
// access capability) for one account on an explicit exchange and reports the
// result without side effects such as notifications or NoTrade flags.
func CheckAccount(exchange banexg.Venue, account string, expected map[string]float64, settleCoins []string, marginAware bool) AccountCheckReport {
	// texts in the default language: the caller has no runtime configuration
	const lang = ""
	res := runAccountCheck(lang, exchange, account, expected, settleCoins, marginAware)
	known := func(known, value bool) *bool {
		if !known {
			return nil
		}
		return &value
	}
	return AccountCheckReport{Errors: res.errors, Warns: res.warns, PosMode: res.posMode, Summary: buildAccSummary(lang, account, res),
		AccountMode: res.acctMode, MarginMode: res.marginMode, TradeAllowed: known(res.tradeKnown, res.tradeAllowed),
		WithdrawAllowed: known(res.withdrawKnown, res.withdrawAllowed), IPAny: known(res.ipKnown, res.ipAny)}
}

func runAccountCheck(lang string, exchange banexg.Venue, account string, expected map[string]float64, settleCoins []string, marginAware bool) *accCheckResult {
	res := &accCheckResult{balanceSummary: balanceUnknownSummary(lang)}
	balances := fetchAccountBalance(lang, exchange, account, res)
	if balances != nil {
		balances.Init()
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
	if res.tradeKnown && !res.tradeAllowed {
		res.errors = append(res.errors, accMsg(lang, "no_trade_permission", "No trading permission"))
	}
	if res.withdrawKnown && res.withdrawAllowed {
		res.warns = append(res.warns, accMsg(lang, "withdraw_permission_enabled", "Withdrawals enabled"))
	}
	if res.ipKnown && res.ipAny {
		res.warns = append(res.warns, accMsg(lang, "ip_any_warning", "IP restriction: any"))
	}
	return res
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
