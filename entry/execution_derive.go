package entry

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	faccount "github.com/banbox/banbot/factor/account"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// Rule codes of the execution declaration of a time-series live account (`tool validate-config --for live`). Each
// names one statically checkable condition; Issue.Field is the configuration path that has to change.
const (
	// CodeExecutionInvalid: the execution keys of the account do not decode or violate an order policy rule.
	CodeExecutionInvalid = "execution_invalid"
	// CodeExecutionInstrumentsEmpty: no instrument is declared and no pair names one.
	CodeExecutionInstrumentsEmpty = "execution_instruments_empty"
	// CodeExecutionInstrumentInvalid: an `execution.instruments` entry is malformed.
	CodeExecutionInstrumentInvalid = "execution_instrument_invalid"
	// CodeExecutionSettlementAmbiguous: the instruments settle in several currencies and none is base_currency.
	CodeExecutionSettlementAmbiguous = "execution_settlement_ambiguous"
	// CodeExecutionCapitalMissing: wallet_amounts has no positive amount in the settlement currency.
	CodeExecutionCapitalMissing = "execution_capital_missing"
	// CodeExecutionCapitalShared: two real accounts settle in one currency and both inherit the top-level wallet_amounts.
	CodeExecutionCapitalShared = "execution_capital_shared"
	// CodeExecutionLeverageInvalid: the declared leverage is not a whole number in [1, 125].
	CodeExecutionLeverageInvalid = "execution_leverage_invalid"
	// CodeExecutionLeverageUnsupported: an explicit leverage, margin_rate below 1 or gross limit above the capital on
	// an account that trades a fully paid market (spot), which cannot borrow.
	CodeExecutionLeverageUnsupported = "execution_leverage_unsupported"
	// CodeExecutionMarginRateInvalid: margin_rate is outside (0, 1] or below 1/leverage.
	CodeExecutionMarginRateInvalid = "execution_margin_rate_invalid"
	// CodeExecutionLimitInvalid: a risk cap (max_account_margin, max_virtual_gross, strategy_gross_limit) is not positive.
	CodeExecutionLimitInvalid = "execution_limit_invalid"
	// CodeExecutionFundingPolicy: funding_policy is not allowed in the run's environment.
	CodeExecutionFundingPolicy = "execution_funding_policy_invalid"
	// CodeExecutionKeyUnsupported: a key that only belongs to replays (`history`, `paper_fill_model`) is set.
	CodeExecutionKeyUnsupported = "execution_key_unsupported"
	// CodeExecutionStoreInvalid: the store or the sender lease directory cannot be created where it is declared.
	CodeExecutionStoreInvalid = "execution_store_invalid"
	// CodeExecutionStoreDuplicate: two accounts of the run would write one ledger.
	CodeExecutionStoreDuplicate = "execution_store_duplicate"
)

// Sources of an effective value (tsExecutionDecl.Sources).
const (
	// SourceConfig: the value is written in the configuration (execution or accounts.<name>).
	SourceConfig = "config"
	// SourceDerived: the engine derived the value from the ordinary bot configuration.
	SourceDerived = "derived"
	// SourceClamped: the value is written in the configuration but looser than a fully paid account can use, so the
	// effective one is the fully paid value (margin_rate 1, a limit at most the capital).
	SourceClamped = "clamped"
	// SourceNotApplicable: a declared value (the root `leverage`) is ignored because the account trades fully paid
	// instruments; the effective value is the fully paid one (leverage 1).
	SourceNotApplicable = "not_applicable"
)

// derivedSIDBase is the first placeholder key of an instrument that is named by a pair and has no declared SID. The
// keys are negative so that they never meet a catalog SID: they exist only inside the account declaration
// (runner.Config.Execution.Instruments and Snapshot.SIDMap), are never cached in a runtime catalog and never leave
// the process (the Hub registration carries symbols).
const derivedSIDBase int32 = -1

// derivedSID is the placeholder key of the i-th derived instrument (0-based).
func derivedSID(i int) int32 { return derivedSIDBase - int32(i) }

// isDerivedSID reports whether sid is a placeholder key (an instrument without a catalog SID).
func isDerivedSID(sid int32) bool { return sid < 0 }

// tsInstrument is one instrument of the effective declaration: an explicit `execution.instruments` entry (SID > 0)
// or a pair the engine names (SID < 0, Derived).
type tsInstrument struct {
	SID     int32
	ID      string
	Derived bool
}

// tsExecutionDecl is the effective execution declaration of ONE time-series account: what the engine registers
// and enforces, computed from the ordinary bot configuration and overridden by explicit `execution` /
// `accounts.<name>` keys. Live start and static inspection share it (resolveTSExecution), so they never disagree.
type tsExecutionDecl struct {
	Account string
	// Settlement is the one currency the account's capital, risk caps and cash are expressed in.
	Settlement string
	// Capital is wallet_amounts[Settlement].
	Capital float64
	// Leverage is the leverage the derived caps assume: the declared account/root leverage, else 1; always 1 for a
	// fully paid account.
	Leverage int
	// FullyPaid reports an account whose venue session is a spot market (paid in full, no borrowing): leverage does
	// not apply, so margin_rate is 1 and the gross limits equal the capital. Sources["leverage"] is then SourceNotApplicable when a leverage was declared.
	FullyPaid bool
	// Execution is the effective execution configuration (store, lease dir, margin rate, caps, instruments).
	Execution faccount.ExecutionConfig
	// FundingPolicy is the explicit funding_policy ("" = not written: resolved at start from the instruments, see
	// PredictedFunding for the static view).
	FundingPolicy string
	// Instruments lists the instruments in SID order (explicit first, then the derived ones by symbol).
	Instruments []tsInstrument
	// Sources maps every effective key (store, sender_lease_dir, margin_rate, max_account_margin, max_virtual_gross,
	// strategy_gross_limit, instruments, funding_policy) to SourceConfig or SourceDerived.
	Sources map[string]string
	// Pairs are the symbols that name derived instruments' scope: the pairs of the account's policies that belong to
	// the markets of its venue session (config.AccountPairs), sorted.
	Pairs []string
	// Markets are the labels of the markets of the account's venue session (config.BindAccount); nil when the
	// binding does not resolve (reported by the account binding check itself).
	Markets []string
	// CapitalOwn reports whether the capital is written under accounts.<name>.wallet_amounts.
	CapitalOwn bool
	// pairLabels maps a derived symbol to the markets of the session that can hold it.
	pairLabels map[string][]string
}

// resolveTSExecution computes the effective execution declaration of one time-series account. It is pure: no
// network, database, venue or file is touched. Every problem is reported as its own typed issue; the declaration is
// usable only when no issue has error severity.
func resolveTSExecution(spec *config.Spec, u *config.Config, account string) (*tsExecutionDecl, []config.Issue) {
	d := &tsExecutionDecl{Account: account, Sources: map[string]string{}, Leverage: 1}
	var issues []config.Issue
	add := func(code, field, format string, args ...any) {
		issues = append(issues, *config.NewIssue(code, field, format, args...))
	}
	fields := accountExecutionFields(u, account)
	// where an explicit key is written, for the issue's field path
	at := func(key string) string {
		if _, overridden := u.AccountExecution[account][key]; overridden {
			return "accounts." + account + "." + key
		}
		return "execution." + key
	}
	explicit := func(key string) bool { _, ok := fields[key]; return ok }
	source := func(key string) string {
		if explicit(key) {
			return SourceConfig
		}
		return SourceDerived
	}

	if err := applyAccountExecutionConfig(spec, account, &d.Execution); err != nil {
		add(CodeExecutionInvalid, "execution", "time-series execution: account %s: %s", account, err.Error())
		return d, issues
	}
	e := &d.Execution
	d.FundingPolicy, _ = fields["funding_policy"].(string)
	if e.HistoryPath != "" {
		add(CodeExecutionKeyUnsupported, at("history"), "time-series execution: account %s: history is a replay setting and not used by a live account", account)
	}
	if e.PaperFillModel != "" {
		add(CodeExecutionKeyUnsupported, at("paper_fill_model"), "time-series execution: account %s: paper_fill_model is a replay setting and not used by a live account", account)
	}

	if binding, issue := u.BindAccount(account); issue == nil {
		d.Markets = binding.Labels
	}
	d.resolveInstruments(u, account, at, add)
	d.resolveCapital(u, account, add)
	d.resolveRisk(u, account, at, explicit, add)
	d.resolvePaths(spec, u, account, at, explicit, add)
	d.resolveFunding(u, at, add)
	for _, key := range []string{"store", "sender_lease_dir", "margin_rate", "max_account_margin", "max_virtual_gross", "strategy_gross_limit"} {
		d.Sources[key] = source(key)
	}
	d.clampFullyPaid()
	return d, issues
}

// clampFullyPaid brings the effective values of a fully paid (spot) account to what it can use: margin_rate 1 and
// gross limits not above the capital. A value that came from the shared top-level `execution` (or the derivation)
// and is looser is clamped and its source says so (SourceClamped); a value the account wrote itself is an error
// already (CodeExecutionLeverageUnsupported) and is clamped the same way.
func (d *tsExecutionDecl) clampFullyPaid() {
	if !d.FullyPaid || d.Capital <= 0 {
		return
	}
	e := &d.Execution
	one, nav := dnum.NewFromInt(1), dnum.NewFromFloat(d.Capital)
	if e.MarginRate.LessThan(one) {
		e.MarginRate = one
		d.Sources["margin_rate"] = SourceClamped
	}
	for _, limit := range []struct {
		key   string
		field *dnum.Dec
	}{{"max_account_margin", &e.MaxAccountMargin}, {"max_virtual_gross", &e.MaxVirtualGross}, {"strategy_gross_limit", &e.StrategyGrossLimit}} {
		if limit.field.GreaterThan(nav) {
			*limit.field = nav
			d.Sources[limit.key] = SourceClamped
		}
	}
}

// resolveInstruments merges the explicit `execution.instruments` with the pairs: a pair no explicit entry names
// becomes a name-only declaration (units from the venue metadata at start, like `{id: <symbol>}`).
func (d *tsExecutionDecl) resolveInstruments(u *config.Config, account string, at func(string) string, add func(code, field, format string, args ...any)) {
	e := &d.Execution
	pairs := u.AccountPairs(account)
	d.Pairs = make([]string, len(pairs))
	d.pairLabels = make(map[string][]string, len(pairs))
	for i, pair := range pairs {
		d.Pairs[i] = pair.Symbol
		d.pairLabels[pair.Symbol] = pair.Labels
	}
	named := map[string]bool{}
	sids := make([]int32, 0, len(e.Instruments))
	for sid := range e.Instruments {
		sids = append(sids, sid)
	}
	slices.Sort(sids)
	explicitUnits := map[int32]ledger.Instrument{}
	_, perAccount := u.AccountExecution[account]["instruments"]
	for _, sid := range sids {
		unit := e.Instruments[sid]
		if sid <= 0 || unit.ID == "" {
			add(CodeExecutionInstrumentInvalid, at("instruments"), "time-series execution: account %s: execution.instruments needs a positive SID and an id for every entry", account)
			continue
		}
		if !derivedUnit(unit) {
			if err := unit.Validate(); err != nil {
				add(CodeExecutionInstrumentInvalid, fmt.Sprintf("%s.%d", at("instruments"), sid), "time-series execution: account %s: %s", account, err.Error())
				continue
			}
		}
		if !perAccount && !d.mayHold(u, unit.ID) {
			// the top-level execution.instruments is one list for every account: of it an account keeps the instruments
			// of its own venue session (write accounts.<name>.instruments to name its own without that test)
			continue
		}
		explicitUnits[sid] = unit
		named[unit.ID] = true
		d.Instruments = append(d.Instruments, tsInstrument{SID: sid, ID: unit.ID})
	}
	units := explicitUnits
	next := 0
	for _, pair := range d.Pairs {
		if named[pair] {
			continue
		}
		sid := derivedSID(next)
		next++
		units[sid] = ledger.Instrument{ID: pair}
		d.Instruments = append(d.Instruments, tsInstrument{SID: sid, ID: pair, Derived: true})
	}
	e.Instruments = units
	d.Sources["instruments"] = SourceDerived
	switch {
	case next == 0 && len(explicitUnits) > 0:
		d.Sources["instruments"] = SourceConfig
	case next > 0 && next < len(units):
		d.Sources["instruments"] = "config+derived"
	}
	if len(units) == 0 {
		hint := "write the pairs to trade under `pairs` or `run_policy[].pairs` (a universe or pairlists select instruments only in research and cannot be registered with a live account at start), or declare `execution.instruments`"
		add(CodeExecutionInstrumentsEmpty, "pairs", "time-series execution: account %s has no instrument: %s", account, hint)
	}
}

// mayHold reports whether a market of the account's venue session can list the symbol (an account whose binding does
// not resolve keeps every symbol; the binding check reports it).
func (d *tsExecutionDecl) mayHold(u *config.Config, symbol string) bool {
	if len(d.Markets) == 0 {
		return true
	}
	_, symbol = u.SplitPairName(symbol)
	return slices.ContainsFunc(d.Markets, func(label string) bool { return u.Markets[label].MayHold(label, symbol) })
}

// resolveCapital fixes the settlement currency and the capital in it. The currency comes from the account's own
// instruments: an explicit unit by its descriptor, a derived one by the settle/quote part of its name, and a name
// that shows none (a stock code, a short name) by the declaration of the markets of the account's venue session that
// can hold it (a single `settle` or `quote`); an account whose instruments name no currency settles in base_currency.
// The capital is the account's own wallet_amounts of that currency, else the top-level one (config.AccountCapital).
func (d *tsExecutionDecl) resolveCapital(u *config.Config, account string, add func(code, field, format string, args ...any)) {
	if len(d.Instruments) == 0 {
		return
	}
	currencies := map[string]bool{}
	for _, unit := range d.Instruments {
		declared := d.Execution.Instruments[unit.SID]
		if !derivedUnit(declared) {
			currencies[declared.SettlementCurrency] = true
			continue
		}
		if currency := config.StaticSettlement(unit.ID); currency != "" {
			currencies[currency] = true
			continue
		}
		if currency := u.PairSettlement(config.AccountPair{Symbol: unit.ID, Labels: d.pairLabels[unit.ID]}); currency != "" {
			currencies[currency] = true
		}
	}
	settle, err := config.SettlementOf(currencies, u.BaseCurrency)
	if err != nil {
		add(CodeExecutionSettlementAmbiguous, "base_currency", "time-series execution: account %s: %s", account, err.Error())
		return
	}
	d.Settlement = settle
	if u.BaseCurrency != "" && !strings.EqualFold(u.BaseCurrency, settle) && d.holdsInverse() {
		add(CodeExecutionSettlementAmbiguous, "base_currency", "%s", inverseBaseError(d.Account, settle, u.BaseCurrency).Error())
		return
	}
	nav, own := u.AccountCapital(account, settle)
	d.CapitalOwn = own
	if nav <= 0 || math.IsNaN(nav) || math.IsInf(nav, 0) {
		field := "wallet_amounts." + settle
		if own {
			field = "accounts." + account + ".wallet_amounts." + settle
		}
		add(CodeExecutionCapitalMissing, field, "time-series execution: explicit positive wallet_amounts capital is required (%s): account %s settles in %s", field, account, settle)
		return
	}
	d.Capital = nav
}

// derivativeSymbol reports whether a unified symbol names a contract (it has a settle part).
func derivativeSymbol(symbol string) bool {
	_, _, settle, _ := core.SplitSymbol(symbol)
	return settle != ""
}

// perpetualSymbol reports whether a unified symbol names a perpetual contract (a settle part and no expiry).
func perpetualSymbol(symbol string) bool {
	_, _, settle, ident := core.SplitSymbol(symbol)
	return settle != "" && ident == ""
}

// resolveRisk validates the explicit risk keys and derives the absent ones from the capital and the leverage:
//
//	leverage L           = declared accounts.<n>.leverage, else root leverage, else 1
//	margin_rate          = 1/L rounded up to 8 decimals (the venue's initial margin at L; 1 without leverage)
//	max_account_margin   = capital (the margin may use the whole account)
//	max_virtual_gross    = capital x L
//	strategy_gross_limit = capital x L (per strategy; the strategy's own capital share bounds its margin)
func (d *tsExecutionDecl) resolveRisk(u *config.Config, account string, at func(string) string, explicit func(string) bool, add func(code, field, format string, args ...any)) {
	e := &d.Execution
	declared, err := declaredAccountLeverage(u, account)
	if err != nil {
		field := "leverage"
		if acc := u.Accounts[account]; acc != nil && acc.Leverage > 0 {
			field = "accounts." + account + ".leverage"
		}
		add(CodeExecutionLeverageInvalid, field, "time-series execution: %s", err.Error())
		return
	}
	d.FullyPaid = d.fullyPaidAccount(u, account)
	d.Sources["leverage"] = SourceDerived
	switch {
	case d.FullyPaid:
		// a spot account cannot borrow: the root leverage does not apply to it, an account's own one above 1 is a contradiction
		if declared > 0 {
			d.Sources["leverage"] = SourceNotApplicable
		}
		if acc := u.Accounts[account]; acc != nil && acc.Leverage > 1 {
			add(CodeExecutionLeverageUnsupported, "accounts."+account+".leverage", "time-series execution: account %s trades fully paid instruments (spot): leverage %v is not available, remove it or use 1", account, acc.Leverage)
		}
		declared = 0
	case declared > 0:
		d.Leverage = declared
		d.Sources["leverage"] = SourceConfig
	}
	one := dnum.NewFromInt(1)
	if explicit("margin_rate") {
		switch {
		case d.FullyPaid && ownKey(at("margin_rate")) && e.MarginRate.IsPositive() && e.MarginRate.LessThan(one):
			add(CodeExecutionLeverageUnsupported, at("margin_rate"), "time-series execution: account %s trades fully paid instruments (spot): margin_rate must be 1, not %s", account, e.MarginRate.String())
		case !e.MarginRate.IsPositive() || e.MarginRate.GreaterThan(one):
			add(CodeExecutionMarginRateInvalid, at("margin_rate"), "time-series execution: account %s: margin_rate must be in (0, 1]", account)
		case declared > 0 && e.MarginRate.Mul(dnum.NewFromInt(int64(declared))).LessThan(one) && slices.ContainsFunc(d.Instruments, func(i tsInstrument) bool { return derivativeSymbol(i.ID) }):
			add(CodeExecutionMarginRateInvalid, at("margin_rate"), "time-series execution: account %s: leverage %d requires margin_rate >= 1/%d", account, declared, declared)
		}
	} else {
		e.MarginRate = one.DivRound(dnum.NewFromInt(int64(d.Leverage)), 16).RoundCeil(8)
	}
	if d.Capital <= 0 {
		// without a capital nothing can be derived; an explicit cap is still validated
		d.validateExplicitLimits(account, at, explicit, add)
		return
	}
	nav := dnum.NewFromFloat(d.Capital)
	gross := nav.Mul(dnum.NewFromInt(int64(d.Leverage)))
	for _, limit := range []struct {
		key   string
		field *dnum.Dec
		value dnum.Dec
	}{{"max_account_margin", &e.MaxAccountMargin, nav}, {"max_virtual_gross", &e.MaxVirtualGross, gross}, {"strategy_gross_limit", &e.StrategyGrossLimit, gross}} {
		if !explicit(limit.key) {
			*limit.field = limit.value
		}
	}
	d.validateExplicitLimits(account, at, explicit, add)
	if d.FullyPaid {
		for _, limit := range []struct {
			key   string
			value dnum.Dec
		}{{"max_virtual_gross", e.MaxVirtualGross}, {"strategy_gross_limit", e.StrategyGrossLimit}} {
			if explicit(limit.key) && ownKey(at(limit.key)) && limit.value.GreaterThan(nav) {
				add(CodeExecutionLeverageUnsupported, at(limit.key), "time-series execution: account %s trades fully paid instruments (spot): %s %s exceeds the capital %s (no leverage)", account, limit.key, limit.value.String(), nav.String())
			}
		}
	}
}

// ownKey reports whether a configuration path written for the account itself (accounts.<name>.*): the top-level
// `execution` keys are one shared declaration for every account, so a value there that suits the contract account
// is not a contradiction on a spot one.
func ownKey(field string) bool { return strings.HasPrefix(field, "accounts.") }

// fullyPaidAccount reports whether the account trades a fully paid market: its venue session is a spot market. A
// margin session borrows, a contract is margined, an option has its own premium and margin rules, and a session
// without a market type (stocks) may carry margin rules of its own: all keep the leverage.
func (d *tsExecutionDecl) fullyPaidAccount(u *config.Config, account string) bool {
	return spotSession(u, account)
}

// spotSession reports whether the venue session the account trades is a spot market.
func spotSession(u *config.Config, account string) bool {
	binding, issue := u.BindAccount(account)
	return issue == nil && binding.Type == banexg.MarketSpot
}

// validateExplicitLimits requires every explicitly written cap to be positive.
func (d *tsExecutionDecl) validateExplicitLimits(account string, at func(string) string, explicit func(string) bool, add func(code, field, format string, args ...any)) {
	e := &d.Execution
	for _, limit := range []struct {
		key   string
		value dnum.Dec
	}{{"max_account_margin", e.MaxAccountMargin}, {"max_virtual_gross", e.MaxVirtualGross}, {"strategy_gross_limit", e.StrategyGrossLimit}} {
		if explicit(limit.key) && !limit.value.IsPositive() {
			add(CodeExecutionLimitInvalid, at(limit.key), "time-series execution: account %s: %s must be positive", account, limit.key)
		}
	}
}

// resolvePaths fixes the ledger store and the sender lease directory. Absent keys default under the data
// directory, keyed by environment, venue session and account, so that two accounts, two venue sessions or two environments
// never share a ledger (the Hub keys its stores by the whole AccountKey instead):
//
//	store            <data dir>/execution/ledgers/<env>/<venue>-<market type>/<account>/ledger.db
//	sender_lease_dir <data dir>/execution/sender-leases   (leases are keyed by the account key inside it)
//
// The lease directory is the one the Hub uses by default, so an embedded owner and a Hub of one data directory
// contend for the same lease of an account.
func (d *tsExecutionDecl) resolvePaths(spec *config.Spec, u *config.Config, account string, at func(string) string, explicit func(string) bool, add func(code, field, format string, args ...any)) {
	e := &d.Execution
	root := filepath.Join(spec.DataDir(), "execution")
	if !filepath.IsAbs(root) {
		if abs, err := filepath.Abs(root); err == nil {
			root = abs
		}
	}
	if !explicit("store") {
		session := "default"
		if binding, issue := u.BindAccount(account); issue == nil {
			session = binding.Venue + "-" + cmpDefault(binding.Type)
		}
		e.StorePath = filepath.Join(root, "ledgers", u.Env, pathSegment(session), pathSegment(account), "ledger.db")
	}
	if !explicit("sender_lease_dir") {
		e.SenderLeaseDir = filepath.Join(root, DefaultSenderLeaseDirName)
	}
	for _, p := range []struct{ key, path string }{{"store", filepath.Dir(e.StorePath)}, {"sender_lease_dir", e.SenderLeaseDir}} {
		if blocker := unwritableAncestor(p.path); blocker != "" {
			add(CodeExecutionStoreInvalid, at(p.key), "time-series execution: account %s: %s cannot be created: %s is not a directory", account, p.key, blocker)
		}
	}
}

// DefaultSenderLeaseDirName is the directory (under <data dir>/execution) of the sender leases when
// execution.sender_lease_dir is not written; the Hub and an embedded account owner default to the same one.
const DefaultSenderLeaseDirName = "sender-leases"

var pathSafe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// pathSegment is a name as one directory segment: names made of letters, digits and `._-` as they are, anything
// else as a short hash (two different names never share a segment).
func pathSegment(name string) string {
	if pathSafe.MatchString(name) && name != "." && name != ".." {
		return name
	}
	sum := sha256.Sum256([]byte(name))
	return "x" + hex.EncodeToString(sum[:6])
}

// unwritableAncestor returns the nearest existing ancestor of path when it is not a directory (so path can never be
// created), else "". It only reads metadata.
func unwritableAncestor(path string) string {
	for current := filepath.Clean(path); ; {
		info, err := os.Stat(current)
		if err == nil {
			if info.IsDir() {
				return ""
			}
			return current
		}
		parent := filepath.Dir(current)
		if parent == current {
			return ""
		}
		current = parent
	}
}

// resolveFunding validates an explicit funding_policy against the environment. An absent policy is not an error and
// not derived here: it is settled at bind time from the instruments the venue lists (completeTimeSeriesAccount).
func (d *tsExecutionDecl) resolveFunding(u *config.Config, at func(string) string, add func(code, field, format string, args ...any)) {
	policy := d.FundingPolicy
	switch {
	case policy == "":
	case u.Env == core.RunEnvDryRun && !paperFundingPolicy(policy, false):
		add(CodeExecutionFundingPolicy, at("funding_policy"), "%s", errDryRunFundingPolicy)
	case core.RealEnv(u.Env) && policy == config.FundingExplicitZero && d.holdsFunding():
		add(CodeExecutionFundingPolicy, at("funding_policy"), "time-series execution: account %s holds perpetual contracts: funding_policy: required-stream is required (explicit-zero would drop the funding cash flows of a real account)", d.Account)
	case core.RealEnv(u.Env) && policy != "required-stream" && policy != config.FundingExplicitZero:
		add(CodeExecutionFundingPolicy, at("funding_policy"), "time-series execution: account %s: funding_policy %q is not allowed in env %s: use required-stream (explicit-zero only without perpetual contracts)", d.Account, policy, u.Env)
	}
}

// holdsFunding reports whether any instrument of the account is a perpetual contract, as far as the declaration
// tells: an explicit unit by its descriptor, a derived one by its unified symbol.
func (d *tsExecutionDecl) holdsFunding() bool {
	for _, unit := range d.Instruments {
		declared := d.Execution.Instruments[unit.SID]
		if derivedUnit(declared) && perpetualSymbol(unit.ID) || !derivedUnit(declared) && declared.HasPerpetualFunding() {
			return true
		}
	}
	return false
}

// holdsInverse reports a coin-margined contract as far as the declaration tells: an explicit unit by its
// descriptor, a derived one by its unified symbol (settled in the base coin). completeTimeSeriesAccount decides
// from the venue's instruments at bind time.
func (d *tsExecutionDecl) holdsInverse() bool {
	for _, unit := range d.Instruments {
		declared := d.Execution.Instruments[unit.SID]
		if !derivedUnit(declared) {
			if declared.IsInverse() {
				return true
			}
			continue
		}
		if base, quote, settle, _ := core.SplitSymbol(unit.ID); settle != "" && settle == base && quote != settle {
			return true
		}
	}
	return false
}

// PredictedFunding is the funding policy the account will run with, as far as the pairs tell: an explicit value;
// else for an account that holds perpetuals required-stream (prod, test) or venue-rate (dry_run); else
// explicit-zero. The authoritative decision is made at bind time from the venue's instruments
// (completeTimeSeriesAccount); this is its static preview.
func (d *tsExecutionDecl) PredictedFunding(env string) (policy, source string) {
	if d.FundingPolicy != "" {
		return d.FundingPolicy, SourceConfig
	}
	if d.holdsFunding() {
		if env == core.RunEnvDryRun {
			return config.FundingVenueRate, SourceDerived
		}
		return "required-stream", SourceDerived
	}
	return config.FundingExplicitZero, SourceDerived
}

// SIDMap is the SID -> symbol map of the declaration (explicit and derived placeholder keys).
func (d *tsExecutionDecl) SIDMap() map[int32]string {
	m := make(map[int32]string, len(d.Instruments))
	for _, unit := range d.Instruments {
		m[unit.SID] = unit.ID
	}
	return m
}

// issueError wraps the error-severity issues as one bad-config error (nil when there is none), the typed form a
// start refuses with.
func issueError(issues []config.Issue) error {
	var failed []config.Issue
	for _, issue := range issues {
		if issue.Severity == config.SeverityError {
			failed = append(failed, issue)
		}
	}
	if len(failed) == 0 {
		return nil
	}
	return errs.New(core.ErrBadConfig, &config.IssueList{Issues: failed})
}

// cmpDefault names the venue default market type ("") in a path.
func cmpDefault(marketType string) string {
	if marketType == "" {
		return "default"
	}
	return marketType
}
