package preflight

// Sources of CapitalIssue.LedgerExists: how `tool check-account` decided it.
const (
	// LedgerSourceFlag: the caller said (`--ledger-exists=true|false`), for a check that runs on another machine than the bot.
	LedgerSourceFlag = "flag"
	// LedgerSourceDataDir: a stat of the derived ledger store under the data directory of the check.
	LedgerSourceDataDir = "datadir"
)

// CodeCapitalExceedsBalance is the code of a CapitalIssue. It is part of the `tool check-account` JSON
// (schema_version 3, additive).
const CodeCapitalExceedsBalance = "capital_exceeds_balance"

// CapitalIssue says that the capital the configuration declares for an account (wallet_amounts of its settlement
// currency, accounts.<name>.wallet_amounts first) is larger than the balance the venue reports. It is typed so that a
// UI and an agent can show a specific message instead of a generic failure.
//
// How it relates to the 1/3 floor: the floor (balance >= capital / 3, BelowFloor false) is the check of every start,
// because an account that has traded legitimately holds less than it was given. The capital itself is the check of the
// start that creates the ledger of the account (account.BootstrapDeclaredCapital, refused with
// account.ErrCapitalExceedsBalance): the ledger takes the real cash as the account's cash and the declared capital is
// the budget its limits and sizing derive from. `tool check-account` decides like the start does: it looks at the
// derived ledger store file of the account (AccountsOptions.LedgerExists; existence only, nothing is opened). Between
// the floor and the capital, with no ledger (LedgerExists false) the issue is an error (the first start would be
// refused); with a ledger (LedgerExists true) it is a warning and the type still passes (the engine would start).
// Below the floor (BelowFloor true) every start is refused and the floor error carries the text.
//
// LedgerExists says which case was assumed: the answer is only exact when the check runs with the data directory of
// the bot (the store path derives from it); a check on another host or data directory sees no ledger, so such a
// caller states it (`--ledger-exists`) and LedgerSource says which way was used.
type CapitalIssue struct {
	Code     string  `json:"code"`
	Message  string  `json:"message"`
	Currency string  `json:"currency"`
	Capital  float64 `json:"capital"`
	// Balance is the largest balance of the declared market types in Currency.
	Balance float64 `json:"balance"`
	// Floor is Capital / 3, the least balance of every start.
	Floor      float64 `json:"floor"`
	BelowFloor bool    `json:"below_floor"`
	// LedgerExists is whether the account's ledger store was found (see above); always false in a live start's own
	// check, where the creation of the ledger decides.
	LedgerExists bool `json:"ledger_exists"`
	// LedgerSource is how LedgerExists was decided: LedgerSourceFlag or LedgerSourceDataDir; absent in a live
	// start's own check.
	LedgerSource string `json:"ledger_source,omitempty"`
}
