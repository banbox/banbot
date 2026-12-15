package preflight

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
// the budget its limits and sizing derive from. `tool check-account` cannot see the ledger (it opens no store), so it
// reports a balance between the floor and the capital as an error to be read as "the first start would be refused";
// an account whose ledger exists passes the start down to the floor. Below the floor (BelowFloor true) every start is
// refused and the floor error carries the text.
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
}
