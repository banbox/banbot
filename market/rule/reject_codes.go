package rule

// Rejection codes are the stable snake_case keys of a refused entry or exit: the `rejectCounts` of detail.json,
// Rejection.Reason of EvtOrderRejected and OrderRejection.Code of the ledger. This file is their single
// definition; the packages that raise a code (strat, execution/ledger, biz/rolls, biz/orders) alias these
// constants instead of repeating the string. The rule.Reason codes come from Reason.String.
const (
	CodeFXUnavailable            = "fx_unavailable"             // the base currency cannot be converted to the settlement currency
	CodeValueUnavailable         = "value_unavailable"          // the account cannot be valued (missing mark or rate)
	CodeInsufficientFunds        = "insufficient_funds"         // the account cannot pay for the order
	CodeInsufficientFundsPending = "insufficient_funds_pending" // the account cannot pay for the order on top of the entries still waiting for their fill (bt_reserve_pending_margin)
	CodeRoundsToZero             = "rounds_to_zero"             // the sized quantity is zero
	CodeSessionClosed            = "session_closed"             // the instrument's market is not in session
	CodeUnknownInstrument        = "unknown_instrument"         // the ledger does not know the instrument
	CodePositionClosed           = "position_closed"            // there is no position to reduce
	CodeExpired                  = "expired"                    // the contract expired
	CodePriceOffTick             = "price_off_tick"             // the limit price is not a multiple of the tick
	CodeNoMarginModel            = "no_margin_model"            // a short option order whose margin no source declares
	CodeUnderlyingUnavailable    = "underlying_unavailable"     // the underlying price the option margin needs is unknown
	CodeRollCloseFailed          = "roll_close_failed"          // the old leg of a live contract roll could not be closed
	CodeRollCloseDeferred        = "roll_close_deferred"        // the old leg of a back-test roll was closed at its last known price
	CodeProtectionNotApplied     = "protection_not_applied"     // a stop-loss, take-profit or trailing change that is not in force at the account
	CodeOrderEditNotApplied      = "order_edit_not_applied"     // an entry or exit limit change that is not in force at the account
	CodeBadTrigger               = "bad_trigger"                // the stop-loss/take-profit of an entry or exit is on the wrong side of the price
)

// RejectCode describes one code of RejectCodes.
type RejectCode struct {
	Code string
	// Layer is where the code is raised: "rule" (a Reason of the rule set), "sizing" (conversion and funding of
	// the order), "ledger" (account admission), "roll" (contract roll), "edit" (a change to an existing order) or
	// "strategy" (order parameters).
	Layer string
}

// RejectCodes is the closed list of the codes that can be a key of `rejectCounts`, in the order they are
// documented: the rule reasons, then the engine's own codes.
func RejectCodes() []RejectCode {
	out := make([]RejectCode, 0, int(reasonCount)+14)
	for r := Reason(1); r < reasonCount; r++ {
		out = append(out, RejectCode{r.String(), "rule"})
	}
	for _, c := range []RejectCode{
		{CodeRoundsToZero, "sizing"}, {CodeFXUnavailable, "sizing"}, {CodeValueUnavailable, "sizing"}, {CodeInsufficientFunds, "sizing"}, {CodeInsufficientFundsPending, "sizing"},
		{CodeSessionClosed, "ledger"}, {CodeUnknownInstrument, "ledger"}, {CodePositionClosed, "ledger"}, {CodeExpired, "ledger"},
		{CodePriceOffTick, "ledger"}, {CodeNoMarginModel, "ledger"}, {CodeUnderlyingUnavailable, "ledger"},
		{CodeRollCloseFailed, "roll"}, {CodeRollCloseDeferred, "roll"},
		{CodeProtectionNotApplied, "edit"}, {CodeOrderEditNotApplied, "edit"},
		{CodeBadTrigger, "strategy"},
	} {
		out = append(out, c)
	}
	return out
}
