package account

import (
	"errors"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/rule"
)

const // RejectAdmissionLimit: the account admission policy (max_open_orders or
// max_simul_open across all robots) refused a new time-series entry.
RejectAdmissionLimit = "admission_limit"

const // RejectAccountNotReady: a new entry arrived while the account is not
// reconciled (a venue read is failing or the account is frozen). State
// dependent ("not now"): the entry is dropped and the robot keeps running.
// Only a create is refused with this code; other commands stay hard errors.
RejectAccountNotReady = "account_not_ready"

const // RejectEntryBeforeUnfreeze: a time-series create built before the account's last risk freeze was lifted
// (during the freeze, or before it and not yet accepted) reached the owner after the lift. It is never sent.
// Ordered by the lift count (PendingCommand.RiskLifts), not by clocks; a create without a count is not refused
// with this code. A command already accepted earlier still replays idempotently.
RejectEntryBeforeUnfreeze = "entry_before_unfreeze"

const // RejectStaleEntry: a time-series create whose signal time (metadata
// CreatedMS) is older than max(2 x timeframe, 2 minutes) at the owner. A
// frozen command resent after a restart or a long outage would fill at a
// price the strategy never chose. A command already accepted earlier still
// replays idempotently; only a first admission is refused.
RejectStaleEntry = "stale_entry"

const // RejectEntriesClosed: the account entry gate is closed (operator, loss stop, maintenance margin or
// order-rate halt, see store/entry_gate.go). State dependent ("not now"): a new entry is dropped, exits and
// protection are never refused with it.
RejectEntriesClosed = "entries_closed"

// Reasons of an EvtOrderRejected for a change to an existing order that the robot gave up on: the order stands as
// the account holds it. They are decided by the robot and are not owner refusal codes.
const (
	RejectProtectionNotApplied = rule.CodeProtectionNotApplied // stop-loss, take-profit or trailing stop
	RejectOrderEditNotApplied  = rule.CodeOrderEditNotApplied  // entry or exit limit price
)

var HubRejectCodes = map[string]bool{RejectEntriesClosed: true, RejectOrderHalted: true, ledger.RejectLimitOffTick: true, ledger.RejectRiskLimit: true, ledger.RejectSpotShort: true, ledger.RejectSelfCross: true, RejectAdmissionLimit: true, RejectAccountNotReady: true, RejectStaleEntry: true, RejectEntryBeforeUnfreeze: true}

// orderRejectCodes is the closed set of order-entry rejection codes (*OrderRejection) a Hub reports as such:
// every rule reason (rule.Reason.String) and the ledger's own codes. Like hubRejectCodes they are fixed strings.
var OrderRejectCodes = func() map[string]bool {
	codes := map[string]bool{ledger.RejectInsufficientFunds: true, ledger.RejectSessionClosed: true, ledger.RejectUnknownInstrument: true, ledger.RejectPositionClosed: true, ledger.RejectExpired: true, ledger.RejectPriceOffTick: true,
		ledger.RejectNoMarginModel: true, ledger.RejectUnderlyingUnavailable: true}
	for reason := rule.Reason(1); reason.String() != "unknown"; reason++ {
		codes[reason.String()] = true
	}
	return codes
}()

// IsRejectionCode reports whether code is one a Hub reports for a refused command: an owner refusal
// (RejectedError) or an order-entry rejection by the instrument's rules or the ledger (OrderRejection).
func IsRejectionCode(code string) bool {
	return HubRejectCodes[code] || OrderRejectCodes[code] || venueRejectCodes[code]
}

// RejectionCode returns the code of a typed rejection anywhere in err's chain: an owner refusal, or an
// order-entry rejection (*OrderRejection: lot size, price limit, T+N lock, no short, session closed, funds...).
func RejectionCode(err error) (string, bool) {
	var rejection *ledger.RejectedError
	if errors.As(err, &rejection) && IsRejectionCode(rejection.Code) {
		return rejection.Code, true
	}
	var order *ledger.OrderRejection
	if errors.As(err, &order) && OrderRejectCodes[order.Code] {
		return order.Code, true
	}
	return "", false
}
