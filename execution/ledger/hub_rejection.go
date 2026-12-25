package ledger

import (
	"errors"
)

// Rejection codes are the closed set of owner refusals a Hub reports to a robot
// as such. A code is a fixed string, never error text. The refusal is raised
// while a plan is prepared inside one local transaction, so the rejected
// command left no receipt, revision, plan or pending definition behind; the
// robot must not resend it unchanged, because the owner would refuse again.

const // RejectLimitOffTick: a contributor limit is not a multiple of the tick.
RejectLimitOffTick = "limit_off_tick"

const // RejectRiskLimit: the plan would exceed a strategy/account gross, NAV or
// margin budget. State dependent ("not now"), never a reason to stop.
RejectRiskLimit = "risk_limit"

const // RejectSpotShort: a short target on an instrument that cannot be shorted.
RejectSpotShort = "spot_short"

const // RejectSelfCross: opposing deltas of one strategy in one plan.
RejectSelfCross = "self_cross"

// RejectedError is a pre-commit refusal carrying a code from the closed set
// above. Its text is for the host-side log only and never crosses the RPC.
//
// Scope is the owner-side attribution of the refusal (which strategy, lot,
// instrument and intent kind raised it) when the raise site knows it. It lets
// the autonomous tick isolate one entry instead of freezing the account (see
// pending_isolation.go). It is never serialised: the RPC carries the code only.
type RejectedError struct {
	Code  string
	Err   error
	Scope RejectionScope
}

// rejectionScope is empty for refusals computed across all lots (account-level
// limits). Lot implies Strategy and Instrument; Kind is the intent kind that
// raised the refusal when known.
type RejectionScope struct {
	Strategy   StrategyID
	Lot        VirtualLotID
	Instrument string
	Kind       IntentKind
}

func (e *RejectedError) Error() string {
	if e.Err == nil {
		return "execution: command rejected: " + e.Code
	}
	return e.Err.Error()
}

func (e *RejectedError) Unwrap() error { return e.Err }

// Is makes two rejections with the same code equal, so a client can compare
// with errors.Is(err, &RejectedError{Code: RejectRiskLimit}).
func (e *RejectedError) Is(target error) bool {
	other, ok := target.(*RejectedError)
	return ok && other.Code == e.Code
}

func Rejected(code string, message string) error {
	return &RejectedError{Code: code, Err: errors.New(message)}
}

func RejectedAt(code string, message string, scope RejectionScope) error {
	return &RejectedError{Code: code, Err: errors.New(message), Scope: scope}
}

// venueMinimumError is ErrVenueMinimum with the instrument whose real leg was
// too small. errors.Is(err, ErrVenueMinimum) holds; the text is unchanged.
type VenueMinimumError struct {
	Instrument string
	// The leg that is too small; Reducing is the quantity of a reduce-only leg planned before an increasing one.
	Side       OrderSide
	Steps      int64
	ReduceOnly bool
	Reducing   int64
}

func (e *VenueMinimumError) Error() string { return ErrVenueMinimum.Error() }

func (e *VenueMinimumError) Is(target error) bool { return target == ErrVenueMinimum }
