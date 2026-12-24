package signal

import (
	"errors"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg/errs"
)

// The structured part of the journal events that say something did not happen: detail.code is stable, so that a
// host words the event without reading its message. A refusal by a limit also names it (detail.limit), its value
// (detail.limit_value) and what was asked or counted (detail.current).

// refusal is why an intent was not let through; the zero value refuses nothing.
type refusal struct {
	code, text, limit string
	max, current      any
}

func deny(code, text string) refusal { return refusal{code: code, text: text} }

func overLimit(code, text, limit string, max, current any) refusal {
	return refusal{code: code, text: text, limit: limit, max: max, current: current}
}

func (r refusal) fill(detail map[string]any) {
	detail["code"] = r.code
	if r.limit != "" {
		detail["limit"], detail["limit_value"], detail["current"] = r.limit, r.max, r.current
	}
}

// intentCode is the code of the error an intent sink answered with.
func intentCode(err error) string {
	var rejected *ledger.RejectedError
	if errors.As(err, &rejected) {
		return rejected.Code
	}
	var typed *errs.Error
	if errors.As(err, &typed) && typed != nil {
		switch typed.Code {
		case errs.CodeParamInvalid, errs.CodeParamRequired, errs.CodeInvalidRequest:
			return "invalid_request"
		case errs.CodeUnauthorized, errs.CodeForbidden, errs.CodeAccountRestricted, errs.CodeAccKeyError, errs.CodeCredsRequired:
			return "not_authorized"
		case errs.CodeInsufficientFunds, errs.CodeInsufficientMargin:
			return "insufficient_funds"
		case errs.CodeRateLimit, errs.CodeTemporarilyBanned:
			return "rate_limited"
		case errs.CodeNetFail, errs.CodeConnectFail, errs.CodeTimeout:
			return "network"
		case errs.CodeOrderRejected, errs.CodeRiskLimit, errs.CodeReduceOnlyRejected:
			return "order_rejected"
		}
	}
	return "intent_refused"
}

// causeCode names why a rule or script could not run.
func causeCode(err error) string {
	var se *script.ScriptError
	if errors.As(err, &se) && se.Kind != "" {
		return "script_" + se.Kind
	}
	return "script_failed"
}
