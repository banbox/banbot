package account

import (
	"context"
	"errors"
	"fmt"

	"github.com/banbox/banexg/errs"
)

// HubFailure is ErrHubOperationFailed with the class of the error the Hub's owner operation saw: a banexg code,
// the only thing beside fixed flags that crosses the Hub boundary (error text may embed credentials).
// errors.Is finds ErrHubOperationFailed and errors.As the *errs.Error of the code.
type HubFailure struct{ Code int }

func (f HubFailure) Error() string {
	return fmt.Sprintf("%s (cause: %s)", ErrHubOperationFailed.Error(), (&errs.Error{Code: f.Code}).CodeName())
}

func (f HubFailure) Unwrap() []error {
	return []error{ErrHubOperationFailed, &errs.Error{Code: f.Code}}
}

// hubFailureCapital is the code of the Hub's refusal to open an account whose declared capital exceeds its cash
// (ErrCapitalExceedsBalance), outside the banexg and core code ranges.
const (
	hubFailureCapital       = 1 << 20
	hubFailureNotRegistered = 1<<20 + 1
)

// NewHubFailure is the failure of a Hub operation whose owner saw code; 0 is an unclassified failure.
func NewHubFailure(code int) error {
	if code == 0 {
		return ErrHubOperationFailed
	}
	if code == hubFailureNotRegistered {
		return fmt.Errorf("%w (cause: %w)", ErrHubOperationFailed, ErrHubAccountNotRegistered)
	}
	if code == hubFailureCapital {
		return fmt.Errorf("%w (cause: %w)", ErrHubOperationFailed, ErrCapitalExceedsBalance)
	}
	return HubFailure{Code: code}
}

// HubFailureCode is the class a Hub reports for err: the banexg code of a venue error, a network failure for the
// other transient ones, 0 when the error has no class that means the same outside the Hub.
func HubFailureCode(err error) int {
	if errors.Is(err, ErrHubAccountNotRegistered) {
		return hubFailureNotRegistered
	}
	if errors.Is(err, ErrCapitalExceedsBalance) {
		return hubFailureCapital
	}
	var typed *errs.Error
	if errors.As(err, &typed) && typed != nil {
		return typed.Code
	}
	if TransientAccountReadError(err) {
		return errs.CodeNetFail
	}
	return 0
}

// AuthError reports credentials the venue rejected: retrying cannot help.
func AuthError(err error) bool {
	var typed *errs.Error
	if !errors.As(err, &typed) || typed == nil {
		return false
	}
	switch typed.Code {
	case errs.CodeUnauthorized, errs.CodeForbidden, errs.CodeAccKeyError, errs.CodeCredsRequired, errs.CodeSignFail, errs.CodeAccountRestricted:
		return true
	}
	return false
}

// DegradedError reports a failure a robot rides out: a venue read that failed for a while, or any failed Hub
// operation except rejected credentials (the Hub's account owner fails closed on its own; a robot that stops
// leaves its positions unmanaged). The robot keeps running, refuses new entries and tries again.
func DegradedError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || AuthError(err) {
		return false
	}
	return errors.Is(err, ErrHubRequestFailed) || errors.Is(err, ErrHubOperationFailed) || TransientAccountReadError(err)
}

// UnmanagedPositionsError ends a run that still holds positions: nothing watches their software stops until it
// runs again.
type UnmanagedPositionsError struct {
	Positions int
	Err       error
}

func (e *UnmanagedPositionsError) Error() string {
	return fmt.Sprintf("%d open position(s) are UNMANAGED, their software stops are not watched: %v", e.Positions, e.Err)
}

func (e *UnmanagedPositionsError) Unwrap() error { return e.Err }
