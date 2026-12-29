package orders

import (
	"context"
	"errors"
	"fmt"

	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banexg/errs"
)

// TSJobIdentity names one strategy job of a TSOrderMgr: strategy, symbol and timeframe.
type TSJobIdentity struct{ Strategy, Symbol, TimeFrame string }

// tsEntryAdmission is the admission counter state of the bar round (max_open_orders / max_simul_open) that the
// manager journals with every accepted entry.
type tsEntryAdmission struct {
	BarMS         int64
	SimulOpen     int
	Strategies    map[string]int
	AccountLimits *tsEntryLimits
	PolicyLimits  map[string]tsEntryLimits
}

type tsEntryLimits struct {
	MaxOpen  int
	MaxSimul int
}

// tsAdmissionOrder is one known open lot of the admission scratch state.
type tsAdmissionOrder struct {
	ledger.PendingOrder
	StrategyName string
}

// tsAdmissionState is the scratch state admitTimeSeriesEntry reads and updates for one entry request: the lots
// the manager knows and the admission counters. The caller persists Admission only when the entry is sent.
type tsAdmissionState struct {
	Refused   string // why the last admission refused; scratch, never journaled
	Orders    map[string]*tsAdmissionOrder
	Admission tsEntryAdmission
}

// errTSEntryRejected marks an entry that was refused (admission, or the owner before committing anything): it
// is not an error of the strategy call, the order is simply not placed.
var errTSEntryRejected = errors.New("biz: time-series entry rejected by admission")

// tsRefusal is errTSEntryRejected carrying the reason code reported to whoever watches the entry.
type tsRefusal struct{ code string }

func tsRefused(code string) error {
	if code == "" {
		code = "admission_limit"
	}
	return &tsRefusal{code}
}

func (e *tsRefusal) Error() string { return errTSEntryRejected.Error() + ": " + e.code }
func (e *tsRefusal) Unwrap() error { return errTSEntryRejected }

func tsFeedKey(sid int32, tf string) string { return fmt.Sprintf("%d/%s", sid, tf) }

// hubConfigError is a request the robot's configuration or strategy code got wrong: retrying cannot help.
type hubConfigError string

func (e hubConfigError) Error() string { return string(e) }

// sealedError keeps errors.Is over the wrapped chain while hiding it from errors.As: errs.New would otherwise
// return the *errs.Error it finds inside and drop everything around it.
type sealedError struct{ err error }

func (e sealedError) Error() string        { return e.err.Error() }
func (e sealedError) Is(target error) bool { return errors.Is(e.err, target) }

// tsBridgeError types an error of the order manager for the runtime without replacing it: the code of a venue
// error is kept (HubFailure carries the one the Hub saw), a rejected request is a bad config, everything else is
// a runtime failure. A transient venue or network failure is never reported as a configuration error.
func tsBridgeError(err error) *errs.Error {
	if err == nil {
		return nil
	}
	if typed, ok := err.(*errs.Error); ok {
		return typed
	}
	code := core.ErrRunTime
	var typed *errs.Error
	var config hubConfigError
	switch {
	case errors.As(err, &typed) && typed != nil:
		code = typed.Code
	case errors.As(err, &config):
		code = core.ErrBadConfig
	case errors.Is(err, exacct.ErrHubRequestFailed), errors.Is(err, context.DeadlineExceeded):
		code = errs.CodeNetFail
	}
	return errs.New(code, sealedError{err})
}
