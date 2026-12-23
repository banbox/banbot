package orders

import (
	"errors"
	"fmt"

	"github.com/banbox/banbot/core"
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

func tsBridgeError(err error) *errs.Error {
	if err == nil {
		return nil
	}
	return errs.New(core.ErrBadConfig, err)
}
