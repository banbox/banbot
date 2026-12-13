package store

import (
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banexg/utils"
)

// TimeSeriesMetadata is presentation and selection state, committed with the
// account plan. Payload is opaque to execution; it cannot change lot ownership.
type TimeSeriesMetadata struct {
	OrderID           int64
	StrategyName      string
	Symbol            string
	TimeFrame         string
	EnterTag          string
	Short             bool
	CreatedMS         int64
	InitPrice         dnum.Dec
	ExitTag           string
	ExitQuantitySteps int64                    `json:",omitempty"`
	ExitConditions    *ledger.IntentConditions `json:",omitempty"`
	Payload           json.RawMessage
	// RoundMS is the label of the bar of TimeFrame the request was created in on
	// the instrument's session calendar: the admission round (max_simul_open).
	// Zero around the clock, where the owner derives it from CreatedMS.
	RoundMS int64 `json:",omitempty"`
}

func (m TimeSeriesMetadata) SameIdentity(other TimeSeriesMetadata) bool {
	return m.OrderID == other.OrderID && m.StrategyName == other.StrategyName && m.Symbol == other.Symbol && m.TimeFrame == other.TimeFrame && m.EnterTag == other.EnterTag && m.Short == other.Short && m.CreatedMS == other.CreatedMS && m.InitPrice.Equal(other.InitPrice)
}

func (m TimeSeriesMetadata) Validate() error {
	if m.OrderID <= 0 || !ledger.CanonicalID(m.StrategyName) || !ledger.CanonicalID(m.Symbol) || !ledger.CanonicalID(m.TimeFrame) || m.CreatedMS < 0 || m.InitPrice.IsNegative() || len(m.Payload) > 1<<20 || len(m.Payload) > 0 && !json.Valid(m.Payload) {
		return errors.New("execution: invalid time-series metadata")
	}
	if m.TimeFrame != "ws" {
		if seconds, err := utils.TFToSecSafe(m.TimeFrame); err != nil || seconds <= 0 {
			return errors.New("execution: invalid time-series timeframe")
		}
	}
	return nil
}
