package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/banbox/banbot/execution/ledger"
)

// Committed quantity activity identifies its instrument through its source
// type. RealAccountFill has no virtual lot, but its immutable order does.
func FundingActivityInstrument(ctx context.Context, store *Store, event CommittedEvent) (ledger.Instrument, error) {
	var instrument ledger.Instrument
	switch event.Kind {
	case "ExchangeFill":
		var report ledger.FillReport
		if err := json.Unmarshal(event.Payload, &report); err != nil {
			return instrument, err
		}
		if report.OrderID == "" {
			return instrument, errors.New("execution: funding history fill lacks order identity")
		}
		order, err := store.Order(ctx, report.OrderID)
		if err != nil {
			return instrument, err
		}
		instrument = order.Intent.Instrument
	case "InternalFill":
		var match ledger.InternalMatch
		if err := json.Unmarshal(event.Payload, &match); err != nil {
			return instrument, err
		}
		instrument = match.Instrument
	case "TerminalSettlement":
		var terminal TerminalSettlement
		if err := json.Unmarshal(event.Payload, &terminal); err != nil {
			return instrument, err
		}
		instrument = terminal.Instrument
	case "OptionExpiry":
		var expiry OptionExpiry
		if err := json.Unmarshal(event.Payload, &expiry); err != nil {
			return instrument, err
		}
		instrument = expiry.Instrument
	case "ExternalAttribution":
		var attribution ExternalAttribution
		if err := json.Unmarshal(event.Payload, &attribution); err != nil {
			return instrument, err
		}
		instrument = attribution.Instrument
	case ExternalReductionKind:
		var reduction ExternalReduction
		if err := json.Unmarshal(event.Payload, &reduction); err != nil {
			return instrument, err
		}
		instrument = reduction.Instrument
	case string(ledger.ExternalCashChange), string(ledger.Liquidation):
		var external ExternalPositionEvent
		if err := json.Unmarshal(event.Payload, &external); err != nil {
			return instrument, err
		}
		instrument = external.Instrument
	default:
		return instrument, fmt.Errorf("execution: unsupported funding history activity %s", event.Kind)
	}
	if err := instrument.Validate(); err != nil {
		return instrument, err
	}
	return instrument, nil
}
