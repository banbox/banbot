package ledger

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"

	"github.com/banbox/banbot/execution/dnum"
)


type TriggerReference string


const (
	MidpointTrigger  TriggerReference = "midpoint"
	LastTradeTrigger TriggerReference = "last"
	MarkPriceTrigger TriggerReference = "mark"
)


// ConditionalOrder is a dormant, reduce-only venue reservation. Its accounting
// intent is deliberately separate from the executable intents crossed locally.
type ConditionalOrder struct {
	Kind            ProtectionKind
	TriggerPrice    dnum.Dec
	Limit           dnum.Dec
	TrailingPercent dnum.Dec
	ActivationPrice dnum.Dec
	TrailingAnchor  dnum.Dec
	SourceHash      string
	Reference       TriggerReference
}


type ConditionalReservation struct {
	Intent    EligibleIntent
	Condition ConditionalOrder
}


// ConditionalCapabilities proves the complete lifecycle, not just creation.
// ReduceOnly includes atomic enforcement across simultaneously triggered siblings.
type ConditionalCapabilities struct {
	EvidenceID                string
	ContextBound              bool
	StableClientID            bool
	QueryClientID             bool
	CompleteSnapshots         bool
	CompleteCumulativeReports bool
	ReduceOnly                bool
	Limit                     bool
	SeedTrailingAnchor        bool
	Kinds                     map[ProtectionKind]bool
	References                []TriggerReference
}


type NativeConditionalAdapter interface {
	NativeConditionalCapabilities() ConditionalCapabilities
}


func (c ConditionalOrder) Validate() error {
	if !CanonicalID(c.SourceHash) || c.Limit.IsNegative() || c.TriggerPrice.IsNegative() || c.TrailingPercent.IsNegative() || c.ActivationPrice.IsNegative() || c.TrailingAnchor.IsNegative() {
		return errors.New("execution: invalid conditional descriptor")
	}
	if c.Reference != MidpointTrigger && c.Reference != LastTradeTrigger && c.Reference != MarkPriceTrigger {
		return errors.New("execution: unknown conditional trigger reference")
	}
	if c.Kind == TrailingProtection {
		if !c.TrailingPercent.IsPositive() || c.TrailingPercent.GreaterThanOrEqual(dnum.NewFromInt(100)) || !c.TriggerPrice.IsZero() || !c.Limit.IsZero() {
			return errors.New("execution: invalid native trailing descriptor")
		}
	} else if c.Kind != StopLossProtection && c.Kind != TakeProfitProtection || !c.TriggerPrice.IsPositive() || !c.TrailingPercent.IsZero() || !c.ActivationPrice.IsZero() || !c.TrailingAnchor.IsZero() {
		return errors.New("execution: invalid native fixed protection descriptor")
	}
	return nil
}


func (c ConditionalCapabilities) Supports(condition ConditionalOrder) error {
	if err := condition.Validate(); err != nil {
		return err
	}
	if condition.Kind == TrailingProtection {
		return errors.New("execution: native trailing state recovery unproven")
	}
	if !CanonicalID(c.EvidenceID) || !c.ContextBound || !c.StableClientID || !c.QueryClientID || !c.CompleteSnapshots || !c.CompleteCumulativeReports || !c.ReduceOnly || !c.Kinds[condition.Kind] {
		return errors.New("execution: native conditional recovery/capability unproven")
	}
	if condition.Limit.IsPositive() && !c.Limit {
		return errors.New("execution: native conditional limit capability unproven")
	}
	if condition.TrailingAnchor.IsPositive() && !c.SeedTrailingAnchor {
		return errors.New("execution: native trailing anchor recovery unproven")
	}
	for _, reference := range c.References {
		if reference == condition.Reference {
			return nil
		}
	}
	return errors.New("execution: native conditional trigger reference unproven")
}


func NativeConditionalSupport(adapter ExecutionAdapter, condition ConditionalOrder) error {
	capable, ok := adapter.(NativeConditionalAdapter)
	if !ok {
		return errors.New("execution: native conditional recovery/capability unproven")
	}
	return capable.NativeConditionalCapabilities().Supports(condition)
}


func (r ConditionalReservation) Validate() error {
	if err := r.Intent.Validate(); err != nil {
		return err
	}
	if err := r.Condition.Validate(); err != nil {
		return err
	}
	conditions, _ := Payload(r.Intent.Conditions)
	empty, _ := Payload(IntentConditions{})
	if r.Intent.Kind != ExitIntent || conditions != empty || r.Intent.VenueLimit != nil || r.Intent.Triggered || r.Intent.TrailingActive || !r.Intent.TrailingAnchor.IsZero() || r.Intent.FilledSteps != 0 || r.Intent.ReservedSteps != 0 || r.Intent.State != Eligible {
		return errors.New("execution: conditional accounting intent must be a fresh conditionless reduction")
	}
	return nil
}


// ConditionalSourceHash binds a reservation to its immutable request and fixed
// protection level, without coupling identity to mutable runtime/report state.
func ConditionalSourceHash(definition PendingDefinition, kind ProtectionKind) (string, error) {
	var spec *PositionProtection
	for n := range definition.Specs {
		if definition.Specs[n].Kind == kind {
			if spec != nil {
				return "", errors.New("execution: duplicate conditional protection source")
			}
			spec = &definition.Specs[n]
		}
	}
	if spec == nil {
		return "", errors.New("execution: conditional protection source missing")
	}
	body, err := Payload(struct {
		Strategy      StrategyID
		Lot           VirtualLotID
		Entry         VirtualIntentID
		Instrument    Instrument
		Spec          PositionProtection
		Level         dnum.Dec
		QuantitySteps int64
	}{definition.Order.Strategy, definition.Order.Lot, definition.Order.Entry.ID, definition.Instrument, *spec, definition.Order.ProtectionLevels[string(kind)], definition.Order.Protections[string(kind)].QuantitySteps})
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256([]byte(body))
	return hex.EncodeToString(hash[:]), nil
}


func ConditionalReservationFor(plan Plan, order OrderIntent) (*ConditionalReservation, error) {
	if order.Conditional == nil {
		for _, allocation := range order.Allocations {
			for _, reservation := range plan.ConditionalIntents {
				if allocation.IntentID == reservation.Intent.ID {
					return nil, errors.New("execution: dormant reservation cannot become an ordinary order")
				}
			}
		}
		return nil, nil
	}
	if !order.ReduceOnly || order.PostOnly || len(order.RequiresFilled) != 0 || len(order.Allocations) != 1 {
		return nil, errors.New("execution: conditional order requires one independent reduce-only allocation")
	}
	for _, price := range []dnum.Dec{order.Conditional.TriggerPrice, order.Conditional.Limit} {
		if price.IsPositive() {
			_, remainder := price.QuoRem(order.Instrument.PriceTick, 0)
			if !remainder.IsZero() {
				return nil, errors.New("execution: conditional price violates instrument tick")
			}
		}
	}
	allocation := order.Allocations[0]
	for n := range plan.ConditionalIntents {
		reservation := &plan.ConditionalIntents[n]
		if reservation.Intent.ID != allocation.IntentID {
			continue
		}
		expected, _ := Payload(reservation.Condition)
		actual, _ := Payload(*order.Conditional)
		intent := reservation.Intent
		if expected != actual || intent.Strategy != allocation.Strategy || intent.Lot != allocation.Lot || intent.Instrument != order.Instrument.ID || intent.Kind != ExitIntent || allocation.Kind != ExitIntent || intent.Side != order.Side || allocation.Side != order.Side || intent.QuantitySteps != order.Steps || allocation.Steps != order.Steps || !order.Limit.Equal(reservation.Condition.Limit) {
			return nil, errors.New("execution: conditional order differs from frozen reservation")
		}
		return reservation, nil
	}
	return nil, errors.New("execution: conditional order absent from frozen plan")
}
