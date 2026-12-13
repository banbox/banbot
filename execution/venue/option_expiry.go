package venue

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// ApplyOptionExpiry validates before mutation and journals the venue settlement
// when durable paper mode is enabled.
func (a *PaperAdapter) ApplyOptionExpiry(ctx context.Context, event store.OptionExpiry) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := event.Validate(); err != nil {
		return false, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	var applied bool
	err := a.mutatePaperLocked(ctx, paperOperation{Kind: "option", Option: &event}, func(context.Context) error {
		if err := a.validateOptionExpiryLocked(event); err != nil {
			return err
		}
		applied = a.applyOptionExpiryLocked(event)
		return nil
	})
	return applied && err == nil, err
}

func (a *PaperAdapter) applyOptionExpiryLocked(event store.OptionExpiry) bool {
	id, body := event.Identity()
	if _, ok := a.optionExpiries[id]; ok {
		return false
	}
	if a.optionExpiries == nil {
		a.optionExpiries = map[string]string{}
	}
	p := a.positions[event.Instrument.ID]
	a.cash = a.cash.Add(event.Instrument.Notional(p.steps, event.Instrument.OptionPayoff(event.Fixing)))
	p.steps = 0
	p.costBasis = dnum.Zero
	p.instrument = event.Instrument
	a.positions[event.Instrument.ID] = p
	a.optionExpiries[id] = body
	return true
}

// ApplyOptionExpiryWith validates the venue state before the durable commit without changing it, then lets commit
// post the ledger side and applies the venue side when it applied.
func (a *PaperAdapter) ApplyOptionExpiryWith(ctx context.Context, event store.OptionExpiry, commit func(context.Context) (bool, error)) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := event.Validate(); err != nil {
		return false, err
	}
	if err := a.validateOptionExpiryLocked(event); err != nil {
		return false, err
	}
	var applied bool
	err := a.mutatePaperLocked(ctx, paperOperation{Kind: "option", Option: &event}, func(ctx context.Context) error {
		var err error
		applied, err = commit(ctx)
		if err != nil || !applied {
			return err
		}
		a.applyOptionExpiryLocked(event)
		return nil
	})
	return applied, err
}

func (a *PaperAdapter) validateOptionExpiryLocked(event store.OptionExpiry) error {
	id, body := event.Identity()
	if old, ok := a.optionExpiries[id]; ok && old != body {
		return errors.New("execution: conflicting paper option fixing")
	}
	for _, order := range a.pending {
		if order.intent.Instrument.ID == event.Instrument.ID {
			return errors.New("execution: resting paper option order blocks expiry")
		}
	}
	p := a.positions[event.Instrument.ID]
	if p.steps != 0 {
		old, _ := ledger.Payload(p.instrument)
		units, _ := ledger.Payload(event.Instrument)
		if old != units {
			return errors.New("execution: paper expiry instrument revision mismatch")
		}
	}
	return nil
}
