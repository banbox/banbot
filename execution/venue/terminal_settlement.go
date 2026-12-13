package venue

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// ApplyTerminalSettlement validates before mutation and journals the venue
// settlement when durable paper mode is enabled.
func (a *PaperAdapter) ApplyTerminalSettlement(ctx context.Context, event store.TerminalSettlement) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := event.Validate(); err != nil {
		return false, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	var applied bool
	err := a.mutatePaperLocked(ctx, paperOperation{Kind: "terminal", Terminal: &event}, func(context.Context) error {
		if err := a.validateTerminalSettlementLocked(event); err != nil {
			return err
		}
		var err error
		applied, err = a.applyTerminalSettlementLocked(event)
		return err
	})
	return applied && err == nil, err
}

func (a *PaperAdapter) applyTerminalSettlementLocked(event store.TerminalSettlement) (bool, error) {
	id, body := event.Identity()
	if _, ok := a.terminalSettlements[id]; ok {
		return false, nil
	}
	p := a.positions[event.Instrument.ID]
	realized := dnum.Zero
	if a.detailOpen(event.Instrument.ID) {
		// a ledger position: both directions are cashed out against their own basis
		if _, err := a.bookEventLocked(ledger.BookEvent{ID: id, Kind: ledger.EventDelist, Instrument: event.Instrument.ID, Price: event.CashValue, AtMS: event.AtMS}); err != nil {
			return false, err
		}
		p = a.positions[event.Instrument.ID]
		p.steps, p.costBasis = 0, dnum.Zero
	} else if p.steps != 0 {
		side := ledger.Sell
		if p.steps < 0 {
			side = ledger.Buy
		}
		var err error
		realized, err = p.applyTrade(side, ledger.ExitIntent, ledger.AbsSteps(p.steps), event.Instrument.Notional(ledger.AbsSteps(p.steps), event.CashValue), dnum.Zero)
		if err != nil {
			return false, err
		}
	}
	if a.terminalSettlements == nil {
		a.terminalSettlements = map[string]string{}
	}
	a.addCashLocked(event.Instrument.SettlementCurrency, realized)
	if p.instrument.Rules == nil {
		p.instrument = event.Instrument
	}
	a.positions[event.Instrument.ID] = p
	a.terminalSettlements[id] = body
	return true, nil
}

// ApplyTerminalSettlementWith validates the venue state before the durable commit without changing it, hands the
// venue's cash and position to prepare, then lets commit post the ledger side and settles the venue when it
// applied.
func (a *PaperAdapter) ApplyTerminalSettlementWith(ctx context.Context, event store.TerminalSettlement, prepare func(cash dnum.Dec, steps int64) error, commit func(context.Context) (bool, error)) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := event.Validate(); err != nil {
		return false, err
	}
	if err := a.validateTerminalSettlementLocked(event); err != nil {
		return false, err
	}
	if err := prepare(a.cash, a.positions[event.Instrument.ID].steps); err != nil {
		return false, err
	}
	var applied bool
	err := a.mutatePaperLocked(ctx, paperOperation{Kind: "terminal", Terminal: &event}, func(ctx context.Context) error {
		var err error
		applied, err = commit(ctx)
		if err != nil || !applied {
			return err
		}
		_, err = a.applyTerminalSettlementLocked(event)
		return err
	})
	return applied, err
}

func (a *PaperAdapter) validateTerminalSettlementLocked(event store.TerminalSettlement) error {
	id, body := event.Identity()
	if old, ok := a.terminalSettlements[id]; ok && old != body {
		return errors.New("execution: conflicting paper terminal instrument fixing")
	}
	for _, order := range a.pending {
		if order.intent.Instrument.ID == event.Instrument.ID {
			return errors.New("execution: resting paper terminal instrument order blocks terminal settlement")
		}
	}
	p := a.positions[event.Instrument.ID]
	if p.steps != 0 {
		old, _ := ledger.Payload(p.instrument)
		units, _ := ledger.Payload(event.Instrument)
		if old != units {
			return errors.New("execution: paper terminal instrument revision mismatch")
		}
	}
	return nil
}
