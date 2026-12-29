package orders

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm/ormo"
)

// hubStopWait bounds how long MoveStop waits for the owner's answer to the edit.
const hubStopWait = 10 * time.Second

// protectedStopsTimeout bounds the owner read of ProtectedStops.
const protectedStopsTimeout = 5 * time.Second

// ProtectedStops reads the stop-loss levels the owner holds now and returns the level of a strategy's lot, 0 when
// it holds none. The robot's order views are not the authority: they fall back to the entry request.
func (m *TSOrderMgr) ProtectedStops() (func(strategy, lot string) float64, error) {
	// also read while the run stops, when m.Ctx is already cancelled: the "bot is stopping" notice counts these stops
	ctx, cancel := context.WithTimeout(m.Deps.Core.ExitContext(), protectedStopsTimeout)
	defer cancel()
	definitions, err := m.Config.Client.PendingOrders(ctx, m.Config.Account)
	if err != nil {
		return nil, err
	}
	return func(strategy, lot string) float64 {
		m.Mu.LockClean()
		_, b, err := m.strategy(strategy)
		m.Mu.Unlock()
		if err != nil {
			return 0
		}
		for i := range definitions {
			p := &definitions[i].Order
			if p.Strategy != b.ID || string(p.Lot) != lot {
				continue
			}
			trigger, ok := p.Protections["stop_loss"]
			if !ok {
				// Not armed yet (the owner arms protections after the fill): what it holds to arm counts.
				for _, spec := range definitions[i].Specs {
					if spec.Kind == ledger.StopLossProtection {
						return spec.Level.InexactFloat64()
					}
				}
				return 0
			}
			if level, ok := p.ProtectionLevels["stop_loss"]; ok {
				return level.InexactFloat64()
			}
			return trigger.Conditions.Stop.InexactFloat64()
		}
		return 0
	}, nil
}

// MoveStop sets the stop-loss of one open order and returns nil only once the owner holds it. It does not touch the
// robot's shared order view, which follows the owner.
func (m *TSOrderMgr) MoveStop(orderID int64, symbol, strategy, lot string, trigger ormo.ExitTrigger) error {
	od := &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: orderID, Symbol: symbol, Strategy: strategy},
		Info: map[string]any{"shared_lot": lot,
			ormo.OdInfoStopLoss: &ormo.TriggerState{ExitTrigger: &trigger}},
	}
	var sent *HubFrozenCommand
	m.Mu.Lock()
	m.started = true
	err := m.editLocked(od, ormo.OdInfoStopLoss, func(c *HubFrozenCommand) { sent = c })
	m.Mu.Unlock()
	var skipped *errHubEditSkipped
	switch {
	case errors.Is(err, errTSEntryRejected):
		return errors.New("the order owner refused the stop")
	case errors.As(err, &skipped):
		return fmt.Errorf("stop not applied: %w", skipped.err)
	case errors.Is(err, errHubEditUnconfirmed):
		return errors.New("the order owner has not confirmed the stop")
	case err != nil:
		if !m.degraded(err) {
			m.fail(err)
		}
		return err
	}
	for deadline := time.Now().Add(hubStopWait); ; {
		m.Mu.LockClean()
		for sent.replacedBy != nil {
			sent = sent.replacedBy
		}
		done, rejected := sent.Done, sent.Rejected
		m.Mu.Unlock()
		if rejected {
			return errors.New("the order owner refused the stop")
		}
		if done {
			break
		}
		if time.Now().After(deadline) {
			return errors.New("the order owner has not confirmed the stop")
		}
		select {
		case <-m.Ctx.Done():
			return m.Ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	if err = m.Poll(false); err != nil {
		if !m.degraded(err) {
			m.fail(err)
		}
		return err
	}
	stops, err := m.ProtectedStops()
	if err != nil {
		return fmt.Errorf("cannot verify the stop: %w", err)
	}
	if held := stops(strategy, lot); math.Abs(held-trigger.Price) > 1e-6*trigger.Price {
		return fmt.Errorf("the order owner holds a stop of %v, not %v", held, trigger.Price)
	}
	return nil
}
