package orders

import (
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm/ormo"
	"go.uber.org/zap"
)

// An order edit that could not be applied because the owner's state could not be read (nothing was frozen or
// sent) is applied again with the values it was requested with, until a newer edit of the same kind replaces it.
// A stop or take-profit change that is finally not applied is reported (botstatus.StopEditFailed): the protection
// the owner held before stays in force.

var hubEditRetryDelays = []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second,
	30 * time.Second, 30 * time.Second, 30 * time.Second}

// editRevisions numbers the edits of each order and kind, so that a retry gives way to a newer edit.
type editRevisions struct {
	mu   sync.Mutex
	last map[string]uint64
}

func (r *editRevisions) next(key string) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.last == nil {
		r.last = map[string]uint64{}
	}
	r.last[key]++
	return r.last[key]
}

func (r *editRevisions) current(key string, revision uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.last[key] == revision
}

// editSnapshot copies what an edit of od sends: the projection overwrites od from the owner before a retry runs.
func editSnapshot(od *ormo.InOutOrder) *ormo.InOutOrder {
	triggers := map[string]*ormo.TriggerState{}
	for _, key := range []string{ormo.OdInfoStopLoss, ormo.OdInfoTakeProfit} {
		if t := od.GetExitTrigger(key); t != nil {
			state := *t
			if t.ExitTrigger != nil {
				level := *t.ExitTrigger
				state.ExitTrigger = &level
			}
			triggers[key] = &state
		}
	}
	info := make(map[string]any, len(od.Info))
	for key, value := range od.Info {
		info[key] = value
	}
	for key, state := range triggers {
		info[key] = state
	}
	return &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: od.ID, Symbol: od.Symbol, Strategy: od.Strategy},
		Enter: od.Enter.Clone(), Exit: od.Exit.Clone(), Info: info}
}

// retryEdit applies an edit again after a failed read.
func (m *TSOrderMgr) retryEdit(od *ormo.InOutOrder, action, key string, revision uint64, cause error) {
	goroutine.Go(m.Ctx, "orders.TSOrderMgr.retryEdit", func() {
		for _, delay := range hubEditRetryDelays {
			select {
			case <-m.Ctx.Done():
				return
			case <-time.After(delay):
			}
			m.Mu.Lock()
			if !m.edits.current(key, revision) {
				m.Mu.Unlock()
				return
			}
			err := m.editLocked(od, action, nil)
			m.Mu.Unlock()
			var skipped *errHubEditSkipped
			switch {
			case errors.As(err, &skipped):
				if !m.degraded(skipped.err) {
					// the lot closed or the definition is gone: nothing is left to edit
					m.Deps.Logger().Info("hub order edit no longer applies", zap.Int64("order_id", od.ID), zap.String("action", action), zap.Error(skipped.err))
					return
				}
				cause = skipped.err
				continue
			case errors.Is(err, errTSEntryRejected):
				m.editFailed(od.ID, action, errors.New("the order owner refused it"))
				return
			case m.degraded(err):
				cause = err
				continue
			case err != nil && !errors.Is(err, errHubEditUnconfirmed):
				m.fail(err)
				return
			}
			if err == nil {
				botstatus.Clear(botstatus.StopEditFailed, strconv.FormatInt(od.ID, 10))
				if err = m.Poll(false); err != nil && !m.degraded(err) {
					m.fail(err)
				}
			}
			return
		}
		m.editFailed(od.ID, action, cause)
	})
}

func (m *TSOrderMgr) editFailed(orderID int64, action string, cause error) {
	if action != ormo.OdInfoStopLoss && action != ormo.OdInfoTakeProfit && action != ormo.OdActionTrailing {
		m.Deps.Logger().Warn("hub order edit failed", zap.Int64("order_id", orderID), zap.String("action", action), zap.Error(cause))
		return
	}
	m.Deps.Logger().Error("stop/take-profit change not applied; the previous protection stays", zap.Int64("order_id", orderID),
		zap.String("action", action), zap.Error(cause))
	botstatus.Set(botstatus.StopEditFailed, strconv.FormatInt(orderID, 10),
		fmt.Sprintf("order %d: a stop/take-profit change was not applied; the previous protection stays", orderID))
	if m.Deps != nil {
		m.Deps.Strategies.FireStopEditFailed(m.Deps.DefaultAccount, orderID, cause.Error())
	}
}
