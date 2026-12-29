package orders

import (
	"time"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"go.uber.org/zap"
)

// The failure policy of the order manager. A failed venue read or Hub operation never stops the robot: new entries
// are refused while data is missing, exits stay journaled and are offered until the owner takes them, and reads are
// retried. Rejected credentials, a bad request and a broken journal still stop it.

// hubOutageAlarm is how long reads may keep failing before it is logged as an error (which also reaches the
// exception notification channels).
const hubOutageAlarm = time.Minute

// hubUnread marks a failure that happened before an entry was frozen: nothing was journaled or sent, so the entry
// can be refused. Any later failure leaves a frozen command whose outcome the owner decides.
type hubUnread struct{ err error }

func (e hubUnread) Error() string { return e.err.Error() }
func (e hubUnread) Unwrap() error { return e.err }

// degraded reports a failure the robot rides out (account.DegradedError). A manager that is closing fails fast.
func (m *TSOrderMgr) degraded(err error) bool {
	return err != nil && m.Ctx.Err() == nil && exacct.DegradedError(err)
}

// refuseStaleEntryLocked refuses an entry nothing was frozen for: the strategy is told the order was not placed.
// The entry leg of a roll is kept and placed by a later bar.
func (m *TSOrderMgr) refuseStaleEntryLocked(exs *orm.Instrument, tf string, req *strat.EnterReq, cause error) error {
	m.Deps.Logger().Warn("entry refused: market or account data is unavailable", zap.String("symbol", exs.Symbol),
		zap.String("strategy", req.StratName), zap.String("tag", req.Tag), zap.Error(cause))
	if req.Rolled {
		return errTSEntryRejected
	}
	name, _, err := m.strategy(req.StratName)
	if err != nil {
		return err
	}
	if err := m.queueRequestDropLocked(name, exs.Symbol, tf, int32(exs.ID), req, 0, exacct.RejectAccountNotReady,
		"entry refused: market or account data is unavailable"); err != nil {
		return err
	}
	return errTSEntryRejected
}

// marketExitWithoutPrice turns an exit of a configured limit style into a market exit when its limit price cannot
// be read: closing a position does not wait for data.
func (m *TSOrderMgr) marketExitWithoutPrice(req *strat.ExitReq, symbol string, cause error) error {
	m.Deps.Logger().Warn("exit limit price unavailable; exiting at market", zap.String("symbol", symbol),
		zap.String("tag", req.Tag), zap.Error(cause))
	return nil
}

// hubOutage logs one run of failed background reads: the start, once more when it lasts, and the recovery.
type hubOutage struct {
	since   time.Time
	alarmed bool
}

func (o *hubOutage) failed(logger *zap.Logger, warning string, err error) {
	logger.Warn(warning, zap.Error(err))
	switch {
	case o.since.IsZero():
		o.since = time.Now()
	case !o.alarmed && time.Since(o.since) >= hubOutageAlarm:
		o.alarmed = true
		botstatus.Set(botstatus.HubDegraded, "reads", "degraded: account data cannot be read; new entries are refused",
			map[string]any{"what": "reads"})
		logger.Error("hub reads keep failing: orders and positions shown by this robot are stale, new entries are refused",
			zap.Duration("for", time.Since(o.since)), zap.Error(err))
	}
}

func (o *hubOutage) recovered(logger *zap.Logger) {
	if !o.since.IsZero() {
		logger.Info("hub reads recovered", zap.Duration("after", time.Since(o.since)))
		botstatus.Clear(botstatus.HubDegraded, "reads")
		*o = hubOutage{}
	}
}

// HubLost reports that the account's Hub is away: nothing about the account can be read or changed until the
// registration is taken again.
func (m *TSOrderMgr) HubLost() bool {
	hub, ok := m.Config.Client.(interface{ Lost() bool })
	return ok && hub.Lost()
}
