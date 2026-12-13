package orders

import (
	exacct "github.com/banbox/banbot/execution/account"

	"context"
	"errors"
	"sort"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
)

// advanceReplay drives the account of a replay at one observed bar: the pending-feed clock (StopBars expiry),
// the simulated quote of every bridged instrument, and the account's pending execution (resting entries,
// stop-loss/take-profit and trailing protections) at the replay time. A live robot has the Hub's own market stream
// or ticker do this; a replay has neither, so the manager does it inline and in a fixed order.
func (m *TSOrderMgr) advanceReplay(evt *orm.DataSeries) error {
	account := m.Deps.SharedExecution
	ctx := account.Context()
	if _, err := account.ObservePendingFeed(ctx, exacct.PendingFeedObservation{
		Feed: ledger.PendingFeedID(tsFeedKey(evt.Sid, evt.TimeFrame)), EndMS: evt.EndMS, Closed: evt.Closed, WarmUp: evt.IsWarmUp,
	}); err != nil {
		return err
	}
	return account.WithState(func(s *exacct.SharedAccount) error {
		now := m.Deps.Clock.TimeMS()
		for _, instrument := range m.Config.Bridge.Instruments {
			quote, err := s.ReadQuote(ctx, instrument.ID, now)
			if err != nil {
				return err
			}
			if err := s.AdvancePaperQuote(ctx, instrument.ID, quote, s.SendTime(now)); err != nil {
				return err
			}
		}
		return s.AdvancePendingExecution(ctx, s.SendTime(now))
	})
}

// VisitOrderViews hands every order the manager ever projected, closed ones included, to visit in a stable order
// (order ID). A replay keeps no order history database, so its final report reads the journal lots. Call it
// after input and decision producers have stopped; each view is the visitor's own copy.
func (m *TSOrderMgr) VisitOrderViews(ctx context.Context, visit func(*ormo.InOutOrder) error) error {
	if visit == nil {
		return errors.New("biz: order report visitor is required")
	}
	m.Mu.Lock()
	views := make([]*ormo.InOutOrder, 0, len(m.Journal.Lots))
	for _, lot := range m.Journal.Lots {
		od, err := m.viewLocked(lot, false)
		if err != nil {
			m.Mu.Unlock()
			return err
		}
		views = append(views, od)
	}
	m.Mu.Unlock()
	sort.Slice(views, func(i, j int) bool { return views[i].ID < views[j].ID })
	for _, od := range views {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(od); err != nil {
			return err
		}
	}
	return nil
}
