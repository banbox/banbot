package orders

import (
	"errors"
	"fmt"
	"math"
	"time"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

// What ai_advice.review.apply asks the Hub order manager that the order views do not tell (engine.ReviewBook). All of
// it runs on the trading goroutine, and only for a paper run at a bar that has a review to apply.

// reviewSettleWait bounds the wait for the outcome of a stop of a review, resends included.
const reviewSettleWait = 10 * time.Second

var _ engine.ReviewBook = (*TSOrderMgr)(nil)

// reviewDefinition reads the owner's definition of the lot of an order.
func (m *TSOrderMgr) reviewDefinition(od *ormo.InOutOrder) (*ledger.PendingDefinition, error) {
	_, b, err := m.strategy(od.Strategy)
	if err != nil {
		return nil, err
	}
	lotID, ok := od.Info["shared_lot"].(string)
	if !ok {
		return nil, errors.New("biz: Hub order has no lot")
	}
	definitions, err := m.Config.Client.PendingOrders(m.Ctx, m.Config.Account)
	if err != nil {
		return nil, err
	}
	for i := range definitions {
		if definitions[i].Order.Strategy == b.ID && string(definitions[i].Order.Lot) == lotID {
			return &definitions[i], nil
		}
	}
	return nil, errors.New("biz: Hub pending definition missing")
}

// ExitPending reports whether an exit of the order is frozen here or working at the owner. When that cannot be told,
// it is taken to be.
func (m *TSOrderMgr) ExitPending(od *ormo.InOutOrder) bool {
	m.Mu.LockClean()
	defer m.Mu.Unlock()
	_, b, err := m.strategy(od.Strategy)
	if err != nil {
		return true
	}
	for _, command := range m.Journal.Commands {
		// an exit that names no order may cover this one
		if !command.Done && command.Exit != nil && command.Exit.Strategy == b.ID && (command.Exit.OrderID == 0 || command.Exit.OrderID == od.ID) {
			return true
		}
	}
	p, err := m.reviewDefinition(od)
	if err != nil {
		return true
	}
	// A filled exit keeps its intent on the lot: it is working while more is held than it is to leave.
	e := p.Order.Exit
	if e == nil || e.State == ledger.Canceled || e.State == ledger.Expired {
		return false
	}
	lot := m.Journal.Lots[hubLotKey(p.Order.Strategy, p.Order.Lot)]
	return lot == nil || lot.Entered-lot.Exited > max(p.Order.Desired, -p.Order.Desired)
}

// MinLot is the smallest amount the venue takes an order of.
func (m *TSOrderMgr) MinLot(od *ormo.InOutOrder, price float64) float64 {
	instrument, ok := m.Config.Bridge.Instruments[od.Symbol]
	if !ok {
		return 0
	}
	step := instrument.QuantityStep.InexactFloat64()
	least := step * float64(max(instrument.MinSteps, 1))
	inverse := instrument.Valuation == ledger.ValuationInversePerpetual || instrument.Valuation == ledger.ValuationInverseFuture
	if size := instrument.ContractSize.InexactFloat64() * price; !inverse && size > 0 {
		least = max(least, instrument.MinNotional.InexactFloat64()/size)
	}
	return least
}

// LatestPrice is the owner's visible quote on the side an exit of the order would take.
func (m *TSOrderMgr) LatestPrice(od *ormo.InOutOrder) float64 {
	instrument, ok := m.Config.Bridge.Instruments[od.Symbol]
	if !ok {
		return 0
	}
	quote, err := m.Config.Client.VisibleQuote(m.Ctx, m.Config.Account, instrument.ID)
	if err != nil {
		return 0
	}
	if od.Short {
		return quote.Ask.InexactFloat64()
	}
	return quote.Bid.InexactFloat64()
}

// SetReviewStop sends the stop of a review as any edit of the order, merged with those not yet accepted and rebuilt
// or retried like them, and waits for the outcome: nil means the owner holds it. A stop still unsent after the wait
// is taken back, so that it does not arrive after it was recorded as refused.
func (m *TSOrderMgr) SetReviewStop(od *ormo.InOutOrder, stop *ormo.ExitTrigger, _ float64) error {
	m.Mu.Lock()
	m.started = true
	frozen, err := m.freezeEditLocked(od, ormo.OdInfoStopLoss, stop)
	if err == nil {
		err = m.submitLocked(frozen)
	}
	m.Mu.Unlock()
	// refused or unconfirmed: the edit path goes on with it, and what the owner holds tells the outcome
	if err != nil && !errors.Is(err, errTSEntryRejected) && !errors.Is(err, errHubEditUnconfirmed) {
		return err
	}
	if m.Config.SyncSend || !m.FlushSends(reviewSettleWait) { // without a sender nothing is retried
		if err = m.withdrawReviewStop(od, stop.Price); err != nil {
			return err
		}
	}
	if err = m.Poll(false); err != nil {
		return err
	}
	m.Mu.LockClean()
	p, err := m.reviewDefinition(od)
	m.Mu.Unlock()
	if err != nil {
		return err
	}
	held := protectionInfo(&strat.EnterReq{}, nil, &p.Order)[ormo.OdInfoStopLoss]
	if held == nil || math.Abs(held.Price-stop.Price) > 1e-9*math.Abs(stop.Price) {
		return fmt.Errorf("biz: the owner does not hold the stop %v", stop.Price)
	}
	od.SetInfo(ormo.OdInfoStopLoss, &ormo.TriggerState{ExitTrigger: stop, Range: math.Abs(od.InitPrice - stop.Price)})
	return nil
}

// withdrawReviewStop takes the stop of a review out of the edits of the order that are not on the wire; what else
// they change is still sent.
func (m *TSOrderMgr) withdrawReviewStop(od *ormo.InOutOrder, price float64) error {
	m.Mu.Lock()
	defer m.Mu.Unlock()
	p, err := m.reviewDefinition(od)
	if err != nil {
		return err
	}
	key := hubLotKey(p.Order.Strategy, p.Order.Lot)
	for _, c := range m.unsentEditsLocked(key, exacct.PendingSetProtections) {
		if t := c.Edit.StopLoss; c.inflight || t == nil || t.Floor != price {
			continue
		}
		edit := *c.Edit
		edit.StopLoss, edit.Prior = nil, nil
		if older := c.Edit.Prior; older != nil && older.StopLoss != nil && older.StopLoss.Floor != price {
			edit.StopLoss = older.StopLoss
		}
		lot := m.Journal.Lots[key]
		if lot == nil || edit.StopLoss == nil && edit.TakeProfit == nil && edit.Trailing == nil {
			m.finishCommandLocked(c, true)
			continue
		}
		next, err := m.editCommandLocked(lot, *p, c.Pending.Action, edit)
		if err != nil {
			return err
		}
		if err = m.replaceEditLocked(c, next, &edit); err != nil && !errors.Is(err, errTSEntryRejected) && !errors.Is(err, errHubEditUnconfirmed) {
			return err
		}
	}
	return m.saveLocked()
}
