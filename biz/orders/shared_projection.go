package orders

import (
	exacct "github.com/banbox/banbot/execution/account"

	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/banbox/banbot/strat/engine"

	dashboardpkg "github.com/banbox/banbot/biz/dashboard"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

const sharedProjectionPage = 512

// sharedFeeAllocation is the side and intent kind a fee-only posting belongs to.
type sharedFeeAllocation struct {
	side ledger.OrderSide
	kind ledger.IntentKind
}

// sharedProjectionCorrections resolves one bounded page of fee-only rows from the immutable native order
// allocations. The page is discarded after replay, rather than retaining a correction map for the entire pending
// history.
func sharedProjectionCorrections(records exacct.RecordStore, page []exacct.CommittedEvent, through int64) (map[int64]sharedFeeAllocation, error) {
	corrections := map[int64]sharedFeeAllocation{}
	for _, event := range page {
		if event.Checkpoint > through {
			break
		}
		var order *ledger.StoredOrder
		for _, entry := range event.Ledger {
			if entry.Kind != "FeeCorrection" {
				continue
			}
			if order == nil {
				var report ledger.FillReport
				if err := json.Unmarshal(event.Payload, &report); err != nil {
					return nil, err
				}
				stored, err := records.Order(context.Background(), report.OrderID)
				if err != nil {
					return nil, err
				}
				order = &stored
			}
			side, kind, err := feeKindOf(order.Intent.Allocations, order.Intent, entry.Strategy, entry.Lot)
			if err != nil {
				return nil, err
			}
			corrections[entry.ID] = sharedFeeAllocation{side, kind}
		}
	}
	return corrections, nil
}

// project reconstructs facade rows from committed attribution. Restore advances past old events without invoking
// trade-generating strategy callbacks.
func (m *SharedOrderMgr) project(restore bool) error {
	m.mu.Lock()
	if m.projecting {
		m.projectionPending = true
		m.mu.Unlock()
		return nil
	}
	m.projecting = true
	m.projectionPending = false
	m.mu.Unlock()
	released := false
	defer func() {
		if !released {
			m.mu.Lock()
			m.projecting = false
			m.projectionPending = false
			m.mu.Unlock()
		}
	}()
	for {
		err := m.projectSnapshot(restore, 0)
		m.mu.Lock()
		if err != nil || !m.projectionPending {
			m.projecting = false
			m.projectionPending = false
			released = true
			m.mu.Unlock()
			return err
		}
		m.projectionPending = false
		m.mu.Unlock()
		// A callback may commit another order/fill while this captured snapshot is
		// being replayed. Drain that tail from a fresh snapshot after this pass.
		restore = false
	}
}

// sharedView is one facade order of a projection pass with the totals its lot had at the replay start.
type sharedView struct {
	od     *ormo.InOutOrder
	lot    string
	strat  ledger.StrategyID
	step   dnum.Dec
	totals LotTotals // folded forward while pages are replayed
	// finalExitFees is the exit fee of the relayed source exit at the snapshot; only set for orders that carry one.
	finalExitFees dnum.Dec
	hasExitFees   bool
}

// sharedProjectionPass is one projectSnapshot: capture the account under admission, build the views, then replay
// the unread event pages outside admission so strategy callbacks may commit.
type sharedProjectionPass struct {
	m          *SharedOrderMgr
	restore    bool
	orderID    int64
	name       string
	state      sharedTSCheckpoint
	snapshot   ledger.AccountSnapshot
	start      int64
	reconciled bool
	unread     map[[2]string]unreadDelta
	views      []*sharedView
}

func (m *SharedOrderMgr) projectionName() string {
	ids := make([]string, 0, len(m.config.Strategies))
	for _, binding := range m.config.Strategies {
		ids = append(ids, string(binding.ID))
	}
	sort.Strings(ids)
	identity, _ := json.Marshal(ids)
	sum := sha256.Sum256(identity)
	return "legacy-projection/" + m.config.Version + "/" + hex.EncodeToString(sum[:8])
}

func (m *SharedOrderMgr) projectSnapshot(restore bool, orderID int64) error {
	p := &sharedProjectionPass{m: m, restore: restore, orderID: orderID, name: m.projectionName(), unread: map[[2]string]unreadDelta{}}
	facadeKeys := m.openFacadeKeys(orderID)
	if err := m.account.WithState(func(s *account.SharedAccount) error { return p.capture(s, facadeKeys) }); err != nil {
		return err
	}
	p.Publish()
	if orderID != 0 {
		return nil
	}
	if p.reconciled {
		m.deps.Orders.SetSyncStamp(m.deps.DefaultAccount, max(int64(1), m.deps.Clock.TimeMS()))
	}
	p.bindJobs()
	p.rewind()
	if err := p.replay(); err != nil {
		return err
	}
	m.pruneClosedFacades()
	return nil
}

// openFacadeKeys lists the open facade orders. A software-only pending entry can expire without a venue order or
// fill event. Its compact checkpoint has already dropped the terminal key, but the current open facade must still
// observe that final metadata once.
func (m *SharedOrderMgr) openFacadeKeys(orderID int64) []string {
	if orderID != 0 {
		return nil
	}
	var keys []string
	orders, lock := m.deps.Orders.GetOpenODs(m.deps.DefaultAccount)
	lock.Lock()
	defer lock.Unlock()
	for _, od := range orders {
		if od == nil || od.Status >= ormo.InOutStatusFullExit {
			continue
		}
		if binding, ok := m.config.Strategies[od.Strategy]; ok {
			keys = append(keys, sharedOrderKey(binding.ID, od.ID))
		}
	}
	return keys
}

// capture reads the checkpoint, snapshot and unread-event baseline under account admission and builds the views.
func (p *sharedProjectionPass) capture(s *account.SharedAccount, facadeKeys []string) error {
	m := p.m
	p.reconciled = s.Reconciled()
	var err error
	if p.state, err = loadSharedCheckpoint(s.Records(), m.account.Context(), m.config.Version); err != nil {
		return err
	}
	for _, key := range facadeKeys {
		if _, err := p.state.loadOrder(key); err != nil {
			return err
		}
	}
	if p.orderID != 0 {
		for _, binding := range m.config.Strategies {
			if _, err := p.state.loadOrder(sharedOrderKey(binding.ID, p.orderID)); err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}
	}
	if p.snapshot, err = s.Records().Snapshot(context.Background()); err != nil {
		return err
	}
	if p.start, err = s.Records().ProjectionCursor(context.Background(), p.name); err != nil {
		return err
	}
	if p.restore {
		if err := s.Records().AdvanceProjection(context.Background(), p.name, p.snapshot.Checkpoint); err != nil {
			return err
		}
	} else if p.orderID == 0 {
		if err := p.scanUnread(s); err != nil {
			return err
		}
	}
	for _, record := range p.state.Orders {
		if p.orderID != 0 && record.ID != p.orderID {
			continue
		}
		binding, ok := m.config.Strategies[record.StrategyName]
		if !ok || binding.ID != record.Strategy {
			continue
		}
		view, err := p.buildView(s, record)
		if err != nil {
			return err
		}
		p.views = append(p.views, view)
	}
	return nil
}

// scanUnread sums the postings after the projection cursor per lot, retaining one page and the per-lot deltas
// only. The captured checkpoint bounds both this pass and the replay.
func (p *sharedProjectionPass) scanUnread(s *account.SharedAccount) error {
	cursor := p.start
	for cursor < p.snapshot.Checkpoint {
		page, err := s.Records().EventsAfter(context.Background(), cursor, sharedProjectionPage)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			return errors.New("biz: committed projection page missing")
		}
		corrections, err := sharedProjectionCorrections(s.Records(), page, p.snapshot.Checkpoint)
		if err != nil {
			return err
		}
		for _, event := range page {
			if event.Checkpoint > p.snapshot.Checkpoint {
				break
			}
			if err := p.m.loadProjectionOrders(&p.state, event); err != nil {
				return err
			}
			for _, entry := range event.Ledger {
				key := [2]string{string(entry.Strategy), string(entry.Lot)}
				delta := p.unread[key]
				delta.add(entry, corrections[entry.ID].side)
				p.unread[key] = delta
			}
		}
		cursor = min(p.snapshot.Checkpoint, page[len(page)-1].Checkpoint)
	}
	return nil
}

// buildView renders the facade order of one checkpoint record from the lot it owns.
func (p *sharedProjectionPass) buildView(s *account.SharedAccount, record *sharedTSOrder) (*sharedView, error) {
	m := p.m
	lot, err := s.Records().Lot(context.Background(), record.Strategy, record.Lot)
	if errors.Is(err, sql.ErrNoRows) {
		lot = ledger.VirtualLot{Instrument: m.config.Instruments[record.Symbol]}
	} else if err != nil {
		return nil, err
	}
	step := lot.Instrument.QuantityStep
	amount := dnum.NewFromInt(record.Entry.QuantitySteps).Mul(step).InexactFloat64()
	filled := lot.SignedSteps
	if filled < 0 {
		filled = -filled
	}
	entered, err := sharedEnteredSteps(s.Records(), m.account.Context(), record, m.config.Instruments[record.Symbol])
	if err != nil {
		return nil, err
	}
	entered = max(entered, filled)
	quantity := dnum.NewFromInt(entered).Mul(step).InexactFloat64()
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: record.ID, TaskID: m.deps.Orders.GetTaskID(m.deps.DefaultAccount), Symbol: record.Symbol, Sid: int64(record.SID), Timeframe: record.TimeFrame, Short: record.Request.Short, Strategy: record.StrategyName, EnterTag: record.Request.Tag, ExitTag: record.ExitTag, Leverage: record.Request.Leverage, Profit: lot.RealizedPnL.Sub(lot.Fees).InexactFloat64()}, Enter: &ormo.ExOrder{Enter: true, Symbol: record.Symbol, Amount: amount, Filled: quantity, Fee: lot.Fees.InexactFloat64(), FeeQuote: lot.Fees.InexactFloat64()}, Info: map[string]interface{}{}, OCOGroup: record.Request.OCOGroup}
	od.Enter.Side = banexg.OdSideBuy
	od.InitPrice, od.EnterAt, od.Enter.CreateAt, od.Enter.Price = record.InitPrice, record.CreatedMS, record.CreatedMS, record.Request.Limit
	if entered > 0 {
		if od.Enter.UpdateAt, err = sharedLotEntryTime(s.Records(), record); err != nil {
			return nil, err
		}
	}
	od.Stop = record.Request.Stop
	od.Enter.OrderType = core.OrderTypeEnums[record.Request.OrderType]
	if record.SourceTaskID != 0 {
		od.TaskID = record.SourceTaskID
	}
	for key, value := range record.SourceInfo {
		od.Info[key] = value
	}
	od.Info["shared_lot"], od.Info["shared_checkpoint"] = string(record.Lot), p.snapshot.Checkpoint
	od.Info["execution_protection"] = record.ProtectionPlacement
	// Restore the read facade from durable protection definitions without firing edit callbacks or submitting
	// orders during projection.
	for key, trigger := range protectionInfo(&record.Request, record.Ladder, &record.PendingOrder) {
		od.Info[key] = trigger
	}
	od.Info[ormo.OdInfoCallbackPct] = record.Request.CallbackPct
	od.Info[ormo.OdInfoActivePrice] = record.Request.ActivationPrice
	if record.Request.Short {
		od.Enter.Side = banexg.OdSideSell
	}
	if status, _, ok := enterProgress(float64(filled), float64(record.Entry.QuantitySteps)); ok {
		od.Status = status
		od.Enter.Average = lot.CostBasis.Div(dnum.NewFromInt(filled).Mul(step).Mul(lot.Instrument.ContractSize)).InexactFloat64()
	}
	p.applyEntryEnd(od, record, lot, amount, quantity, entered, filled)
	view := &sharedView{od: od, lot: string(record.Lot), strat: record.Strategy, step: step, totals: LotTotals{Entered: entered, Fees: lot.Fees}}
	if record.SourceExit != nil {
		exit := *record.SourceExit
		exit.Filled = dnum.NewFromInt(max(int64(0), entered-filled)).Mul(step).InexactFloat64()
		feeDelta := lot.Fees.Sub(record.SourceLotFees)
		view.finalExitFees, view.hasExitFees = dnum.NewFromFloat(exit.FeeQuote).Add(feeDelta), true
		view.totals.ExitFees = view.finalExitFees
		exit.FeeQuote = view.finalExitFees.InexactFloat64()
		if exit.FeeType == "" || exit.FeeType == lot.Instrument.SettlementCurrency {
			exit.Fee = dnum.NewFromFloat(exit.Fee).Add(feeDelta).InexactFloat64()
		}
		if record.Exit != nil && record.Exit.State == ledger.Canceled || exit.Filled >= exit.Amount {
			exit.Status = ormo.OdStatusClosed
		}
		od.Exit = &exit
	}
	od.Info["shared_signed_steps"] = lot.SignedSteps
	od.Info["shared_entry_steps"] = entered
	od.BindState(m.deps.Orders)
	return view, nil
}

// applyEntryEnd sets the exit side of an order whose entry was cancelled or already carries an exit definition.
func (p *sharedProjectionPass) applyEntryEnd(od *ormo.InOutOrder, record *sharedTSOrder, lot ledger.VirtualLot, amount, quantity float64, entered, filled int64) {
	step := lot.Instrument.QuantityStep
	if record.Canceled && filled < entered {
		od.Status = ormo.InOutStatusPartExit
		od.Exit = &ormo.ExOrder{Symbol: record.Symbol, Enter: false, Amount: quantity, Filled: dnum.NewFromInt(entered - filled).Mul(step).InexactFloat64()}
	}
	if record.Exit != nil && od.Exit == nil {
		od.Exit = &ormo.ExOrder{Symbol: record.Symbol, Enter: false, Amount: dnum.NewFromInt(record.Exit.QuantitySteps).Mul(step).InexactFloat64(), Price: record.Exit.Conditions.Limit.InexactFloat64()}
	}
	if record.Canceled && filled == 0 {
		od.Status = ormo.InOutStatusFullExit
		od.Exit = &ormo.ExOrder{Symbol: record.Symbol, Enter: false, Amount: amount, Filled: amount}
		if entered == 0 {
			od.Status = ormo.InOutStatusDelete
			od.Exit.Filled = 0
		}
	}
	if od.Exit == nil {
		return
	}
	od.Exit.Side = banexg.OdSideSell
	if record.Request.Short {
		od.Exit.Side = banexg.OdSideBuy
	}
	if record.Exit != nil {
		od.Exit.Price = record.Exit.Conditions.Limit.InexactFloat64()
		od.Exit.OrderType = banexg.OdTypeMarket
		if record.Exit.Conditions.Limit.IsPositive() {
			od.Exit.OrderType = banexg.OdTypeLimit
		}
		if record.Exit.Conditions.PostOnly {
			od.Exit.OrderType = core.OdTypeLimitMaker
		}
	}
}

// publish installs the views in the open-order table.
func (p *sharedProjectionPass) Publish() {
	orders, lock := p.m.deps.Orders.GetOpenODs(p.m.deps.DefaultAccount)
	lock.Lock()
	defer lock.Unlock()
	for _, v := range p.views {
		if existing := orders[v.od.ID]; existing != nil {
			*existing = *v.od
		} else {
			orders[v.od.ID] = v.od
		}
	}
}

// bindJobs hands each bound job its open orders.
func (p *sharedProjectionPass) bindJobs() {
	m := p.m
	m.mu.Lock()
	jobs := make([]*strat.StratJob, 0, len(m.jobs))
	for _, job := range m.jobs {
		jobs = append(jobs, job)
	}
	m.mu.Unlock()
	for _, job := range jobs {
		var long, short []*ormo.InOutOrder
		for _, v := range p.views {
			od := v.od
			if od.Strategy == job.Strat.Name && od.Symbol == job.Ins.Symbol && od.Timeframe == job.TimeFrame && od.Status < ormo.InOutStatusFullExit {
				if od.Short {
					short = append(short, od)
				} else {
					long = append(long, od)
				}
			}
		}
		engine.Of(job).SetProjectedOrders(long, short)
	}
}

// rewind moves every view's totals back to the replay start by removing the unread postings.
func (p *sharedProjectionPass) rewind() {
	for _, v := range p.views {
		delta := p.unread[[2]string{string(v.strat), v.lot}]
		held := v.od.Info["shared_signed_steps"].(int64)
		short := v.od.Short
		v.totals, _ = delta.rewind(v.totals, held, short)
		if !v.hasExitFees {
			v.totals.ExitFees = dnum.Zero
		}
	}
}

// replay walks the unread pages up to the captured checkpoint and dispatches the callbacks of each event. It runs
// outside account admission so callbacks can commit.
func (p *sharedProjectionPass) replay() error {
	m := p.m
	dashboard := m.deps.Trading.DashboardStreamFor(m.deps.DefaultAccount)
	cursor := p.start
	for !p.restore && cursor < p.snapshot.Checkpoint {
		var page []exacct.CommittedEvent
		var corrections map[int64]sharedFeeAllocation
		err := m.account.WithState(func(s *account.SharedAccount) error {
			var err error
			if page, err = s.Records().EventsAfter(context.Background(), cursor, sharedProjectionPage); err != nil {
				return err
			}
			corrections, err = sharedProjectionCorrections(s.Records(), page, p.snapshot.Checkpoint)
			return err
		})
		if err != nil {
			return err
		}
		if len(page) == 0 {
			return errors.New("biz: committed projection page missing")
		}
		for _, event := range page {
			if event.Checkpoint > p.snapshot.Checkpoint {
				break
			}
			if dashboard != nil && len(event.Ledger) > 0 {
				dashboard.Publish(dashboardpkg.Change{Balance: true}, event.ID)
			}
			if err := p.dispatchEvent(event, corrections); err != nil {
				return err
			}
			if err := m.account.AdvanceProjection(context.Background(), p.name, event.Checkpoint); err != nil {
				return err
			}
			cursor = event.Checkpoint
		}
	}
	return nil
}

func (p *sharedProjectionPass) dispatchEvent(event exacct.CommittedEvent, corrections map[int64]sharedFeeAllocation) error {
	switch event.Kind {
	case "StrategyAccepted":
		var accepted exacct.StrategyAcceptedEvent
		if err := json.Unmarshal(event.Payload, &accepted); err != nil {
			return err
		}
		p.onAccepted(event, accepted)
	case "OrderState":
		var changed exacct.OrderStateEvent
		if err := json.Unmarshal(event.Payload, &changed); err != nil {
			return err
		}
		p.onOrderState(event, changed)
	}
	if !p.restore && (event.Kind == "ExchangeFill" || event.Kind == "InternalFill") {
		for _, entry := range event.Ledger {
			for _, v := range p.views {
				if entry.Strategy == v.strat && string(entry.Lot) == v.lot && (entry.QuantityDelta != 0 || entry.Kind == "FeeCorrection") {
					p.onFill(event, entry, v, corrections[entry.ID])
				}
			}
		}
	}
	return nil
}

func (p *sharedProjectionPass) onAccepted(event exacct.CommittedEvent, accepted exacct.StrategyAcceptedEvent) {
	for _, v := range p.views {
		if accepted.Strategy != v.strat || string(accepted.Lot) != v.lot {
			continue
		}
		visible := v.od.Clone()
		visible.Info["shared_event_id"] = event.ID
		visible.Enter.Filled = dnum.NewFromInt(v.totals.Entered).Mul(v.step).InexactFloat64()
		if v.totals.Entered == 0 {
			visible.Enter.UpdateAt, visible.Enter.Average = 0, 0
			visible.Enter.Fee, visible.Enter.FeeQuote = 0, 0
			visible.Status = ormo.InOutStatusInit
		}
		kind := strat.OdChgEnter
		if accepted.Kind == ledger.ExitIntent {
			kind = strat.OdChgExit
		}
		p.m.dispatchOrderEvent(visible, kind, event.ID)
	}
}

func (p *sharedProjectionPass) onOrderState(event exacct.CommittedEvent, changed exacct.OrderStateEvent) {
	if changed.State != ledger.OrderAcknowledged && changed.State != ledger.OrderPartial && changed.State != ledger.OrderCanceled && changed.State != ledger.OrderRejected {
		return
	}
	seen := map[int64]bool{}
	for _, allocation := range changed.Allocations {
		for _, v := range p.views {
			if seen[v.od.ID] || allocation.Strategy != v.strat || string(allocation.Lot) != v.lot {
				continue
			}
			seen[v.od.ID] = true
			visible := v.od.Clone()
			visible.Info["shared_event_id"], visible.Info["shared_order_state"] = event.ID, string(changed.State)
			visible.Info["shared_real_order_id"] = changed.OrderID
			visible.Enter.Filled = dnum.NewFromInt(v.totals.Entered).Mul(v.step).InexactFloat64()
			p.m.dispatchOrderEvent(visible, strat.OdChgOrderChanged, event.ID+"/"+string(allocation.Lot))
		}
	}
}

// onFill folds one fill posting of a view's lot, then notifies the callbacks with the order as the posting left it.
func (p *sharedProjectionPass) onFill(event exacct.CommittedEvent, entry ledger.LedgerEntry, v *sharedView, fee sharedFeeAllocation) {
	od := v.od
	leg := v.totals.fold(entry, od.Short, fee.kind)
	if leg.Steps == 0 {
		return
	}
	visible := od.Clone()
	visible.Info["shared_event_id"] = event.ID
	visible.Info["shared_event_fee"] = entry.Fee.String()
	visible.Info["shared_cumulative_fee"] = v.totals.Fees.String()
	visible.Enter.Fee, visible.Enter.FeeQuote = v.totals.Fees.InexactFloat64(), v.totals.Fees.InexactFloat64()
	visible.Enter.Filled = dnum.NewFromInt(v.totals.Entered).Mul(v.step).InexactFloat64()
	if leg.Entry {
		visible.Enter.UpdateAt = entry.AtMS
	} else if visible.Exit != nil {
		visible.Exit.UpdateAt = entry.AtMS
	}
	visible.Status = ormo.InOutStatusFullEnter
	if visible.Enter.Filled < visible.Enter.Amount {
		visible.Status = ormo.InOutStatusPartEnter
	}
	if status, _, ok := exitProgress(v.totals.Entered, v.totals.Exited); ok {
		visible.Status = ormo.InOutStatusPartExit
		if visible.Exit == nil {
			visible.Exit = &ormo.ExOrder{Symbol: visible.Symbol, Amount: visible.Enter.Filled}
		}
		visible.Exit.Filled = dnum.NewFromInt(v.totals.Exited).Mul(v.step).InexactFloat64()
		if v.hasExitFees {
			if visible.Exit.FeeType == "" || visible.Exit.FeeType == p.m.config.Instruments[od.Symbol].SettlementCurrency {
				visible.Exit.Fee = dnum.NewFromFloat(visible.Exit.Fee).Add(v.totals.ExitFees.Sub(v.finalExitFees)).InexactFloat64()
			}
			visible.Exit.FeeQuote = v.totals.ExitFees.InexactFloat64()
		}
		visible.Exit.Status = ormo.OdStatusPartOK
		if visible.Exit.Filled >= visible.Exit.Amount {
			visible.Exit.Status = ormo.OdStatusClosed
		}
		if status == ormo.InOutStatusFullExit {
			visible.Status = ormo.InOutStatusFullExit
		}
	}
	if p.m.callback != nil {
		p.m.callback(visible, leg.Entry)
	}
	kind := strat.OdChgEnterFill
	if !leg.Entry {
		kind = strat.OdChgExitFill
	}
	p.m.dispatchOrderEvent(visible, kind, fmt.Sprintf("%s/%d", event.ID, entry.ID))
}
