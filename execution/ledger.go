package execution

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"

	"github.com/banbox/banbot/execution/dnum"
)

func checkedSteps(a, b int64) (int64, error) {
	if b > 0 && a > math.MaxInt64-b || b < 0 && a < math.MinInt64-b || a+b == math.MinInt64 {
		return 0, errors.New("execution: signed step overflow")
	}
	return a + b, nil
}

func (s *Store) recordEvent(tx *storeTxn, id, kind, body string) (bool, error) {
	oldKind, oldBody, err := tx.repo.Event(id)
	if err == nil {
		if kind != oldKind || body != oldBody {
			return false, ErrEventReused
		}
		return false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if err = tx.repo.InsertEvent(id, kind, body); err != nil {
		return false, err
	}
	tx.bk.start(id, kind)
	return true, nil
}

func (s *Store) ledger(tx *storeTxn, entry LedgerEntry) error {
	return tx.repo.InsertPosting(postingRow{EventID: entry.EventID, Kind: entry.Kind, Strategy: entry.Strategy, Lot: entry.Lot, Quantity: entry.QuantityDelta, Cash: entry.CashDelta, Fee: entry.Fee, Realized: entry.RealizedPnL, AtMS: entry.AtMS})
}

func (s *Store) addCash(tx *storeTxn, strategy StrategyID, amount dnum.Dec) error {
	if strategy == "" {
		cash, err := tx.repo.UnassignedCash()
		if err != nil {
			return err
		}
		return tx.repo.SetUnassignedCash(cash.Add(amount))
	}
	cash, err := tx.repo.StrategyCash(strategy)
	if errors.Is(err, sql.ErrNoRows) {
		cash, err = dnum.Zero, nil
	}
	if err != nil {
		return err
	}
	return tx.repo.PutStrategyCash(strategy, cash.Add(amount))
}

func (s *Store) addStrategyTotals(tx *storeTxn, strategy StrategyID, fee, funding dnum.Dec) error {
	if strategy == "" {
		return nil
	}
	if err := tx.repo.EnsureStrategy(strategy, dnum.Zero); err != nil {
		return err
	}
	oldFee, oldFunding, err := tx.repo.StrategyTotals(strategy)
	if err != nil {
		return err
	}
	return tx.repo.SetStrategyTotals(strategy, oldFee.Add(fee), oldFunding.Add(funding))
}

func (s *Store) commitAccountEvent(tx *storeTxn, eventID string, delta dnum.Dec, freeze *bool) error {
	cash, err := tx.repo.AccountCash()
	if err != nil {
		return err
	}
	if err = tx.repo.SetAccountCash(cash.Add(delta)); err != nil {
		return err
	}
	if freeze != nil {
		if err = tx.repo.SetAccountFrozen(*freeze); err != nil {
			return err
		}
	}
	if err = tx.repo.StampEventCheckpoint(eventID); err != nil {
		return err
	}
	return s.bookSyncCash(tx, delta)
}

func (s *Store) reclassify(tx *storeTxn, eventID string, amount dnum.Dec, atMS int64) error {
	if amount.IsZero() {
		return nil
	}
	old, err := tx.repo.PnLReclassification()
	if err != nil {
		return err
	}
	if err := tx.repo.SetPnLReclassification(old.Add(amount)); err != nil {
		return err
	}
	return s.ledger(tx, LedgerEntry{EventID: eventID, Kind: "PnLReclassification", RealizedPnL: amount, AtMS: atMS})
}

func (s *Store) readLot(tx *storeTxn, strategy StrategyID, id VirtualLotID, instrument Instrument) (VirtualLot, error) {
	lot := VirtualLot{Strategy: strategy, ID: id, Instrument: instrument}
	body, err := tx.repo.Lot(strategy, id)
	if errors.Is(err, sql.ErrNoRows) {
		return lot, nil
	}
	if err != nil {
		return lot, err
	}
	if err := json.Unmarshal([]byte(body), &lot); err != nil {
		return lot, err
	}
	a, _ := payload(instrument)
	b, _ := payload(lot.Instrument)
	if a != b {
		return lot, errors.New("execution: lot instrument/version changed")
	}
	return lot, nil
}

func (s *Store) writeLot(tx *storeTxn, lot VirtualLot) error {
	body, err := payload(lot)
	if err != nil {
		return err
	}
	err = tx.repo.PutLot(lot.Strategy, lot.ID, lot.SignedSteps, body)
	return err
}

func (s *Store) actualPosition(tx *storeTxn, instrument Instrument) (VirtualLot, error) {
	position := VirtualLot{ID: VirtualLotID(instrument.ID), Instrument: instrument}
	body, err := tx.repo.ActualPosition(instrument.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return position, nil
	}
	if err != nil {
		return position, err
	}
	if err := json.Unmarshal([]byte(body), &position); err != nil {
		return position, err
	}
	a, _ := payload(position.Instrument)
	b, _ := payload(instrument)
	if a != b {
		return position, errors.New("execution: actual instrument/version changed")
	}
	return position, nil
}

func (s *Store) writeActual(tx *storeTxn, position VirtualLot) error {
	// the Book first: a two-sided position takes its sides from it
	if err := s.bookSyncPosition(tx, &position); err != nil {
		return err
	}
	body, err := payload(position)
	if err != nil {
		return err
	}
	err = tx.repo.PutActualPosition(position.Instrument.ID, body)
	return err
}

// updateLot accounts contract PnL: entry notional changes cost basis, never
// cash. An inverse contract's notional falls as its price rises, so its PnL has
// the opposite sign of the notional difference. Partial closure truncates the basis at declared MoneyScale; the
// exact nonnegative residual stays in the lot until its final closure.
func updateLot(lot *VirtualLot, side OrderSide, kind IntentKind, steps int64, notional, fee dnum.Dec) (dnum.Dec, error) {
	delta := steps
	if side == Sell {
		delta = -steps
	}
	old := lot.SignedSteps
	if kind == ExitIntent && (old == 0 || old > 0 && delta > 0 || old < 0 && delta < 0 || steps > absSteps(old)) {
		return dnum.Zero, errors.New("execution: exit exceeds own filled lot")
	}
	next, err := checkedSteps(old, delta)
	if err != nil {
		return dnum.Zero, err
	}
	if !lot.Instrument.ShortAllowed() && next < 0 {
		return dnum.Zero, errors.New("execution: spot position cannot be short")
	}
	realized := dnum.Zero
	if old == 0 || old > 0 && delta > 0 || old < 0 && delta < 0 {
		lot.CostBasis = lot.CostBasis.Add(notional)
	} else {
		closed := min(absSteps(old), steps)
		basis := lot.CostBasis
		if closed != absSteps(old) {
			basis, _ = lot.CostBasis.Mul(dnum.NewFromInt(closed)).QuoRem(dnum.NewFromInt(absSteps(old)), lot.Instrument.MoneyScale)
		}
		proceeds := notional
		if closed != steps {
			proceeds, _ = notional.Mul(dnum.NewFromInt(closed)).QuoRem(dnum.NewFromInt(steps), lot.Instrument.MoneyScale)
		}
		realized = proceeds.Sub(basis)
		if (old < 0) != lot.Instrument.IsInverse() {
			realized = basis.Sub(proceeds)
		}
		lot.CostBasis = lot.CostBasis.Sub(basis)
		if steps > closed {
			lot.CostBasis = notional.Sub(proceeds)
		}
	}
	lot.SignedSteps = next
	lot.RealizedPnL = lot.RealizedPnL.Add(realized)
	lot.Fees = lot.Fees.Add(fee)
	return realized, nil
}

// ApplyFill rejects mixing incremental and cumulative report streams for one
// order: without a shared exchange watermark that mix cannot be safely deduped.
// Adapters must choose one documented capability and normalize before calling.
// Every accepted fill atomically commits dedup, highwater, frozen allocations,
// lots, cash, fee residual, ledger and account checkpoint.
func (s *Store) ApplyFill(ctx context.Context, report FillReport) (bool, error) {
	if !canonicalID(report.EventID) || !canonicalID(report.OrderID) || report.Steps <= 0 || !report.Price.IsPositive() || report.AtMS < 0 || report.Cost.IsNegative() || report.AuthoritativeSnapshot && (!report.Cumulative || !report.Cost.IsPositive()) {
		return false, errors.New("execution: invalid fill report")
	}
	body, err := payload(report)
	if err != nil {
		return false, err
	}
	applied := false
	err = s.commit(ctx, func(tx *storeTxn) error {
		fresh, err := s.recordEvent(tx, report.EventID, "ExchangeFill", body)
		if err != nil || !fresh {
			return err
		}
		order, err := s.readOrder(ctx, tx, report.OrderID)
		if err != nil {
			return err
		}
		if err := s.rejectSettledOption(tx, order.Intent.Instrument); err != nil {
			return err
		}
		if err := order.Intent.Instrument.CheckExecutionTime(report.AtMS); err != nil {
			return err
		}
		currency := order.Intent.Instrument.SettlementCurrency
		if order.State == OrderPrepared || order.State == OrderRejected {
			return errors.New("execution: fill for unsent/rejected order")
		}
		oldMode, err := tx.repo.OrderReportMode(report.OrderID)
		if err != nil {
			return err
		}
		inc, err := deriveFillIncrement(order, report, oldMode)
		if err != nil {
			return err
		}
		steps, fee, cost, mode := inc.Steps, inc.Fee, inc.Cost, inc.Mode
		if inc.FeeOnly {
			if !fee.IsZero() {
				if err := s.feeCorrection(tx, order, report, fee); err != nil {
					return err
				}
				applied = true
			}
			return tx.repo.SetOrderReportMode(report.OrderID, mode)
		}
		// a bond fill pays (receives) accrued interest on top of the clean cost; a dirty-quoting venue has it
		// inside the reported cost. The highwater keeps the venue's own cost.
		rawCost := cost
		accrued, cost, err := s.fillAccrued(order.Intent.Instrument, report, steps, cost)
		if err != nil {
			return err
		}
		plan, err := planFill(fillInput{Order: order, Report: report, Steps: steps, Cost: cost, Accrued: accrued, Fee: fee,
			LoadLot: func(strategy StrategyID, id VirtualLotID) (VirtualLot, error) {
				return s.readLot(tx, strategy, id, order.Intent.Instrument)
			}})
		if err != nil {
			return err
		}
		if err := s.commitFillPlan(tx, currency, report.OrderID, plan); err != nil {
			return err
		}
		filled := order.FilledSteps + steps
		if err := s.applyNativeFillState(ctx, tx, order, report, filled); err != nil {
			return err
		}
		if err := tx.repo.SetFillHighwater(report.OrderID, filled, order.ReportedFee.Add(fee), order.ReportedCost.Add(rawCost), mode); err != nil {
			return err
		}
		if _, err := s.moveOrder(tx, report.OrderID, order.State, EventFill, OrderFacts{Filled: filled, Total: order.Intent.Steps}); err != nil {
			return err
		}
		booked, err := s.bookFill(tx, order, report, steps, cost, accrued, fee)
		if err != nil {
			return err
		}
		actual, err := s.actualPosition(tx, order.Intent.Instrument)
		if err != nil {
			return err
		}
		account, err := planAccountFill(accountFillInput{Instrument: order.Intent.Instrument, Side: order.Intent.Side, EventID: report.EventID, AtMS: report.AtMS,
			Steps: steps, Cost: cost, Accrued: accrued, Fee: fee, Actual: actual, Hedged: s.hedged(order.Intent.Instrument), Booked: booked, Allocated: plan.Realized})
		if err != nil {
			return err
		}
		if err := s.commitAccountFill(tx, currency, report.EventID, report.AtMS, account); err != nil {
			return err
		}
		applied = true
		return nil
	})
	return applied, err
}

// commitFillPlan writes the strategy side of a fill plan: lots, allocation highwaters, strategy cash and totals,
// the fee residual and the plan's postings.
func (s *Store) commitFillPlan(tx *storeTxn, currency, orderID string, plan fillPlan) error {
	for _, sh := range plan.Shares {
		a := sh.Allocation
		if err := s.writeLot(tx, sh.Lot); err != nil {
			return err
		}
		if err := tx.repo.AddAllocationFilled(orderID, a.ID, sh.Units); err != nil {
			return err
		}
		if err := s.addCashIn(tx, currency, a.Strategy, sh.Cash); err != nil {
			return err
		}
		if err := s.addStrategyTotalsIn(tx, currency, a.Strategy, sh.Fee, dnum.Zero); err != nil {
			return err
		}
	}
	if !plan.Residual.IsZero() {
		if err := s.addCashIn(tx, currency, "", plan.Residual.Neg()); err != nil {
			return err
		}
	}
	for _, entry := range plan.Entries {
		if err := s.ledger(tx, entry); err != nil {
			return err
		}
	}
	return nil
}

// commitAccountFill writes the real account side of a fill: the position, the reclassification, the posting and
// the account cash of the event.
func (s *Store) commitAccountFill(tx *storeTxn, currency, eventID string, atMS int64, fill accountFill) error {
	if err := s.writeActual(tx, fill.Actual); err != nil {
		return err
	}
	if err := s.reclassifyIn(tx, currency, eventID, fill.Reclassify, atMS); err != nil {
		return err
	}
	if err := s.ledger(tx, fill.Entry); err != nil {
		return err
	}
	return s.commitEventCash(tx, eventID, currency, fill.Cash, nil)
}

// fillIncrement is what one report adds to the order: the new steps, fee and cost since the stored highwater, and
// the report mode. FeeOnly marks a cumulative report that changed no quantity (only a fee correction follows).
type fillIncrement struct {
	Steps   int64
	Fee     dnum.Dec
	Cost    dnum.Dec
	Mode    string
	FeeOnly bool
}

// deriveFillIncrement validates a report against the stored order and its report mode and returns the
// increment over the stored highwaters (pure).
func deriveFillIncrement(order StoredOrder, report FillReport, oldMode string) (fillIncrement, error) {
	var inc fillIncrement
	inst := order.Intent.Instrument
	if _, tickRemainder := report.Price.QuoRem(inst.PriceTick, 0); !report.Cumulative && !tickRemainder.IsZero() {
		return inc, errors.New("execution: fill price violates instrument tick")
	}
	inc.Mode = "incremental"
	if report.Cumulative {
		inc.Mode = "cumulative"
	}
	if oldMode != "" && oldMode != inc.Mode && !(oldMode == "incremental" && report.AuthoritativeSnapshot) {
		return inc, errors.New("execution: mixed fill report streams require adapter normalization")
	}
	inc.Steps, inc.Fee, inc.Cost = report.Steps, report.Fee, report.Cost
	if inc.Cost.IsZero() {
		inc.Cost = inst.Notional(report.Steps, report.Price)
	}
	if !report.Cumulative && !inc.Cost.Equal(inst.Notional(report.Steps, report.Price)) {
		return inc, errors.New("execution: incremental fill cost does not match units/price")
	}
	if report.Cumulative {
		if report.Steps < order.FilledSteps {
			return inc, errors.New("execution: cumulative fill highwater regressed")
		}
		inc.Steps -= order.FilledSteps
		inc.Fee = inc.Fee.Sub(order.ReportedFee)
		inc.Cost = inc.Cost.Sub(order.ReportedCost)
		if inc.Steps == 0 {
			if !inc.Cost.IsZero() {
				return inc, errors.New("execution: cumulative cost changed without quantity")
			}
			inc.FeeOnly = true
			return inc, nil
		}
	}
	if !inc.Cost.IsPositive() {
		return inc, errors.New("execution: cumulative cost highwater regressed")
	}
	if inc.Steps > order.Intent.Steps-order.FilledSteps {
		return inc, errors.New("execution: fill exceeds frozen real order")
	}
	return inc, nil
}

func (s *Store) feeCorrection(tx *storeTxn, order StoredOrder, report FillReport, fee dnum.Dec) error {
	currency := order.Intent.Instrument.SettlementCurrency
	allocated := dnum.Zero
	for _, a := range order.Intent.Allocations {
		filled := order.AllocationFilled[a.ID]
		if filled == 0 {
			continue
		}
		part, _ := fee.Mul(dnum.NewFromInt(filled)).QuoRem(dnum.NewFromInt(order.FilledSteps), order.Intent.Instrument.MoneyScale)
		lot, err := s.readLot(tx, a.Strategy, a.Lot, order.Intent.Instrument)
		if err != nil {
			return err
		}
		lot.Fees = lot.Fees.Add(part)
		if err := s.writeLot(tx, lot); err != nil {
			return err
		}
		if err := s.addCashIn(tx, currency, a.Strategy, part.Neg()); err != nil {
			return err
		}
		if err := s.addStrategyTotalsIn(tx, currency, a.Strategy, part, dnum.Zero); err != nil {
			return err
		}
		if err := s.ledger(tx, LedgerEntry{EventID: report.EventID, Kind: "FeeCorrection", Strategy: a.Strategy, Lot: a.Lot, CashDelta: part.Neg(), Fee: part, AtMS: report.AtMS}); err != nil {
			return err
		}
		allocated = allocated.Add(part)
	}
	residual := fee.Sub(allocated)
	if !residual.IsZero() {
		if err := s.addCashIn(tx, currency, "", residual.Neg()); err != nil {
			return err
		}
		if err := s.ledger(tx, LedgerEntry{EventID: report.EventID, Kind: "FeeResidual", CashDelta: residual.Neg(), Fee: residual, AtMS: report.AtMS}); err != nil {
			return err
		}
	}
	actual, err := s.actualPosition(tx, order.Intent.Instrument)
	if err != nil {
		return err
	}
	actual.Fees = actual.Fees.Add(fee)
	if err := s.writeActual(tx, actual); err != nil {
		return err
	}
	if err := tx.repo.SetOrderFee(order.Intent.ID, order.ReportedFee.Add(fee)); err != nil {
		return err
	}
	if err := s.ledger(tx, LedgerEntry{EventID: report.EventID, Kind: "RealAccountFeeCorrection", CashDelta: fee.Neg(), Fee: fee, AtMS: report.AtMS}); err != nil {
		return err
	}
	return s.commitEventCash(tx, report.EventID, currency, fee.Neg(), nil)
}

func (s *Store) ApplyCashEvent(ctx context.Context, event CashEvent) (bool, error) {
	if !canonicalID(event.ID) || event.AtMS < 0 || len(event.Postings) == 0 {
		return false, errors.New("execution: invalid cash event")
	}
	currency := event.Currency
	if currency == "" {
		currency = s.key.SettlementDomain
	}
	sum := dnum.Zero
	seen := make(map[StrategyID]bool)
	for _, p := range event.Postings {
		if seen[p.Strategy] || p.Strategy != "" && !canonicalID(string(p.Strategy)) {
			return false, errors.New("execution: invalid cash posting identity")
		}
		seen[p.Strategy] = true
		sum = sum.Add(p.Amount)
	}
	if !sum.Equal(event.AccountDelta) {
		return false, errors.New("execution: cash postings do not conserve account delta")
	}
	var freeze *bool
	switch event.Kind {
	case CapitalTransfer:
		if !event.AccountDelta.IsZero() || len(event.Postings) < 2 {
			return false, errors.New("execution: capital transfer requires a conserving counterparty")
		}
	case ExternalCashChange, Liquidation:
		if len(event.Postings) != 1 || event.Postings[0].Strategy != "" {
			return false, errors.New("execution: external cash must remain unassigned")
		}
		v := true
		freeze = &v
	case Fee, Funding:
	case Reconciliation: // cash reconciliation alone does not unfreeze unknown positions/orders
	default:
		return false, errors.New("execution: unsupported cash event kind")
	}
	body, err := payload(event)
	if err != nil {
		return false, err
	}
	applied := false
	err = s.commit(ctx, func(tx *storeTxn) error {
		fresh, err := s.recordEvent(tx, event.ID, string(event.Kind), body)
		if err != nil || !fresh {
			return err
		}
		for _, p := range event.Postings {
			if err := s.addCashIn(tx, currency, p.Strategy, p.Amount); err != nil {
				return err
			}
			fee := dnum.Zero
			if event.Kind == Fee {
				fee = p.Amount.Neg()
			}
			funding := dnum.Zero
			if event.Kind == Funding {
				funding = p.Amount
			}
			if err := s.addStrategyTotalsIn(tx, currency, p.Strategy, fee, funding); err != nil {
				return err
			}
			if err := s.ledger(tx, LedgerEntry{EventID: event.ID, Kind: string(event.Kind), Strategy: p.Strategy, CashDelta: p.Amount, Fee: fee, AtMS: event.AtMS}); err != nil {
				return err
			}
		}
		if err := s.commitEventCash(tx, event.ID, currency, event.AccountDelta, freeze); err != nil {
			return err
		}
		applied = true
		return nil
	})
	return applied, err
}

func (s *Store) Snapshot(ctx context.Context) (AccountSnapshot, error) {
	snapshot := AccountSnapshot{SyntheticStrategyCash: make(map[StrategyID]dnum.Dec)}
	err := s.commit(ctx, func(tx *storeTxn) error {
		row, err := tx.repo.AccountRow()
		if err != nil {
			return err
		}
		snapshot.AccountSettledCash, snapshot.UnassignedCash, snapshot.PnLReclassification = row.Cash, row.Unassigned, row.PnLReclassification
		snapshot.RiskFrozen, snapshot.Checkpoint = row.Frozen, row.Checkpoint
		cashes, err := tx.repo.StrategyCashes()
		if err != nil {
			return err
		}
		for _, c := range cashes {
			snapshot.SyntheticStrategyCash[c.Strategy] = c.Cash
		}
		bodies, err := tx.repo.ActiveLots()
		if err != nil {
			return err
		}
		for _, body := range bodies {
			var lot VirtualLot
			if err := json.Unmarshal([]byte(body), &lot); err != nil {
				return err
			}
			snapshot.Lots = append(snapshot.Lots, lot)
		}
		ids, err := tx.repo.ActiveOrderIDs()
		if err != nil {
			return err
		}
		for _, id := range ids {
			order, err := s.readOrder(ctx, tx, id)
			if err != nil {
				return err
			}
			snapshot.Orders = append(snapshot.Orders, order)
		}
		bodies, err = tx.repo.ActualPositions()
		if err != nil {
			return err
		}
		for _, body := range bodies {
			var position VirtualLot
			if err := json.Unmarshal([]byte(body), &position); err != nil {
				return err
			}
			snapshot.ActualPositions = append(snapshot.ActualPositions, position)
		}
		// Committed terminal zero positions remain durable history, but have no
		// valuation exposure and must not demand subsequent trading quotes.
		activePositions := snapshot.ActualPositions[:0]
		for _, position := range snapshot.ActualPositions {
			if !position.open() {
				kind, _, err := tx.repo.Event(terminalID(position.Instrument))
				if err != nil && !errors.Is(err, sql.ErrNoRows) {
					return err
				}
				if err == nil && kind == "TerminalSettlement" {
					continue
				}
			}
			activePositions = append(activePositions, position)
		}
		snapshot.ActualPositions = activePositions
		bodies, err = tx.repo.ExternalPositions()
		if err != nil {
			return err
		}
		for _, body := range bodies {
			var lot VirtualLot
			if err := json.Unmarshal([]byte(body), &lot); err != nil {
				return err
			}
			snapshot.ExternalPositions = append(snapshot.ExternalPositions, lot)
		}
		return s.snapshotCurrencies(tx, &snapshot)
	})
	return snapshot, err
}
