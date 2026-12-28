package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

func (s *Store) RecordEvent(tx *StoreTxn, id, kind, body string) (bool, error) {
	return s.recordEvent(tx, id, kind, body, "")
}

// recordEvent appends an immutable event once: a replay with the same kind and payload is a no-op, any other
// replay is ErrEventReused. orderID, when set, is the real order the event concerns.
func (s *Store) recordEvent(tx *StoreTxn, id, kind, body, orderID string) (bool, error) {
	oldKind, oldBody, err := tx.Repo.Event(id)
	if err == nil {
		if kind != oldKind || !sameEventPayload(kind, oldBody, body) {
			return false, ledger.ErrEventReused
		}
		return false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if err = tx.Repo.InsertOrderEvent(id, kind, body, orderID); err != nil {
		return false, err
	}
	tx.bk.start(id, kind)
	return true, nil
}

func (s *Store) Ledger(tx *StoreTxn, entry ledger.LedgerEntry) error {
	return tx.Repo.InsertPosting(PostingRow{EventID: entry.EventID, Kind: entry.Kind, Strategy: entry.Strategy, Lot: entry.Lot, Quantity: entry.QuantityDelta, Cash: entry.CashDelta, Fee: entry.Fee, Realized: entry.RealizedPnL, AtMS: entry.AtMS})
}

func (s *Store) AddCash(tx *StoreTxn, strategy ledger.StrategyID, amount dnum.Dec) error {
	if strategy == "" {
		cash, err := tx.Repo.UnassignedCash()
		if err != nil {
			return err
		}
		return tx.Repo.SetUnassignedCash(cash.Add(amount))
	}
	cash, err := tx.Repo.StrategyCash(strategy)
	if errors.Is(err, sql.ErrNoRows) {
		cash, err = dnum.Zero, nil
	}
	if err != nil {
		return err
	}
	return tx.Repo.PutStrategyCash(strategy, cash.Add(amount))
}

func (s *Store) AddStrategyTotals(tx *StoreTxn, strategy ledger.StrategyID, fee, funding dnum.Dec) error {
	if strategy == "" {
		return nil
	}
	if err := tx.Repo.EnsureStrategy(strategy, dnum.Zero); err != nil {
		return err
	}
	oldFee, oldFunding, err := tx.Repo.StrategyTotals(strategy)
	if err != nil {
		return err
	}
	return tx.Repo.SetStrategyTotals(strategy, oldFee.Add(fee), oldFunding.Add(funding))
}

func (s *Store) CommitAccountEvent(tx *StoreTxn, eventID string, delta dnum.Dec, freeze *bool) error {
	cash, err := tx.Repo.AccountCash()
	if err != nil {
		return err
	}
	if err = tx.Repo.SetAccountCash(cash.Add(delta)); err != nil {
		return err
	}
	if freeze != nil {
		if err = tx.Repo.SetAccountFrozen(*freeze); err != nil {
			return err
		}
	}
	if err = tx.Repo.StampEventCheckpoint(eventID); err != nil {
		return err
	}
	return s.bookSyncCash(tx, delta)
}

func (s *Store) reclassify(tx *StoreTxn, eventID string, amount dnum.Dec, atMS int64) error {
	if amount.IsZero() {
		return nil
	}
	old, err := tx.Repo.PnLReclassification()
	if err != nil {
		return err
	}
	if err := tx.Repo.SetPnLReclassification(old.Add(amount)); err != nil {
		return err
	}
	return s.Ledger(tx, ledger.LedgerEntry{EventID: eventID, Kind: "PnLReclassification", RealizedPnL: amount, AtMS: atMS})
}

func (s *Store) readLot(tx *StoreTxn, strategy ledger.StrategyID, id ledger.VirtualLotID, instrument ledger.Instrument) (ledger.VirtualLot, error) {
	lot := ledger.VirtualLot{Strategy: strategy, ID: id, Instrument: instrument}
	body, err := tx.Repo.Lot(strategy, id)
	if errors.Is(err, sql.ErrNoRows) {
		return lot, nil
	}
	if err != nil {
		return lot, err
	}
	if err := json.Unmarshal([]byte(body), &lot); err != nil {
		return lot, err
	}
	a, _ := ledger.Payload(instrument)
	b, _ := ledger.Payload(lot.Instrument)
	if a != b {
		return lot, errors.New("execution: lot instrument/version changed")
	}
	return lot, nil
}

func (s *Store) WriteLot(tx *StoreTxn, lot ledger.VirtualLot) error {
	body, err := ledger.Payload(lot)
	if err != nil {
		return err
	}
	err = tx.Repo.PutLot(lot.Strategy, lot.ID, lot.SignedSteps, body)
	return err
}

func (s *Store) ActualPosition(tx *StoreTxn, instrument ledger.Instrument) (ledger.VirtualLot, error) {
	position := ledger.VirtualLot{ID: ledger.VirtualLotID(instrument.ID), Instrument: instrument}
	body, err := tx.Repo.ActualPosition(instrument.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return position, nil
	}
	if err != nil {
		return position, err
	}
	if err := json.Unmarshal([]byte(body), &position); err != nil {
		return position, err
	}
	a, _ := ledger.Payload(position.Instrument)
	b, _ := ledger.Payload(instrument)
	if a != b {
		return position, errors.New("execution: actual instrument/version changed")
	}
	return position, nil
}

func (s *Store) WriteActual(tx *StoreTxn, position ledger.VirtualLot) error {
	// the Book first: a two-sided position takes its sides from it
	if err := s.bookSyncPosition(tx, &position); err != nil {
		return err
	}
	body, err := ledger.Payload(position)
	if err != nil {
		return err
	}
	err = tx.Repo.PutActualPosition(position.Instrument.ID, body)
	return err
}

// ApplyFill rejects mixing incremental and cumulative report streams for one
// order: without a shared exchange watermark that mix cannot be safely deduped.
// Adapters must choose one documented capability and normalize before calling.
// Every accepted fill atomically commits dedup, highwater, frozen allocations,
// lots, cash, fee residual, ledger and account checkpoint.
func (s *Store) ApplyFill(ctx context.Context, report ledger.FillReport) (bool, error) {
	applied, err := s.ApplyFills(ctx, []ledger.FillReport{report})
	if err != nil {
		return false, err
	}
	return applied[0], nil
}

// ApplyFills is the group commit of fills the owner receives in one step: every report is validated first,
// then all apply in order inside ONE transaction (one WAL fsync) with exactly the per-report semantics of
// ApplyFill. Later reports of the batch see the highwaters earlier ones wrote. The batch is all or nothing:
// an invalid report or a failing apply rolls the whole transaction back, consuming no event ID. A batch must
// not span a send: a fill group commits before the owner step moves on to anything that reaches a venue.
// applied[i] is false for a report that was already committed (idempotent replay).
func (s *Store) ApplyFills(ctx context.Context, reports []ledger.FillReport) ([]bool, error) {
	if len(reports) == 0 {
		return nil, nil
	}
	bodies := make([]string, len(reports))
	for i, report := range reports {
		if !ledger.CanonicalID(report.EventID) || !ledger.CanonicalID(report.OrderID) || report.Steps <= 0 || !report.Price.IsPositive() || report.AtMS < 0 || report.Cost.IsNegative() || report.AuthoritativeSnapshot && (!report.Cumulative || !report.Cost.IsPositive()) {
			return nil, errors.New("execution: invalid fill report")
		}
		if s.Memory != nil {
			body, err := ledger.Payload(report)
			if err != nil {
				return nil, err
			}
			bodies[i] = body
		} else {
			bodies[i] = encodeFillReport(report)
		}
	}
	applied := make([]bool, len(reports))
	err := s.Commit(ctx, func(tx *StoreTxn) error {
		for i := range reports {
			ok, err := s.applyFillIn(ctx, tx, reports[i], bodies[i])
			if err != nil {
				return err
			}
			applied[i] = ok
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return applied, nil
}

// applyFillIn books one validated fill report inside the transaction of its commit.
func (s *Store) applyFillIn(ctx context.Context, tx *StoreTxn, report ledger.FillReport, body string) (bool, error) {
	applied := false
	err := func() error {
		fresh, err := s.recordEvent(tx, report.EventID, "ExchangeFill", body, report.OrderID)
		if err != nil || !fresh {
			return err
		}
		order, err := s.ReadOrder(ctx, tx, report.OrderID)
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
		if order.State == ledger.OrderPrepared || order.State == ledger.OrderRejected {
			return errors.New("execution: fill for unsent/rejected order")
		}
		oldMode, err := tx.Repo.OrderReportMode(report.OrderID)
		if err != nil {
			return err
		}
		inc, err := DeriveFillIncrement(order, report, oldMode)
		if err != nil {
			return err
		}
		steps, fee, cost, mode := inc.Steps, inc.Fee, inc.Cost, inc.Mode
		offCash, err := s.offCashIncrement(tx, report)
		if err != nil {
			return err
		}
		if inc.FeeOnly {
			if !fee.IsZero() {
				if err := s.feeCorrection(tx, order, report, fee); err != nil {
					return err
				}
				applied = true
			}
			if err := s.returnOffCashFee(tx, report.EventID, currency, offCash, report.AtMS); err != nil {
				return err
			}
			return tx.Repo.SetOrderReportMode(report.OrderID, mode)
		}
		// a bond fill pays (receives) accrued interest on top of the clean cost; a dirty-quoting venue has it
		// inside the reported cost. The highwater keeps the venue's own cost.
		rawCost := cost
		accrued, cost, err := s.fillAccrued(order.Intent.Instrument, report, steps, cost)
		if err != nil {
			return err
		}
		plan, err := ledger.PlanFill(ledger.FillInput{Order: order, Report: report, Steps: steps, Cost: cost, Accrued: accrued, Fee: fee,
			LoadLot: func(strategy ledger.StrategyID, id ledger.VirtualLotID) (ledger.VirtualLot, error) {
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
		if err := tx.Repo.SetFillHighwater(report.OrderID, filled, order.ReportedFee.Add(fee), order.ReportedCost.Add(rawCost), mode); err != nil {
			return err
		}
		if _, err := s.MoveOrder(tx, report.OrderID, order.State, ledger.EventFill, ledger.OrderFacts{Filled: filled, Total: order.Intent.Steps}); err != nil {
			return err
		}
		booked, err := s.bookFill(tx, order, report, steps, cost, accrued, fee)
		if err != nil {
			return err
		}
		actual, err := s.ActualPosition(tx, order.Intent.Instrument)
		if err != nil {
			return err
		}
		account, err := ledger.PlanAccountFill(ledger.AccountFillInput{Instrument: order.Intent.Instrument, Side: order.Intent.Side, EventID: report.EventID, AtMS: report.AtMS,
			Steps: steps, Cost: cost, Accrued: accrued, Fee: fee, Actual: actual, Hedged: s.hedged(order.Intent.Instrument), Booked: booked, Allocated: plan.Realized})
		if err != nil {
			return err
		}
		if err := s.commitAccountFill(tx, currency, report.EventID, report.AtMS, account); err != nil {
			return err
		}
		if err := s.returnOffCashFee(tx, report.EventID, currency, offCash, report.AtMS); err != nil {
			return err
		}
		applied = true
		return nil
	}()
	return applied, err
}

// commitFillPlan writes the strategy side of a fill plan: lots, allocation highwaters, strategy cash and totals,
// the fee residual and the plan's postings.
func (s *Store) commitFillPlan(tx *StoreTxn, currency, orderID string, plan ledger.FillPlan) error {
	for _, sh := range plan.Shares {
		a := sh.Allocation
		if err := s.WriteLot(tx, sh.Lot); err != nil {
			return err
		}
		if err := tx.Repo.AddAllocationFilled(orderID, a.ID, sh.Units); err != nil {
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
		if err := s.Ledger(tx, entry); err != nil {
			return err
		}
	}
	return nil
}

// commitAccountFill writes the real account side of a fill: the position, the reclassification, the posting and
// the account cash of the event.
func (s *Store) commitAccountFill(tx *StoreTxn, currency, eventID string, atMS int64, fill ledger.AccountFill) error {
	if err := s.WriteActual(tx, fill.Actual); err != nil {
		return err
	}
	if err := s.reclassifyIn(tx, currency, eventID, fill.Reclassify, atMS); err != nil {
		return err
	}
	if err := s.Ledger(tx, fill.Entry); err != nil {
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
func DeriveFillIncrement(order ledger.StoredOrder, report ledger.FillReport, oldMode string) (fillIncrement, error) {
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

func (s *Store) feeCorrection(tx *StoreTxn, order ledger.StoredOrder, report ledger.FillReport, fee dnum.Dec) error {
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
		if err := s.WriteLot(tx, lot); err != nil {
			return err
		}
		if err := s.addCashIn(tx, currency, a.Strategy, part.Neg()); err != nil {
			return err
		}
		if err := s.addStrategyTotalsIn(tx, currency, a.Strategy, part, dnum.Zero); err != nil {
			return err
		}
		if err := s.Ledger(tx, ledger.LedgerEntry{EventID: report.EventID, Kind: "FeeCorrection", Strategy: a.Strategy, Lot: a.Lot, CashDelta: part.Neg(), Fee: part, AtMS: report.AtMS}); err != nil {
			return err
		}
		allocated = allocated.Add(part)
	}
	residual := fee.Sub(allocated)
	if !residual.IsZero() {
		if err := s.addCashIn(tx, currency, "", residual.Neg()); err != nil {
			return err
		}
		if err := s.Ledger(tx, ledger.LedgerEntry{EventID: report.EventID, Kind: "FeeResidual", CashDelta: residual.Neg(), Fee: residual, AtMS: report.AtMS}); err != nil {
			return err
		}
	}
	actual, err := s.ActualPosition(tx, order.Intent.Instrument)
	if err != nil {
		return err
	}
	actual.Fees = actual.Fees.Add(fee)
	if err := s.WriteActual(tx, actual); err != nil {
		return err
	}
	if err := tx.Repo.SetOrderFee(order.Intent.ID, order.ReportedFee.Add(fee)); err != nil {
		return err
	}
	if err := s.Ledger(tx, ledger.LedgerEntry{EventID: report.EventID, Kind: "RealAccountFeeCorrection", CashDelta: fee.Neg(), Fee: fee, AtMS: report.AtMS}); err != nil {
		return err
	}
	return s.commitEventCash(tx, report.EventID, currency, fee.Neg(), nil)
}

// offCashIncrement is what the report adds to the order's fee paid in another asset. Cumulative totals keep a
// highwater beside the Book records of the order.
func (s *Store) offCashIncrement(tx *StoreTxn, report ledger.FillReport) (dnum.Dec, error) {
	// a cumulative total only grows, so a report without any has nothing to add and costs no read
	offCash := report.OffCash()
	if !report.Cumulative || offCash.IsZero() {
		return offCash, nil
	}
	k := &storeBookBackend{s: s, tx: tx}
	var seen dnum.Dec
	if _, err := k.read(offCashPrefix+report.OrderID, &seen); err != nil {
		return dnum.Zero, err
	}
	return offCash.Sub(seen), k.write(offCashPrefix+report.OrderID, offCash)
}

const offCashPrefix = "feeoff/"

// returnOffCashFee books back the part of a fee charged in another asset. The fill has already charged the whole
// fee to the strategies and to the account cash, but the venue took no settlement currency for this part: the
// account cash is restored and the unassigned balance, which holds the asset spent, is credited.
func (s *Store) returnOffCashFee(tx *StoreTxn, eventID, currency string, amount dnum.Dec, atMS int64) error {
	if amount.IsZero() {
		return nil
	}
	if err := s.addCashIn(tx, currency, "", amount); err != nil {
		return err
	}
	if err := s.Ledger(tx, ledger.LedgerEntry{EventID: eventID, Kind: "RealAccountFeeAsset", CashDelta: amount, AtMS: atMS}); err != nil {
		return err
	}
	return s.commitEventCash(tx, eventID, currency, amount, nil)
}

func (s *Store) ApplyCashEvent(ctx context.Context, event ledger.CashEvent) (bool, error) {
	if !ledger.CanonicalID(event.ID) || event.AtMS < 0 || len(event.Postings) == 0 {
		return false, errors.New("execution: invalid cash event")
	}
	currency := event.Currency
	if currency == "" {
		currency = s.Key.SettlementDomain
	}
	sum := dnum.Zero
	seen := make(map[ledger.StrategyID]bool)
	for _, p := range event.Postings {
		if seen[p.Strategy] || p.Strategy != "" && !ledger.CanonicalID(string(p.Strategy)) {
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
	case ledger.CapitalTransfer:
		if !event.AccountDelta.IsZero() || len(event.Postings) < 2 {
			return false, errors.New("execution: capital transfer requires a conserving counterparty")
		}
	case ledger.ExternalCashChange, ledger.Liquidation:
		if len(event.Postings) != 1 || event.Postings[0].Strategy != "" {
			return false, errors.New("execution: external cash must remain unassigned")
		}
		v := true
		freeze = &v
	case ledger.Fee, ledger.Funding:
	case ledger.Reconciliation: // cash reconciliation alone does not unfreeze unknown positions/orders
	default:
		return false, errors.New("execution: unsupported cash event kind")
	}
	body, err := ledger.Payload(event)
	if err != nil {
		return false, err
	}
	applied := false
	err = s.Commit(ctx, func(tx *StoreTxn) error {
		fresh, err := s.RecordEvent(tx, event.ID, string(event.Kind), body)
		if err != nil || !fresh {
			return err
		}
		for _, p := range event.Postings {
			if err := s.addCashIn(tx, currency, p.Strategy, p.Amount); err != nil {
				return err
			}
			fee := dnum.Zero
			if event.Kind == ledger.Fee {
				fee = p.Amount.Neg()
			}
			funding := dnum.Zero
			if event.Kind == ledger.Funding {
				funding = p.Amount
			}
			if err := s.addStrategyTotalsIn(tx, currency, p.Strategy, fee, funding); err != nil {
				return err
			}
			if err := s.Ledger(tx, ledger.LedgerEntry{EventID: event.ID, Kind: string(event.Kind), Strategy: p.Strategy, CashDelta: p.Amount, Fee: fee, AtMS: event.AtMS}); err != nil {
				return err
			}
		}
		if freeze != nil {
			if err := noteRiskFreeze(tx, event.ID, event.Detail, event.AtMS); err != nil {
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

func (s *Store) Snapshot(ctx context.Context) (ledger.AccountSnapshot, error) {
	snapshot := ledger.AccountSnapshot{SyntheticStrategyCash: make(map[ledger.StrategyID]dnum.Dec)}
	err := s.ReadRecord(ctx, func(tx *StoreTxn) error {
		row, err := tx.Repo.AccountRow()
		if err != nil {
			return err
		}
		snapshot.AccountSettledCash, snapshot.UnassignedCash, snapshot.PnLReclassification = row.Cash, row.Unassigned, row.PnLReclassification
		snapshot.RiskFrozen, snapshot.Checkpoint = row.Frozen, row.Checkpoint
		lift, err := riskLiftIn(tx)
		if err != nil {
			return err
		}
		snapshot.RiskLifts = &lift.Count
		cashes, err := tx.Repo.StrategyCashes()
		if err != nil {
			return err
		}
		for _, c := range cashes {
			snapshot.SyntheticStrategyCash[c.Strategy] = c.Cash
		}
		bodies, err := tx.Repo.ActiveLots()
		if err != nil {
			return err
		}
		for _, body := range bodies {
			var lot ledger.VirtualLot
			if err := json.Unmarshal([]byte(body), &lot); err != nil {
				return err
			}
			snapshot.Lots = append(snapshot.Lots, lot)
		}
		ids, err := tx.Repo.ActiveOrderIDs()
		if err != nil {
			return err
		}
		for _, id := range ids {
			order, err := s.ReadOrder(ctx, tx, id)
			if err != nil {
				return err
			}
			snapshot.Orders = append(snapshot.Orders, order)
		}
		bodies, err = tx.Repo.ActualPositions()
		if err != nil {
			return err
		}
		for _, body := range bodies {
			var position ledger.VirtualLot
			if err := json.Unmarshal([]byte(body), &position); err != nil {
				return err
			}
			snapshot.ActualPositions = append(snapshot.ActualPositions, position)
		}
		// Committed terminal zero positions remain durable history, but have no
		// valuation exposure and must not demand subsequent trading quotes.
		activePositions := snapshot.ActualPositions[:0]
		for _, position := range snapshot.ActualPositions {
			if !position.Open() {
				kind, _, err := tx.Repo.Event(TerminalID(position.Instrument))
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
		bodies, err = tx.Repo.ExternalPositions()
		if err != nil {
			return err
		}
		for _, body := range bodies {
			var lot ledger.VirtualLot
			if err := json.Unmarshal([]byte(body), &lot); err != nil {
				return err
			}
			snapshot.ExternalPositions = append(snapshot.ExternalPositions, lot)
		}
		return s.snapshotCurrencies(tx, &snapshot)
	})
	return snapshot, err
}
