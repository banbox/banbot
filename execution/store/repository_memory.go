package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"strings"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)


// memRepo implements repository over process-local records for one transaction. Staged changes are journaled
// in undo and rolled back on error; changed records optionally reach the cold history file on commit
// (storage_history.go). Domain validation of references and uniqueness lives in validateRecord.
type memRepo struct {
	memory    *memoryState
	ctx       context.Context
	account   string
	undo      []func()
	changed   map[historyRecordKey]bool
	recordErr error
}


func (m *memRepo) lookup(kind recordKind, a, b string) (memoryRecord, error) {
	if err := m.ctx.Err(); err != nil {
		return memoryRecord{}, err
	}
	r, ok := m.memoryRecord(kind, MemoryKey{m.account, a, b})
	if m.recordErr != nil {
		return r, m.recordErr
	}
	if !ok {
		return r, sql.ErrNoRows
	}
	return r, nil
}


func (m *memRepo) put(kind recordKind, r memoryRecord, conflict recordConflict, update func(*memoryRecord)) error {
	if err := m.ctx.Err(); err != nil {
		return err
	}
	r.Account = m.account
	err := m.putRecord(kind, r, conflict, update)
	if err == nil {
		err = m.recordErr
	}
	return err
}


func (m *memRepo) update(kind recordKind, a, b string, update func(*memoryRecord)) error {
	if err := m.ctx.Err(); err != nil {
		return err
	}
	err := m.updateRecord(kind, MemoryKey{m.account, a, b}, update)
	if err == nil {
		err = m.recordErr
	}
	return err
}


func (m *memRepo) mine(r memoryRecord) bool { return r.Account == m.account }


func (m *memRepo) list(kind recordKind, pred func(memoryRecord) bool) ([]memoryRecord, error) {
	if err := m.ctx.Err(); err != nil {
		return nil, err
	}
	rs := m.selectRecords(kind, func(r memoryRecord) bool { return m.mine(r) && pred(r) })
	return rs, m.recordErr
}


func (m *memRepo) text(kind recordKind, a, b string, pick func(memoryRecord) string) (string, error) {
	r, err := m.lookup(kind, a, b)
	if err != nil {
		return "", err
	}
	return pick(r), nil
}


func payloadOf(r memoryRecord) string { return r.Payload }


func (m *memRepo) account1() (memoryRecord, error) { return m.lookup(recordsAccount, "", "") }


func parseDecs(texts ...string) ([]dnum.Dec, error) {
	out := make([]dnum.Dec, len(texts))
	for i, t := range texts {
		d, err := dnum.NewFromString(t)
		if err != nil {
			return nil, err
		}
		out[i] = d
	}
	return out, nil
}


// ---- account

func (m *memRepo) AccountRow() (accountRow, error) {
	r, err := m.account1()
	if err != nil {
		return accountRow{}, err
	}
	d, err := parseDecs(r.Cash, r.Unassigned, r.PnlReclassification)
	if err != nil {
		return accountRow{}, err
	}
	return accountRow{Cash: d[0], Unassigned: d[1], PnLReclassification: d[2], Frozen: r.Frozen, Checkpoint: r.Checkpoint}, nil
}

func (m *memRepo) AccountGenesis() (accountRow, error) {
	a, err := m.AccountRow()
	a.Frozen = false
	return a, err
}

func (m *memRepo) AccountCash() (dnum.Dec, error) {
	r, err := m.account1()
	if err != nil {
		return dnum.Zero, err
	}
	return dnum.NewFromString(r.Cash)
}

func (m *memRepo) SetAccountCash(cash dnum.Dec) error {
	return m.update(recordsAccount, "", "", func(r *memoryRecord) { r.Cash = cash.String(); r.Checkpoint++ })
}

func (m *memRepo) UnassignedCash() (dnum.Dec, error) {
	r, err := m.account1()
	if err != nil {
		return dnum.Zero, err
	}
	return dnum.NewFromString(r.Unassigned)
}

func (m *memRepo) SetUnassignedCash(cash dnum.Dec) error {
	return m.update(recordsAccount, "", "", func(r *memoryRecord) { r.Unassigned = cash.String() })
}

func (m *memRepo) PnLReclassification() (dnum.Dec, error) {
	r, err := m.account1()
	if err != nil {
		return dnum.Zero, err
	}
	return dnum.NewFromString(r.PnlReclassification)
}

func (m *memRepo) SetPnLReclassification(amount dnum.Dec) error {
	return m.update(recordsAccount, "", "", func(r *memoryRecord) { r.PnlReclassification = amount.String() })
}

func (m *memRepo) AccountFrozen() (bool, error) {
	r, err := m.account1()
	return r.Frozen, err
}

func (m *memRepo) SetAccountFrozen(frozen bool) error {
	return m.update(recordsAccount, "", "", func(r *memoryRecord) { r.Frozen = frozen })
}

func (m *memRepo) AccountCheckpoint() (int64, error) {
	r, err := m.account1()
	return r.Checkpoint, err
}

func (m *memRepo) SetAccountGenesis(cash, unassigned, reclassification dnum.Dec) error {
	return m.update(recordsAccount, "", "", func(r *memoryRecord) {
		r.Cash, r.Unassigned, r.PnlReclassification = cash.String(), unassigned.String(), reclassification.String()
	})
}


// ---- strategies

func (m *memRepo) StrategyCash(strategy ledger.StrategyID) (dnum.Dec, error) {
	r, err := m.lookup(recordsStrategy, string(strategy), "")
	if err != nil {
		return dnum.Zero, err
	}
	return dnum.NewFromString(r.Cash)
}

func (m *memRepo) PutStrategyCash(strategy ledger.StrategyID, cash dnum.Dec) error {
	r := memoryRecord{Strategy: string(strategy), Cash: cash.String()}
	return m.put(recordsStrategy, r, replaceRecord, func(old *memoryRecord) { old.Cash = r.Cash })
}

func (m *memRepo) EnsureStrategy(strategy ledger.StrategyID, cash dnum.Dec) error {
	return m.put(recordsStrategy, memoryRecord{Strategy: string(strategy), Cash: cash.String()}, ignoreRecord, nil)
}

func (m *memRepo) InsertStrategy(strategy ledger.StrategyID, cash dnum.Dec) error {
	return m.put(recordsStrategy, memoryRecord{Strategy: string(strategy), Cash: cash.String()}, insertRecord, nil)
}

func (m *memRepo) StrategyCashes() ([]strategyCashRow, error) {
	rs, err := m.list(recordsStrategy, func(memoryRecord) bool { return true })
	if err != nil {
		return nil, err
	}
	sort.Slice(rs, func(i, j int) bool { return rs[i].Strategy < rs[j].Strategy })
	out := make([]strategyCashRow, 0, len(rs))
	for _, r := range rs {
		cash, err := dnum.NewFromString(r.Cash)
		if err != nil {
			return nil, err
		}
		out = append(out, strategyCashRow{Strategy: ledger.StrategyID(r.Strategy), Cash: cash})
	}
	return out, nil
}

func (m *memRepo) StrategyTotals(strategy ledger.StrategyID) (dnum.Dec, dnum.Dec, error) {
	r, err := m.lookup(recordsStrategy, string(strategy), "")
	if err != nil {
		return dnum.Zero, dnum.Zero, err
	}
	d, err := parseDecs(r.Fees, r.Funding)
	if err != nil {
		return dnum.Zero, dnum.Zero, err
	}
	return d[0], d[1], nil
}

func (m *memRepo) SetStrategyTotals(strategy ledger.StrategyID, fees, funding dnum.Dec) error {
	return m.update(recordsStrategy, string(strategy), "", func(r *memoryRecord) { r.Fees, r.Funding = fees.String(), funding.String() })
}


// ---- orders

func (m *memRepo) Order(id string) (orderRow, error) {
	r, err := m.lookup(recordsOrder, id, "")
	if err != nil {
		return orderRow{}, err
	}
	d, err := parseDecs(r.Fee, r.Cost)
	if err != nil {
		return orderRow{}, err
	}
	gen, err := strconv.ParseUint(r.Generation, 10, 64)
	if err != nil {
		return orderRow{}, err
	}
	return orderRow{Payload: r.Payload, ClientID: r.ClientId, ExchangeID: r.ExchangeId, State: ledger.RealOrderState(r.State), Filled: r.Filled, Fee: d[0], Cost: d[1], Attempt: r.Attempt, Generation: gen}, nil
}

func (m *memRepo) OrderDefinition(id string) (string, error) {
	return m.text(recordsOrder, id, "", payloadOf)
}

func (m *memRepo) InsertOrder(id, planID, payload, clientID string, state ledger.RealOrderState) error {
	return m.put(recordsOrder, memoryRecord{ID: id, PlanId: planID, Payload: payload, ClientId: clientID, State: string(state)}, insertRecord, nil)
}

func (m *memRepo) InsertImportedOrder(o importedOrderRow) error {
	return m.put(recordsOrder, memoryRecord{ID: o.ID, PlanId: o.PlanID, Payload: o.Payload, ClientId: o.ClientID, ExchangeId: o.ExchangeID, State: string(o.State),
		Filled: o.Filled, Fee: o.Fee.String(), Cost: o.Cost.String(), ReportMode: "cumulative", Attempt: o.Attempt, Generation: strconv.FormatUint(o.Generation, 10)}, insertRecord, nil)
}

func (m *memRepo) SetOrderState(id string, state ledger.RealOrderState) error {
	return m.update(recordsOrder, id, "", func(r *memoryRecord) { r.State = string(state) })
}

func (m *memRepo) SetOrderAttempt(id string, attempt int64, generation string) error {
	return m.update(recordsOrder, id, "", func(r *memoryRecord) { r.Attempt, r.Generation = attempt, generation })
}

func (m *memRepo) SetOrderExchangeID(id, exchangeID string) error {
	return m.update(recordsOrder, id, "", func(r *memoryRecord) { r.ExchangeId = exchangeID })
}

func (m *memRepo) OrderReportMode(id string) (string, error) {
	return m.text(recordsOrder, id, "", func(r memoryRecord) string { return r.ReportMode })
}

func (m *memRepo) SetOrderReportMode(id, mode string) error {
	return m.update(recordsOrder, id, "", func(r *memoryRecord) { r.ReportMode = mode })
}

func (m *memRepo) SetFillHighwater(id string, filled int64, fee, cost dnum.Dec, mode string) error {
	return m.update(recordsOrder, id, "", func(r *memoryRecord) {
		r.Filled, r.Fee, r.Cost, r.ReportMode = filled, fee.String(), cost.String(), mode
	})
}

func (m *memRepo) SetOrderFee(id string, fee dnum.Dec) error {
	return m.update(recordsOrder, id, "", func(r *memoryRecord) { r.Fee = fee.String() })
}

func (m *memRepo) FindVenueOrder(clientID, exchangeID string) (string, error) {
	match := func(r memoryRecord) bool {
		return m.mine(r) && (clientID != "" && r.ClientId == clientID || exchangeID != "" && r.ExchangeId == exchangeID)
	}
	if err := m.ctx.Err(); err != nil {
		return "", err
	}
	rs := m.selectRecordsWhere(recordsOrder, " AND ((?<>'' AND client=?) OR (?<>'' AND exchange=?))", []any{clientID, clientID, exchangeID, exchangeID}, match)
	if m.recordErr != nil {
		return "", m.recordErr
	}
	if len(rs) == 0 {
		return "", sql.ErrNoRows
	}
	first := rs[0].ID
	for _, r := range rs[1:] {
		first = min(first, r.ID)
	}
	return first, nil
}

func (m *memRepo) activeOrders(pred func(memoryRecord) bool) ([]string, error) {
	if err := m.ctx.Err(); err != nil {
		return nil, err
	}
	rs := m.activeRecords(recordsOrder, m.memory.activeOrders, func(r memoryRecord) bool { return m.mine(r) && pred(r) })
	ids := make([]string, len(rs))
	for i, r := range rs {
		ids[i] = r.ID
	}
	sort.Strings(ids)
	return ids, m.recordErr
}

func (m *memRepo) ActiveOrderIDs() ([]string, error) {
	return m.activeOrders(func(r memoryRecord) bool {
		return r.State == "Prepared" || r.State == "Sending" || r.State == "Unknown" || r.State == "Acknowledged" || r.State == "Partial" || r.State == "CancelPending"
	})
}

func (m *memRepo) OrderIDsByState(state ledger.RealOrderState) ([]string, error) {
	return m.activeOrders(func(r memoryRecord) bool { return r.State == string(state) })
}

func (m *memRepo) PlanOrderIDs(planID string) ([]string, error) {
	if err := m.ctx.Err(); err != nil {
		return nil, err
	}
	rs := m.selectRecordsWhere(recordsOrder, " AND plan=?", []any{planID}, func(r memoryRecord) bool { return m.mine(r) && r.PlanId == planID })
	ids := make([]string, len(rs))
	for i, r := range rs {
		ids[i] = r.ID
	}
	sort.Strings(ids)
	return ids, m.recordErr
}

func (m *memRepo) CountUncertainOrders() (int64, error) {
	if err := m.ctx.Err(); err != nil {
		return 0, err
	}
	rs := m.activeRecords(recordsOrder, m.memory.activeOrders, func(r memoryRecord) bool {
		return m.mine(r) && (r.State == string(ledger.OrderUnknown) || r.State == string(ledger.OrderSending) || r.State == string(ledger.OrderCancelPending))
	})
	return int64(len(rs)), m.recordErr
}

func (m *memRepo) RecoveryOrderIDs(after string, limit int) ([]string, error) {
	if err := m.ctx.Err(); err != nil {
		return nil, err
	}
	var ids []string
	add := func(r memoryRecord) {
		if !m.mine(r) || r.ID <= after || r.Attempt == 0 && r.ExchangeId == "" {
			return
		}
		index := sort.SearchStrings(ids, r.ID)
		if index == limit {
			return
		}
		if len(ids) < limit {
			ids = append(ids, "")
		}
		copy(ids[index+1:], ids[index:])
		ids[index] = r.ID
	}
	for _, r := range m.memory.Records[recordsOrder] {
		add(r)
	}
	m.visitHistory(recordsOrder, " AND k1>? AND (json_extract(body,'$.Attempt')>0 OR exchange<>'') ORDER BY k1 LIMIT ?", []any{after, limit}, add)
	return ids, m.recordErr
}


// ---- allocations

func (m *memRepo) AllocationFilled(orderID, id string) (int64, error) {
	r, err := m.lookup(recordsAllocation, orderID, id)
	return r.Filled, err
}

func (m *memRepo) AddAllocationFilled(orderID, id string, units int64) error {
	return m.update(recordsAllocation, orderID, id, func(r *memoryRecord) { r.Filled += units })
}

func (m *memRepo) InsertAllocation(a AllocationRow) error {
	return m.put(recordsAllocation, memoryRecord{OrderId: a.OrderID, ID: a.ID, IntentId: a.IntentID, Strategy: string(a.Strategy), Lot: string(a.Lot), Steps: a.Steps}, insertRecord, nil)
}

func (m *memRepo) InsertImportedAllocation(a AllocationRow) error {
	return m.put(recordsAllocation, memoryRecord{OrderId: a.OrderID, ID: a.ID, IntentId: a.IntentID, Strategy: string(a.Strategy), Lot: string(a.Lot), Steps: a.Steps, Filled: a.Filled}, insertRecord, nil)
}

func (m *memRepo) InsertInternalAllocation(eventID, intentID string, steps int64) error {
	return m.put(recordsInternalAllocation, memoryRecord{EventId: eventID, IntentId: intentID, Steps: steps}, insertRecord, nil)
}


type intentSum uint8


const (
	sumFilled intentSum = iota
	sumReserved
	sumConsumed
	sumAllocated
)


func (m *memRepo) intentSteps(intentID string, mode intentSum) (int64, error) {
	if err := m.ctx.Err(); err != nil {
		return 0, err
	}
	var total int64
	for _, r := range m.indexedRecords(recordsAllocation, m.memory.allocationsByIntent, MemoryKey{m.account, intentID, ""}) {
		if r.Account != m.account || r.IntentId != intentID {
			continue
		}
		order, ok := m.memoryRecord(recordsOrder, MemoryKey{r.Account, r.OrderId, ""})
		if !ok {
			return 0, errors.New("execution: allocation missing order")
		}
		var addition int64
		switch mode {
		case sumFilled:
			addition = r.Filled
		case sumReserved:
			if !TerminalOrder(order.State) {
				addition = r.Steps - r.Filled
			}
		case sumConsumed:
			if order.State == "Canceled" || order.State == "Rejected" {
				addition = r.Filled
			} else {
				addition = r.Steps
			}
		case sumAllocated:
			addition = r.Steps
		}
		var err error
		if total, err = ledger.CheckedSteps(total, addition); err != nil {
			return 0, err
		}
	}
	if mode == sumFilled || mode == sumConsumed {
		for _, r := range m.indexedRecords(recordsInternalAllocation, m.memory.internalByIntent, MemoryKey{m.account, intentID, ""}) {
			if r.Account == m.account && r.IntentId == intentID {
				var err error
				if total, err = ledger.CheckedSteps(total, r.Steps); err != nil {
					return 0, err
				}
			}
		}
	}
	return total, m.recordErr
}

func (m *memRepo) IntentFilled(intentID string) (int64, error) {
	return m.intentSteps(intentID, sumFilled)
}

func (m *memRepo) IntentReserved(intentID string) (int64, error) {
	return m.intentSteps(intentID, sumReserved)
}

func (m *memRepo) IntentConsumed(intentID string) (int64, error) {
	return m.intentSteps(intentID, sumConsumed)
}

func (m *memRepo) AllocatedSteps(intentID string) (int64, error) {
	return m.intentSteps(intentID, sumAllocated)
}


// ---- lots and positions

func (m *memRepo) Lot(strategy ledger.StrategyID, id ledger.VirtualLotID) (string, error) {
	return m.text(recordsLot, string(strategy), string(id), payloadOf)
}

func (m *memRepo) PutLot(strategy ledger.StrategyID, id ledger.VirtualLotID, quantity int64, payload string) error {
	r := memoryRecord{Strategy: string(strategy), ID: string(id), Quantity: quantity, Payload: payload}
	return m.put(recordsLot, r, replaceRecord, func(old *memoryRecord) { old.Quantity, old.Payload = quantity, payload })
}

func (m *memRepo) InsertLot(strategy ledger.StrategyID, id ledger.VirtualLotID, quantity int64, payload string) error {
	return m.put(recordsLot, memoryRecord{Strategy: string(strategy), ID: string(id), Quantity: quantity, Payload: payload}, insertRecord, nil)
}

func (m *memRepo) ActiveLots() ([]string, error) {
	if err := m.ctx.Err(); err != nil {
		return nil, err
	}
	rs := m.activeRecords(recordsLot, m.memory.ActiveLots, func(r memoryRecord) bool { return m.mine(r) && r.Quantity != 0 })
	sort.Slice(rs, func(i, j int) bool {
		if rs[i].Strategy != rs[j].Strategy {
			return rs[i].Strategy < rs[j].Strategy
		}
		return rs[i].ID < rs[j].ID
	})
	out := make([]string, len(rs))
	for i, r := range rs {
		out[i] = r.Payload
	}
	return out, m.recordErr
}

func (m *memRepo) entryFills(strategy ledger.StrategyID, lot ledger.VirtualLotID, buy bool, observe func(memoryRecord) error) error {
	if err := m.ctx.Err(); err != nil {
		return err
	}
	var failed error
	visit := func(r memoryRecord) {
		if failed != nil || r.Kind != "ExchangeFill" && r.Kind != "InternalFill" && r.Kind != "ExternalAttribution" {
			return
		}
		if buy && r.Quantity > 0 || !buy && r.Quantity < 0 {
			failed = observe(r)
		}
	}
	for _, key := range m.memory.postingsByLot[MemoryKey{m.account, string(strategy), string(lot)}] {
		visit(m.memory.Records[recordsLedger][key])
	}
	m.visitHistory(recordsLedger, " AND strategy=? AND lot=? AND event_type IN ('ExchangeFill','InternalFill','ExternalAttribution')", []any{string(strategy), string(lot)}, visit)
	if failed != nil {
		return failed
	}
	return m.recordErr
}

func (m *memRepo) LotEntryAt(strategy ledger.StrategyID, lot ledger.VirtualLotID, buy bool) (int64, error) {
	var atMS int64
	err := m.entryFills(strategy, lot, buy, func(r memoryRecord) error { atMS = max(atMS, r.AtMs); return nil })
	return atMS, err
}

func (m *memRepo) LotEntrySteps(strategy ledger.StrategyID, lot ledger.VirtualLotID, buy bool) (int64, error) {
	var total int64
	err := m.entryFills(strategy, lot, buy, func(r memoryRecord) (err error) { total, err = ledger.CheckedSteps(total, ledger.AbsSteps(r.Quantity)); return })
	return total, err
}

func (m *memRepo) ActualPosition(instrument string) (string, error) {
	return m.text(recordsPosition, instrument, "", payloadOf)
}

func (m *memRepo) PutActualPosition(instrument, payload string) error {
	r := memoryRecord{Instrument: instrument, Payload: payload}
	return m.put(recordsPosition, r, replaceRecord, func(old *memoryRecord) { old.Payload = payload })
}

func (m *memRepo) InsertActualPosition(instrument, payload string) error {
	return m.put(recordsPosition, memoryRecord{Instrument: instrument, Payload: payload}, insertRecord, nil)
}

func (m *memRepo) payloadsByInstrument(kind recordKind) ([]string, error) {
	rs, err := m.list(kind, func(memoryRecord) bool { return true })
	if err != nil {
		return nil, err
	}
	sort.Slice(rs, func(i, j int) bool { return rs[i].Instrument < rs[j].Instrument })
	out := make([]string, len(rs))
	for i, r := range rs {
		out[i] = r.Payload
	}
	return out, nil
}

func (m *memRepo) ActualPositions() ([]string, error) { return m.payloadsByInstrument(recordsPosition) }

func (m *memRepo) ExternalPositions() ([]string, error) {
	return m.payloadsByInstrument(recordsExternalPosition)
}

func (m *memRepo) ExternalPosition(instrument string) (string, error) {
	return m.text(recordsExternalPosition, instrument, "", payloadOf)
}

func (m *memRepo) PutExternalPosition(instrument string, quantity int64, payload string) error {
	r := memoryRecord{Instrument: instrument, Quantity: quantity, Payload: payload}
	return m.put(recordsExternalPosition, r, replaceRecord, func(old *memoryRecord) { old.Quantity, old.Payload = quantity, payload })
}

func (m *memRepo) CountExternalPositions() (int64, error) {
	rs, err := m.list(recordsExternalPosition, func(r memoryRecord) bool { return r.Quantity != 0 })
	return int64(len(rs)), err
}


// ---- events

func (m *memRepo) Event(id string) (string, string, error) {
	r, err := m.lookup(RecordsEvent, id, "")
	return r.Kind, r.Payload, err
}

func (m *memRepo) InsertOrderEvent(id, kind, payload, _ string) error {
	return m.InsertEvent(id, kind, payload)
}

func (m *memRepo) InsertEvent(id, kind, payload string) error {
	r := memoryRecord{ID: id, Kind: kind, Payload: payload}
	if kind == "OrderAttempt" {
		var attempt ledger.OrderAttempt
		if err := json.Unmarshal([]byte(payload), &attempt); err != nil {
			return err
		}
		r.OrderId = attempt.OrderID
	}
	return m.put(RecordsEvent, r, insertRecord, nil)
}

func (m *memRepo) StampEventCheckpoint(id string) error {
	account := m.memory.Records[recordsAccount][MemoryKey{m.account, "", ""}]
	return m.update(RecordsEvent, id, "", func(r *memoryRecord) { r.Checkpoint = account.Checkpoint })
}

func (m *memRepo) AttemptEvents(orderID string) ([]string, error) {
	if err := m.ctx.Err(); err != nil {
		return nil, err
	}
	rs := m.selectRecordsWhere(RecordsEvent, " AND event_type=? AND order_id=?", []any{"OrderAttempt", orderID}, func(r memoryRecord) bool {
		return m.mine(r) && r.Kind == "OrderAttempt" && r.OrderId == orderID
	})
	sort.Slice(rs, func(i, j int) bool { return rs[i].Checkpoint < rs[j].Checkpoint })
	out := make([]string, len(rs))
	for i, r := range rs {
		out[i] = r.Payload
	}
	return out, m.recordErr
}

func (m *memRepo) CommittedEvents(after int64, limit int) ([]eventRow, error) {
	if err := m.ctx.Err(); err != nil {
		return nil, err
	}
	account := m.memory.Records[recordsAccount][MemoryKey{m.account, "", ""}]
	out := make([]eventRow, 0)
	for checkpoint := after + 1; checkpoint <= account.Checkpoint && len(out) < limit; checkpoint++ {
		id, present := m.memory.eventCheckpoints[checkpoint]
		if !present {
			id = m.historyIndex(RecordsEvent, "checkpoint", checkpoint)
			present = id != ""
		}
		if m.recordErr != nil {
			return nil, m.recordErr
		}
		if !present {
			continue
		}
		r, _ := m.memoryRecord(RecordsEvent, MemoryKey{m.account, id, ""})
		if m.recordErr != nil {
			return nil, m.recordErr
		}
		out = append(out, eventRow{ID: r.ID, Kind: r.Kind, Checkpoint: r.Checkpoint, Payload: r.Payload})
	}
	return out, nil
}

func (m *memRepo) InsertPosting(p PostingRow) error {
	return m.put(recordsLedger, memoryRecord{EventId: p.EventID, Kind: p.Kind, Strategy: string(p.Strategy), Lot: string(p.Lot), Quantity: p.Quantity,
		Cash: p.Cash.String(), Fee: p.Fee.String(), Realized: p.Realized.String(), AtMs: p.AtMS}, insertRecord, nil)
}

func (m *memRepo) EventPostings(eventID string) ([]PostingRow, error) {
	if err := m.ctx.Err(); err != nil {
		return nil, err
	}
	rs := m.indexedRecords(recordsLedger, m.memory.postingsByEvent, MemoryKey{m.account, eventID, ""})
	if m.recordErr != nil {
		return nil, m.recordErr
	}
	sort.Slice(rs, func(i, j int) bool { return rs[i].PostingID < rs[j].PostingID })
	out := make([]PostingRow, 0, len(rs))
	for _, r := range rs {
		d, err := parseDecs(r.Cash, r.Fee, r.Realized)
		if err != nil {
			return nil, err
		}
		out = append(out, PostingRow{ID: r.PostingID, EventID: eventID, Kind: r.Kind, Strategy: ledger.StrategyID(r.Strategy), Lot: ledger.VirtualLotID(r.Lot), Quantity: r.Quantity, Cash: d[0], Fee: d[1], Realized: d[2], AtMS: r.AtMs})
	}
	return out, nil
}


// ---- checkpoints

func (m *memRepo) StrategyCheckpoint(strategy ledger.StrategyID, name string) (string, error) {
	return m.text(recordsCheckpoint, "strategy:"+string(strategy), name, payloadOf)
}

func (m *memRepo) PutStrategyCheckpoint(strategy ledger.StrategyID, name, payload string) error {
	r := memoryRecord{Kind: "strategy", Strategy: string(strategy), Name: name, Payload: payload}
	return m.put(recordsCheckpoint, r, replaceRecord, func(old *memoryRecord) { old.Payload = payload })
}

func (m *memRepo) StrategyCheckpointPage(strategy ledger.StrategyID, prefix, after string, limit int) ([]checkpointRow, error) {
	if err := m.ctx.Err(); err != nil {
		return nil, err
	}
	// Keep at most one page while merging staged hot and indexed cold rows.
	var records []memoryRecord
	add := func(r memoryRecord) {
		if !m.mine(r) || r.Kind != "strategy" || r.Strategy != string(strategy) || r.Name <= after || !strings.HasPrefix(r.Name, prefix) {
			return
		}
		index := sort.Search(len(records), func(i int) bool { return records[i].Name >= r.Name })
		if index == limit {
			return
		}
		if len(records) < limit {
			records = append(records, memoryRecord{})
		}
		copy(records[index+1:], records[index:])
		records[index] = r
	}
	for _, r := range m.memory.Records[recordsCheckpoint] {
		add(r)
	}
	m.visitHistory(recordsCheckpoint, " AND k1=? AND k2>? AND k2>=? AND substr(k2,1,length(?))=? ORDER BY k2 LIMIT ?", []any{"strategy:" + string(strategy), after, prefix, prefix, prefix, limit}, add)
	out := make([]checkpointRow, len(records))
	for i, r := range records {
		out[i] = checkpointRow{Name: r.Name, Payload: r.Payload}
	}
	return out, m.recordErr
}

func (m *memRepo) Projection(name string) (int64, error) {
	r, err := m.lookup(recordsCheckpoint, "projection:", name)
	return r.Checkpoint, err
}

func (m *memRepo) PutProjection(name string, checkpoint int64) error {
	r := memoryRecord{Kind: "projection", Name: name, Checkpoint: checkpoint}
	return m.put(recordsCheckpoint, r, replaceRecord, func(old *memoryRecord) { old.Checkpoint = checkpoint })
}


// ---- plans

func (m *memRepo) Plan(id string) (string, error) { return m.text(recordsPlan, id, "", payloadOf) }

func (m *memRepo) LatestPlan() (string, error) {
	return m.text(recordsPlan, m.memory.latestPlanID, "", payloadOf)
}

func (m *memRepo) PlanSequence() (int64, error) {
	if err := m.ctx.Err(); err != nil {
		return 0, err
	}
	return m.memory.latestSequence, nil
}

func (m *memRepo) InsertPlan(id string, sequence int64, payload string) error {
	return m.put(recordsPlan, memoryRecord{ID: id, Sequence: sequence, Payload: payload}, insertRecord, nil)
}

func (m *memRepo) Intent(id string) (string, error) {
	return m.text(recordsVirtualIntent, id, "", payloadOf)
}

func (m *memRepo) IntentRuntime(id string) (string, error) {
	return m.text(recordsVirtualIntent, id, "", memoryRecord.runtimeBody)
}

func (m *memRepo) member(planID, intentID string, pick func(memoryRecord) string) (string, error) {
	if _, err := m.lookup(recordsPlanIntent, planID, intentID); err != nil {
		return "", err
	}
	return m.text(recordsVirtualIntent, intentID, "", pick)
}

func (m *memRepo) PlanIntent(planID, intentID string) (string, error) {
	return m.member(planID, intentID, payloadOf)
}

func (m *memRepo) PlanIntentRuntime(planID, intentID string) (string, error) {
	return m.member(planID, intentID, memoryRecord.runtimeBody)
}

func (m *memRepo) EnsureIntent(id, planID, payload, runtime string) error {
	return m.put(recordsVirtualIntent, memoryRecord{ID: id, PlanId: planID, Payload: payload, RuntimePayload: runtime}, ignoreRecord, nil)
}

func (m *memRepo) SetIntentRuntime(id, runtime string) error {
	return m.update(recordsVirtualIntent, id, "", func(r *memoryRecord) { r.RuntimePayload = runtime })
}

func (m *memRepo) InsertPlanMembership(planID, intentID string) error {
	return m.put(recordsPlanIntent, memoryRecord{PlanId: planID, IntentId: intentID}, insertRecord, nil)
}


// ---- migrations

func (m *memRepo) TableExists(string) (bool, error) { return m.memory.migrationEnabled, nil }

func (m *memRepo) Migration(id string) (migrationRow, error) {
	r, err := m.lookup(recordsMigration, id, "")
	return migrationRow{ID: r.ID, SourceHash: r.SourceHash, SourceVersion: r.SourceVersion, SchemaVersion: r.SchemaVersion, State: r.State}, err
}

func (m *memRepo) CountMigrations() (int64, error) {
	rs, err := m.list(recordsMigration, func(memoryRecord) bool { return true })
	return int64(len(rs)), err
}

func (m *memRepo) CountPendingMigrations() (int64, error) {
	rs, err := m.list(recordsMigration, func(r memoryRecord) bool { return r.State == "pending" })
	return int64(len(rs)), err
}

func (m *memRepo) CountMigrationDestination() (int64, error) {
	var total int64
	for _, kind := range []recordKind{recordsPlan, recordsLot, recordsPosition, recordsStrategy, RecordsEvent, recordsCheckpoint, recordsExternalPosition} {
		rs, err := m.list(kind, func(r memoryRecord) bool {
			return !(kind == recordsCheckpoint && (r.Kind != "strategy" || r.Strategy == "account-risk" || r.Strategy == bookStrategy))
		})
		if err != nil {
			return 0, err
		}
		total += int64(len(rs))
	}
	return total, nil
}

func (m *memRepo) InsertMigration(mig migrationRow, payload string) error {
	return m.put(recordsMigration, memoryRecord{ID: mig.ID, SourceHash: mig.SourceHash, SourceVersion: mig.SourceVersion, SchemaVersion: mig.SchemaVersion, State: "pending", Payload: payload}, insertRecord, nil)
}

func (m *memRepo) FinishMigration(id string) error {
	return m.update(recordsMigration, id, "", func(r *memoryRecord) { r.State = "ready" })
}

func (m *memRepo) LegacySource(strategy ledger.StrategyID, lot ledger.VirtualLotID) (string, error) {
	return m.text(recordsLegacySource, string(strategy), string(lot), payloadOf)
}

func (m *memRepo) InsertLegacySource(migrationID string, strategy ledger.StrategyID, lot ledger.VirtualLotID, payload string) error {
	return m.put(recordsLegacySource, memoryRecord{MigrationId: migrationID, Strategy: string(strategy), Lot: string(lot), Payload: payload}, insertRecord, nil)
}


// ---- paper archive (memory history only)

func (m *memRepo) ArchivePaperOrder(id, clientID, payload string) error {
	return m.put(recordsPaperOrder, memoryRecord{ID: id, ClientId: clientID, Payload: payload}, insertRecord, nil)
}

func (m *memRepo) PaperOrder(id, clientID string) (string, error) {
	if id == "" {
		id = m.historyIndex(recordsPaperOrder, "client", clientID)
	}
	if m.recordErr != nil {
		return "", m.recordErr
	}
	if id == "" {
		return "", sql.ErrNoRows
	}
	return m.text(recordsPaperOrder, id, "", payloadOf)
}
