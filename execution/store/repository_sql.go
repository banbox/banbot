package store

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"sync"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)


// stmtCache holds the fixed statements of the SQLite repository prepared on the database handle. The pool has
// a single connection that a transaction owns, so a statement first used inside a transaction runs on a
// transaction-scoped prepare and is only noted; fill prepares the noted ones between transactions, and later
// transactions bind them to their connection (sql.Tx.StmtContext).
type stmtCache struct {
	db      *sql.DB
	mu      sync.Mutex
	m       map[string]*sql.Stmt
	missing map[string]struct{}
}


func (c *stmtCache) lookup(query string) (*sql.Stmt, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.m[query]
	if !ok {
		if c.missing == nil {
			c.missing = make(map[string]struct{})
		}
		c.missing[query] = struct{}{}
	}
	return st, ok
}


// fill prepares the statements noted by lookup; it must run while no transaction holds the connection.
func (c *stmtCache) fill(ctx context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for q := range c.missing {
		delete(c.missing, q)
		if st, err := c.db.PrepareContext(context.WithoutCancel(ctx), q); err == nil {
			if c.m == nil {
				c.m = make(map[string]*sql.Stmt)
			}
			c.m[q] = st
		}
	}
}


func (c *stmtCache) close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var err error
	for q, st := range c.m {
		err = errors.Join(err, st.Close())
		delete(c.m, q)
	}
	return err
}


// sqlRepo implements repository over one SQLite transaction (or the read-only connection pool).
type sqlRepo struct {
	ctx     context.Context
	bg      context.Context // ctx detached from cancellation, built once: statements run detached (see exec)
	account string
	tx      *sql.Tx // nil: reads go to the pool
	cache   *stmtCache
	bound   map[string]*sql.Stmt
}


func newSQLRepo(ctx context.Context, tx *sql.Tx, cache *stmtCache, account string) *sqlRepo {
	return &sqlRepo{ctx: ctx, bg: context.WithoutCancel(ctx), account: account, tx: tx, cache: cache}
}


func (r *sqlRepo) stmt(query string) (*sql.Stmt, error) {
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	if r.cache == nil { // one-off maintenance transaction: statements live and die with it
		return r.tx.PrepareContext(r.bg, query)
	}
	st, ok := r.cache.lookup(query)
	if r.tx == nil { // pool read: no connection is held, prepare directly
		if !ok {
			r.cache.fill(r.ctx)
			st, ok = r.cache.lookup(query)
		}
		if !ok {
			return nil, errors.New("execution: statement unavailable")
		}
		return st, nil
	}
	if b, hit := r.bound[query]; hit {
		return b, nil
	}
	var b *sql.Stmt
	var err error
	if ok {
		b = r.tx.StmtContext(r.bg, st)
	} else if b, err = r.tx.PrepareContext(r.bg, query); err != nil {
		return nil, err
	}
	if r.bound == nil {
		r.bound = make(map[string]*sql.Stmt)
	}
	r.bound[query] = b
	return b, nil
}


func (r *sqlRepo) exec(query string, args ...any) error {
	st, err := r.stmt(query)
	if err != nil {
		return err
	}
	// modernc v1.39.1 can lose newly created driver rows when context cancellation races a statement's
	// return; statements run detached from the caller context and observe cancellation afterwards.
	if _, err = st.ExecContext(r.bg, args...); err != nil {
		return canceledRead(r.ctx, err)
	}
	return r.ctx.Err()
}


func (r *sqlRepo) row(query string, args []any, dest ...any) error {
	st, err := r.stmt(query)
	if err != nil {
		return err
	}
	if err := st.QueryRowContext(r.bg, args...).Scan(dest...); err != nil {
		return canceledRead(r.ctx, err)
	}
	return r.ctx.Err()
}


// each runs a query and calls scan for every row; scan reads the row through its own typed Scan call.
func (r *sqlRepo) each(query string, args []any, scan func(*sql.Rows) error) error {
	st, err := r.stmt(query)
	if err != nil {
		return err
	}
	rows, err := st.QueryContext(r.bg, args...)
	if err != nil {
		return canceledRead(r.ctx, err)
	}
	defer rows.Close()
	for rows.Next() {
		if r.ctx.Err() != nil {
			break
		}
		if err := scan(rows); err != nil {
			return canceledRead(r.ctx, err)
		}
	}
	return errors.Join(rows.Err(), r.ctx.Err())
}


func (r *sqlRepo) strings(query string, args ...any) ([]string, error) {
	var out []string
	err := r.each(query, args, func(rows *sql.Rows) error {
		var s string
		if err := rows.Scan(&s); err != nil {
			return err
		}
		out = append(out, s)
		return nil
	})
	return out, err
}


func (r *sqlRepo) text(query string, args ...any) (string, error) {
	var s string
	err := r.row(query, args, &s)
	return s, err
}


func (r *sqlRepo) count(query string, args ...any) (int64, error) {
	var n int64
	err := r.row(query, args, &n)
	return n, err
}


func (r *sqlRepo) dec(query string, args ...any) (dnum.Dec, error) {
	var s string
	if err := r.row(query, args, &s); err != nil {
		return dnum.Zero, err
	}
	return dnum.NewFromString(s)
}


func (r *sqlRepo) decs(texts ...string) ([]dnum.Dec, error) {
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


// Statements whose index use is pinned by TestSQLiteActiveAndTailQueriesUseHistoryIndexes.
const (
	SqlActiveLots      = "SELECT payload FROM exec_lot WHERE account=? AND quantity<>0 ORDER BY strategy,id"
	SqlCommittedEvents = "SELECT id,kind,checkpoint,payload FROM exec_event WHERE account=? AND checkpoint>? ORDER BY checkpoint LIMIT ?"
)


func parseGeneration(s string) (uint64, error) { return strconv.ParseUint(s, 10, 64) }


// ---- account

func (r *sqlRepo) AccountRow() (accountRow, error) {
	var a accountRow
	var cash, unassigned, reclass string
	if err := r.row("SELECT cash,unassigned,pnl_reclassification,frozen,checkpoint FROM exec_account WHERE account=?", []any{r.account}, &cash, &unassigned, &reclass, &a.Frozen, &a.Checkpoint); err != nil {
		return a, err
	}
	d, err := r.decs(cash, unassigned, reclass)
	if err != nil {
		return a, err
	}
	a.Cash, a.Unassigned, a.PnLReclassification = d[0], d[1], d[2]
	return a, nil
}

func (r *sqlRepo) AccountCash() (dnum.Dec, error) {
	return r.dec("SELECT cash FROM exec_account WHERE account=?", r.account)
}

func (r *sqlRepo) SetAccountCash(cash dnum.Dec) error {
	return r.exec("UPDATE exec_account SET cash=?,checkpoint=checkpoint+1 WHERE account=?", cash.String(), r.account)
}

func (r *sqlRepo) UnassignedCash() (dnum.Dec, error) {
	return r.dec("SELECT unassigned FROM exec_account WHERE account=?", r.account)
}

func (r *sqlRepo) SetUnassignedCash(cash dnum.Dec) error {
	return r.exec("UPDATE exec_account SET unassigned=? WHERE account=?", cash.String(), r.account)
}

func (r *sqlRepo) PnLReclassification() (dnum.Dec, error) {
	return r.dec("SELECT pnl_reclassification FROM exec_account WHERE account=?", r.account)
}

func (r *sqlRepo) SetPnLReclassification(amount dnum.Dec) error {
	return r.exec("UPDATE exec_account SET pnl_reclassification=? WHERE account=?", amount.String(), r.account)
}

func (r *sqlRepo) AccountFrozen() (bool, error) {
	var frozen bool
	err := r.row("SELECT frozen FROM exec_account WHERE account=?", []any{r.account}, &frozen)
	return frozen, err
}

func (r *sqlRepo) SetAccountFrozen(frozen bool) error {
	return r.exec("UPDATE exec_account SET frozen=? WHERE account=?", frozen, r.account)
}

func (r *sqlRepo) AccountCheckpoint() (int64, error) {
	return r.count("SELECT checkpoint FROM exec_account WHERE account=?", r.account)
}

func (r *sqlRepo) AccountGenesis() (accountRow, error) {
	var a accountRow
	var cash, unassigned, reclass string
	if err := r.row("SELECT cash,unassigned,pnl_reclassification,checkpoint FROM exec_account WHERE account=?", []any{r.account}, &cash, &unassigned, &reclass, &a.Checkpoint); err != nil {
		return a, err
	}
	d, err := r.decs(cash, unassigned, reclass)
	if err != nil {
		return a, err
	}
	a.Cash, a.Unassigned, a.PnLReclassification = d[0], d[1], d[2]
	return a, nil
}

func (r *sqlRepo) SetAccountGenesis(cash, unassigned, reclassification dnum.Dec) error {
	return r.exec("UPDATE exec_account SET cash=?,unassigned=?,pnl_reclassification=? WHERE account=?", cash.String(), unassigned.String(), reclassification.String(), r.account)
}


// ---- strategies

func (r *sqlRepo) StrategyCash(strategy ledger.StrategyID) (dnum.Dec, error) {
	return r.dec("SELECT cash FROM exec_strategy WHERE account=? AND strategy=?", r.account, string(strategy))
}

func (r *sqlRepo) PutStrategyCash(strategy ledger.StrategyID, cash dnum.Dec) error {
	return r.exec("INSERT INTO exec_strategy(account,strategy,cash) VALUES(?,?,?) ON CONFLICT(account,strategy) DO UPDATE SET cash=excluded.cash", r.account, string(strategy), cash.String())
}

func (r *sqlRepo) EnsureStrategy(strategy ledger.StrategyID, cash dnum.Dec) error {
	return r.exec("INSERT OR IGNORE INTO exec_strategy(account,strategy,cash) VALUES(?,?,?)", r.account, string(strategy), cash.String())
}

func (r *sqlRepo) InsertStrategy(strategy ledger.StrategyID, cash dnum.Dec) error {
	return r.exec("INSERT INTO exec_strategy(account,strategy,cash) VALUES(?,?,?)", r.account, string(strategy), cash.String())
}

func (r *sqlRepo) StrategyCashes() ([]strategyCashRow, error) {
	var out []strategyCashRow
	err := r.each("SELECT strategy,cash FROM exec_strategy WHERE account=? ORDER BY strategy", []any{r.account}, func(rows *sql.Rows) error {
		var row strategyCashRow
		var cash string
		if err := rows.Scan(&row.Strategy, &cash); err != nil {
			return err
		}
		var err error
		if row.Cash, err = dnum.NewFromString(cash); err != nil {
			return err
		}
		out = append(out, row)
		return nil
	})
	return out, err
}

func (r *sqlRepo) StrategyTotals(strategy ledger.StrategyID) (dnum.Dec, dnum.Dec, error) {
	var fees, funding string
	if err := r.row("SELECT fees,funding FROM exec_strategy WHERE account=? AND strategy=?", []any{r.account, string(strategy)}, &fees, &funding); err != nil {
		return dnum.Zero, dnum.Zero, err
	}
	d, err := r.decs(fees, funding)
	if err != nil {
		return dnum.Zero, dnum.Zero, err
	}
	return d[0], d[1], nil
}

func (r *sqlRepo) SetStrategyTotals(strategy ledger.StrategyID, fees, funding dnum.Dec) error {
	return r.exec("UPDATE exec_strategy SET fees=?,funding=? WHERE account=? AND strategy=?", fees.String(), funding.String(), r.account, string(strategy))
}


// ---- orders

func (r *sqlRepo) Order(id string) (orderRow, error) {
	var o orderRow
	var state, fee, cost, generation string
	if err := r.row("SELECT payload,client_id,exchange_id,state,filled,fee,cost,attempt,generation FROM exec_order WHERE account=? AND id=?", []any{r.account, id}, &o.Payload, &o.ClientID, &o.ExchangeID, &state, &o.Filled, &fee, &cost, &o.Attempt, &generation); err != nil {
		return o, err
	}
	o.State = ledger.RealOrderState(state)
	d, err := r.decs(fee, cost)
	if err != nil {
		return o, err
	}
	o.Fee, o.Cost = d[0], d[1]
	o.Generation, err = parseGeneration(generation)
	return o, err
}

func (r *sqlRepo) OrderDefinition(id string) (string, error) {
	return r.text("SELECT payload FROM exec_order WHERE account=? AND id=?", r.account, id)
}

func (r *sqlRepo) InsertOrder(id, planID, payload, clientID string, state ledger.RealOrderState) error {
	return r.exec("INSERT INTO exec_order(account,id,plan_id,payload,client_id,state) VALUES(?,?,?,?,?,?)", r.account, id, planID, bindPayload(payload), clientID, string(state))
}

func (r *sqlRepo) InsertImportedOrder(o importedOrderRow) error {
	return r.exec("INSERT INTO exec_order(account,id,plan_id,payload,client_id,exchange_id,state,filled,fee,cost,report_mode,attempt,generation) VALUES(?,?,?,?,?,?,?,?,?,?,'cumulative',?,?)",
		r.account, o.ID, o.PlanID, bindPayload(o.Payload), o.ClientID, o.ExchangeID, string(o.State), o.Filled, o.Fee.String(), o.Cost.String(), o.Attempt, strconv.FormatUint(o.Generation, 10))
}

func (r *sqlRepo) SetOrderState(id string, state ledger.RealOrderState) error {
	return r.exec("UPDATE exec_order SET state=? WHERE account=? AND id=?", string(state), r.account, id)
}

func (r *sqlRepo) SetOrderAttempt(id string, attempt int64, generation string) error {
	return r.exec("UPDATE exec_order SET attempt=?,generation=? WHERE account=? AND id=?", attempt, generation, r.account, id)
}

func (r *sqlRepo) SetOrderExchangeID(id, exchangeID string) error {
	return r.exec("UPDATE exec_order SET exchange_id=? WHERE account=? AND id=?", exchangeID, r.account, id)
}

func (r *sqlRepo) OrderReportMode(id string) (string, error) {
	return r.text("SELECT report_mode FROM exec_order WHERE account=? AND id=?", r.account, id)
}

func (r *sqlRepo) SetOrderReportMode(id, mode string) error {
	return r.exec("UPDATE exec_order SET report_mode=? WHERE account=? AND id=?", mode, r.account, id)
}

func (r *sqlRepo) SetFillHighwater(id string, filled int64, fee, cost dnum.Dec, mode string) error {
	return r.exec("UPDATE exec_order SET filled=?,fee=?,cost=?,report_mode=? WHERE account=? AND id=?", filled, fee.String(), cost.String(), mode, r.account, id)
}

func (r *sqlRepo) SetOrderFee(id string, fee dnum.Dec) error {
	return r.exec("UPDATE exec_order SET fee=? WHERE account=? AND id=?", fee.String(), r.account, id)
}

func (r *sqlRepo) FindVenueOrder(clientID, exchangeID string) (string, error) {
	return r.text("SELECT id FROM exec_order WHERE account=? AND ((?<>'' AND client_id=?) OR (?<>'' AND exchange_id=?)) ORDER BY id LIMIT 1", r.account, clientID, clientID, exchangeID, exchangeID)
}

func (r *sqlRepo) ActiveOrderIDs() ([]string, error) {
	return r.strings("SELECT id FROM exec_order WHERE account=? AND state IN ('Prepared','Sending','Unknown','Acknowledged','Partial','CancelPending') ORDER BY id", r.account)
}

func (r *sqlRepo) OrderIDsByState(state ledger.RealOrderState) ([]string, error) {
	return r.strings("SELECT id FROM exec_order WHERE account=? AND state=?", r.account, string(state))
}

func (r *sqlRepo) PlanOrderIDs(planID string) ([]string, error) {
	return r.strings("SELECT id FROM exec_order WHERE account=? AND plan_id=? ORDER BY id", r.account, planID)
}

func (r *sqlRepo) CountUncertainOrders() (int64, error) {
	return r.count("SELECT count(*) FROM exec_order WHERE account=? AND state IN (?,?,?)", r.account, string(ledger.OrderUnknown), string(ledger.OrderSending), string(ledger.OrderCancelPending))
}

func (r *sqlRepo) RecoveryOrderIDs(after string, limit int) ([]string, error) {
	return r.strings("SELECT id FROM exec_order WHERE account=? AND id>? AND (attempt>0 OR exchange_id<>'') ORDER BY id LIMIT ?", r.account, after, limit)
}


// ---- allocations

func (r *sqlRepo) AllocationFilled(orderID, id string) (int64, error) {
	return r.count("SELECT filled FROM exec_allocation WHERE account=? AND order_id=? AND id=?", r.account, orderID, id)
}

func (r *sqlRepo) AddAllocationFilled(orderID, id string, units int64) error {
	return r.exec("UPDATE exec_allocation SET filled=filled+? WHERE account=? AND order_id=? AND id=?", units, r.account, orderID, id)
}

func (r *sqlRepo) InsertAllocation(a AllocationRow) error {
	return r.exec("INSERT INTO exec_allocation(account,order_id,id,intent_id,strategy,lot,steps) VALUES(?,?,?,?,?,?,?)", r.account, a.OrderID, a.ID, a.IntentID, string(a.Strategy), string(a.Lot), a.Steps)
}

func (r *sqlRepo) InsertImportedAllocation(a AllocationRow) error {
	return r.exec("INSERT INTO exec_allocation(account,order_id,id,intent_id,strategy,lot,steps,filled) VALUES(?,?,?,?,?,?,?,?)", r.account, a.OrderID, a.ID, a.IntentID, string(a.Strategy), string(a.Lot), a.Steps, a.Filled)
}

func (r *sqlRepo) InsertInternalAllocation(eventID, intentID string, steps int64) error {
	return r.exec("INSERT INTO exec_internal_allocation(account,event_id,intent_id,steps) VALUES(?,?,?,?)", r.account, eventID, intentID, steps)
}

func (r *sqlRepo) IntentFilled(intentID string) (int64, error) {
	return r.count("SELECT COALESCE((SELECT sum(filled) FROM exec_allocation WHERE account=? AND intent_id=?),0)+COALESCE((SELECT sum(steps) FROM exec_internal_allocation WHERE account=? AND intent_id=?),0)", r.account, intentID, r.account, intentID)
}

func (r *sqlRepo) IntentReserved(intentID string) (int64, error) {
	return r.count("SELECT COALESCE(sum(a.steps-a.filled),0) FROM exec_allocation a JOIN exec_order o ON o.account=a.account AND o.id=a.order_id WHERE a.account=? AND a.intent_id=? AND o.state NOT IN ('Canceled','Rejected','Filled')", r.account, intentID)
}

func (r *sqlRepo) IntentConsumed(intentID string) (int64, error) {
	return r.count("SELECT COALESCE((SELECT sum(CASE WHEN o.state IN ('Canceled','Rejected') THEN a.filled ELSE a.steps END) FROM exec_allocation a JOIN exec_order o ON o.account=a.account AND o.id=a.order_id WHERE a.account=? AND a.intent_id=?),0)+COALESCE((SELECT sum(steps) FROM exec_internal_allocation WHERE account=? AND intent_id=?),0)", r.account, intentID, r.account, intentID)
}

func (r *sqlRepo) AllocatedSteps(intentID string) (int64, error) {
	return r.count("SELECT COALESCE(sum(steps),0) FROM exec_allocation WHERE account=? AND intent_id=?", r.account, intentID)
}


// ---- lots and positions

func (r *sqlRepo) Lot(strategy ledger.StrategyID, id ledger.VirtualLotID) (string, error) {
	return r.text("SELECT payload FROM exec_lot WHERE account=? AND strategy=? AND id=?", r.account, string(strategy), string(id))
}

func (r *sqlRepo) PutLot(strategy ledger.StrategyID, id ledger.VirtualLotID, quantity int64, payload string) error {
	return r.exec("INSERT INTO exec_lot(account,strategy,id,quantity,payload) VALUES(?,?,?,?,?) ON CONFLICT(account,strategy,id) DO UPDATE SET quantity=excluded.quantity,payload=excluded.payload", r.account, string(strategy), string(id), quantity, payload)
}

func (r *sqlRepo) InsertLot(strategy ledger.StrategyID, id ledger.VirtualLotID, quantity int64, payload string) error {
	return r.exec("INSERT INTO exec_lot(account,strategy,id,quantity,payload) VALUES(?,?,?,?,?)", r.account, string(strategy), string(id), quantity, payload)
}

func (r *sqlRepo) ActiveLots() ([]string, error) {
	return r.strings(SqlActiveLots, r.account)
}

func (r *sqlRepo) LotEntryAt(strategy ledger.StrategyID, lot ledger.VirtualLotID, buy bool) (int64, error) {
	if buy {
		return r.count("SELECT COALESCE(max(at_ms),0) FROM exec_ledger WHERE account=? AND strategy=? AND lot=? AND kind IN ('ExchangeFill','InternalFill','ExternalAttribution') AND quantity>0", r.account, string(strategy), string(lot))
	}
	return r.count("SELECT COALESCE(max(at_ms),0) FROM exec_ledger WHERE account=? AND strategy=? AND lot=? AND kind IN ('ExchangeFill','InternalFill','ExternalAttribution') AND quantity<0", r.account, string(strategy), string(lot))
}

func (r *sqlRepo) LotEntrySteps(strategy ledger.StrategyID, lot ledger.VirtualLotID, buy bool) (int64, error) {
	if buy {
		return r.count("SELECT COALESCE(sum(quantity),0) FROM exec_ledger WHERE account=? AND strategy=? AND lot=? AND kind IN ('ExchangeFill','InternalFill','ExternalAttribution') AND quantity>0", r.account, string(strategy), string(lot))
	}
	return r.count("SELECT COALESCE(sum(-quantity),0) FROM exec_ledger WHERE account=? AND strategy=? AND lot=? AND kind IN ('ExchangeFill','InternalFill','ExternalAttribution') AND quantity<0", r.account, string(strategy), string(lot))
}

func (r *sqlRepo) ActualPosition(instrument string) (string, error) {
	return r.text("SELECT payload FROM exec_position WHERE account=? AND instrument=?", r.account, instrument)
}

func (r *sqlRepo) PutActualPosition(instrument, payload string) error {
	return r.exec("INSERT INTO exec_position(account,instrument,payload) VALUES(?,?,?) ON CONFLICT(account,instrument) DO UPDATE SET payload=excluded.payload", r.account, instrument, payload)
}

func (r *sqlRepo) InsertActualPosition(instrument, payload string) error {
	return r.exec("INSERT INTO exec_position(account,instrument,payload) VALUES(?,?,?)", r.account, instrument, payload)
}

func (r *sqlRepo) ActualPositions() ([]string, error) {
	return r.strings("SELECT payload FROM exec_position WHERE account=? ORDER BY instrument", r.account)
}

func (r *sqlRepo) ExternalPosition(instrument string) (string, error) {
	return r.text("SELECT payload FROM exec_external_position WHERE account=? AND instrument=?", r.account, instrument)
}

func (r *sqlRepo) PutExternalPosition(instrument string, quantity int64, payload string) error {
	return r.exec("INSERT INTO exec_external_position(account,instrument,quantity,payload) VALUES(?,?,?,?) ON CONFLICT(account,instrument) DO UPDATE SET quantity=excluded.quantity,payload=excluded.payload", r.account, instrument, quantity, payload)
}

func (r *sqlRepo) ExternalPositions() ([]string, error) {
	return r.strings("SELECT payload FROM exec_external_position WHERE account=? ORDER BY instrument", r.account)
}

func (r *sqlRepo) CountExternalPositions() (int64, error) {
	return r.count("SELECT count(*) FROM exec_external_position WHERE account=? AND quantity<>0", r.account)
}


// ---- events

func (r *sqlRepo) Event(id string) (string, string, error) {
	var kind, payload string
	err := r.row("SELECT kind,payload FROM exec_event WHERE account=? AND id=?", []any{r.account, id}, &kind, &payload)
	return kind, payload, err
}

func (r *sqlRepo) InsertEvent(id, kind, payload string) error {
	return r.InsertOrderEvent(id, kind, payload, "")
}

func (r *sqlRepo) InsertOrderEvent(id, kind, payload, orderID string) error {
	return r.exec("INSERT INTO exec_event(account,id,kind,payload,order_id) VALUES(?,?,?,?,?)", r.account, id, kind, bindPayload(payload), orderID)
}

func (r *sqlRepo) StampEventCheckpoint(id string) error {
	return r.exec("UPDATE exec_event SET checkpoint=(SELECT checkpoint FROM exec_account WHERE account=?) WHERE account=? AND id=?", r.account, r.account, id)
}

func (r *sqlRepo) AttemptEvents(orderID string) ([]string, error) {
	return r.strings("SELECT payload FROM exec_event WHERE account=? AND kind='OrderAttempt' AND json_extract(payload,'$.OrderID')=? ORDER BY checkpoint", r.account, orderID)
}

func (r *sqlRepo) CommittedEvents(after int64, limit int) ([]eventRow, error) {
	var out []eventRow
	err := r.each(SqlCommittedEvents, []any{r.account, after, limit}, func(rows *sql.Rows) error {
		var e eventRow
		if err := rows.Scan(&e.ID, &e.Kind, &e.Checkpoint, &e.Payload); err != nil {
			return err
		}
		out = append(out, e)
		return nil
	})
	return out, err
}

func (r *sqlRepo) InsertPosting(p PostingRow) error {
	return r.exec("INSERT INTO exec_ledger(account,event_id,kind,strategy,lot,quantity,cash,fee,realized,at_ms) VALUES(?,?,?,?,?,?,?,?,?,?)", r.account, p.EventID, p.Kind, string(p.Strategy), string(p.Lot), p.Quantity, p.Cash.String(), p.Fee.String(), p.Realized.String(), p.AtMS)
}

func (r *sqlRepo) EventPostings(eventID string) ([]PostingRow, error) {
	var out []PostingRow
	err := r.each("SELECT id,kind,strategy,lot,quantity,cash,fee,realized,at_ms FROM exec_ledger WHERE account=? AND event_id=? ORDER BY id", []any{r.account, eventID}, func(rows *sql.Rows) error {
		p := PostingRow{EventID: eventID}
		var cash, fee, realized string
		if err := rows.Scan(&p.ID, &p.Kind, &p.Strategy, &p.Lot, &p.Quantity, &cash, &fee, &realized, &p.AtMS); err != nil {
			return err
		}
		d, err := r.decs(cash, fee, realized)
		if err != nil {
			return err
		}
		p.Cash, p.Fee, p.Realized = d[0], d[1], d[2]
		out = append(out, p)
		return nil
	})
	return out, err
}


// ---- checkpoints

func (r *sqlRepo) StrategyCheckpoint(strategy ledger.StrategyID, name string) (string, error) {
	return r.text("SELECT payload FROM exec_checkpoint WHERE account=? AND kind='strategy' AND strategy=? AND name=?", r.account, string(strategy), name)
}

func (r *sqlRepo) PutStrategyCheckpoint(strategy ledger.StrategyID, name, payload string) error {
	return r.exec("INSERT INTO exec_checkpoint(account,kind,strategy,name,payload) VALUES(?,'strategy',?,?,?) ON CONFLICT(account,kind,strategy,name) DO UPDATE SET payload=excluded.payload", r.account, string(strategy), name, payload)
}

func (r *sqlRepo) StrategyCheckpointPage(strategy ledger.StrategyID, prefix, after string, limit int) ([]checkpointRow, error) {
	var out []checkpointRow
	err := r.each("SELECT name,payload FROM exec_checkpoint WHERE account=?1 AND kind='strategy' AND strategy=?2 AND name>?4 AND name>=?3 AND substr(name,1,length(?3))=?3 ORDER BY name LIMIT ?5", []any{r.account, string(strategy), prefix, after, limit}, func(rows *sql.Rows) error {
		var c checkpointRow
		if err := rows.Scan(&c.Name, &c.Payload); err != nil {
			return err
		}
		out = append(out, c)
		return nil
	})
	return out, err
}

func (r *sqlRepo) Projection(name string) (int64, error) {
	return r.count("SELECT checkpoint FROM exec_checkpoint WHERE account=? AND kind='projection' AND strategy='' AND name=?", r.account, name)
}

func (r *sqlRepo) PutProjection(name string, checkpoint int64) error {
	return r.exec("INSERT INTO exec_checkpoint(account,kind,strategy,name,checkpoint) VALUES(?,'projection','',?,?) ON CONFLICT(account,kind,strategy,name) DO UPDATE SET checkpoint=excluded.checkpoint", r.account, name, checkpoint)
}


// ---- plans

func (r *sqlRepo) Plan(id string) (string, error) {
	return r.text("SELECT payload FROM exec_plan WHERE account=? AND id=?", r.account, id)
}

func (r *sqlRepo) LatestPlan() (string, error) {
	return r.text("SELECT payload FROM exec_plan WHERE account=? ORDER BY sequence DESC LIMIT 1", r.account)
}

func (r *sqlRepo) PlanSequence() (int64, error) {
	return r.count("SELECT COALESCE(max(sequence),-1) FROM exec_plan WHERE account=?", r.account)
}

func (r *sqlRepo) InsertPlan(id string, sequence int64, payload string) error {
	return r.exec("INSERT INTO exec_plan(account,id,sequence,payload) VALUES(?,?,?,?)", r.account, id, sequence, payload)
}

func (r *sqlRepo) Intent(id string) (string, error) {
	return r.text("SELECT payload FROM exec_virtual_intent WHERE account=? AND id=?", r.account, id)
}

func (r *sqlRepo) IntentRuntime(id string) (string, error) {
	return r.text("SELECT COALESCE(runtime_payload,payload) FROM exec_virtual_intent WHERE account=? AND id=?", r.account, id)
}

func (r *sqlRepo) PlanIntent(planID, intentID string) (string, error) {
	return r.text("SELECT v.payload FROM exec_virtual_intent v JOIN exec_plan_intent p ON p.account=v.account AND p.intent_id=v.id WHERE v.account=? AND v.id=? AND p.plan_id=?", r.account, intentID, planID)
}

func (r *sqlRepo) PlanIntentRuntime(planID, intentID string) (string, error) {
	return r.text("SELECT COALESCE(runtime_payload,payload) FROM exec_virtual_intent WHERE account=? AND id=? AND EXISTS(SELECT 1 FROM exec_plan_intent WHERE account=? AND plan_id=? AND intent_id=?)", r.account, intentID, r.account, planID, intentID)
}

func (r *sqlRepo) EnsureIntent(id, planID, payload, runtime string) error {
	return r.exec("INSERT OR IGNORE INTO exec_virtual_intent(account,id,plan_id,payload,runtime_payload) VALUES(?,?,?,?,?)", r.account, id, planID, payload, runtime)
}

func (r *sqlRepo) SetIntentRuntime(id, runtime string) error {
	return r.exec("UPDATE exec_virtual_intent SET runtime_payload=? WHERE account=? AND id=?", runtime, r.account, id)
}

func (r *sqlRepo) InsertPlanMembership(planID, intentID string) error {
	return r.exec("INSERT INTO exec_plan_intent(account,plan_id,intent_id) VALUES(?,?,?)", r.account, planID, intentID)
}


// ---- migrations

func (r *sqlRepo) TableExists(name string) (bool, error) {
	n, err := r.count("SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?", name)
	return n != 0, err
}

func (r *sqlRepo) Migration(id string) (migrationRow, error) {
	var m migrationRow
	err := r.row("SELECT id,source_hash,source_version,schema_version,state FROM exec_migration WHERE account=? AND id=?", []any{r.account, id}, &m.ID, &m.SourceHash, &m.SourceVersion, &m.SchemaVersion, &m.State)
	return m, err
}

func (r *sqlRepo) CountMigrations() (int64, error) {
	return r.count("SELECT count(*) FROM exec_migration WHERE account=?", r.account)
}

func (r *sqlRepo) CountPendingMigrations() (int64, error) {
	return r.count("SELECT count(*) FROM exec_migration WHERE account=? AND state='pending'", r.account)
}

func (r *sqlRepo) CountMigrationDestination() (int64, error) {
	a := r.account
	return r.count("SELECT (SELECT count(*) FROM exec_plan WHERE account=?)+(SELECT count(*) FROM exec_lot WHERE account=?)+(SELECT count(*) FROM exec_position WHERE account=?)+(SELECT count(*) FROM exec_strategy WHERE account=?)+(SELECT count(*) FROM exec_event WHERE account=?)+(SELECT count(*) FROM exec_checkpoint WHERE account=? AND kind='strategy' AND strategy NOT IN ('account-risk','account-book'))+(SELECT count(*) FROM exec_external_position WHERE account=?)", a, a, a, a, a, a, a)
}

func (r *sqlRepo) InsertMigration(m migrationRow, payload string) error {
	return r.exec("INSERT INTO exec_migration(account,id,source_hash,source_version,schema_version,state,payload) VALUES(?,?,?,?,?,'pending',?)", r.account, m.ID, m.SourceHash, m.SourceVersion, m.SchemaVersion, payload)
}

func (r *sqlRepo) FinishMigration(id string) error {
	return r.exec("UPDATE exec_migration SET state='ready' WHERE account=? AND id=?", r.account, id)
}

func (r *sqlRepo) LegacySource(strategy ledger.StrategyID, lot ledger.VirtualLotID) (string, error) {
	return r.text("SELECT payload FROM exec_legacy_source WHERE account=? AND strategy=? AND lot=?", r.account, string(strategy), string(lot))
}

func (r *sqlRepo) InsertLegacySource(migrationID string, strategy ledger.StrategyID, lot ledger.VirtualLotID, payload string) error {
	return r.exec("INSERT INTO exec_legacy_source(account,migration_id,strategy,lot,payload) VALUES(?,?,?,?,?)", r.account, migrationID, string(strategy), string(lot), payload)
}
