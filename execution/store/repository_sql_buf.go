package store

import (
	"database/sql"
	"errors"
	"strconv"
	"strings"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// A fill touches the same few rows several times (the account cash and checkpoint once per event, the order
// row and its allocation by every state step and read-back, the strategy cash and totals, the Book records)
// and appends two ledger postings. Run statement by statement that is ~35 round trips through database/sql
// for one fill. A write transaction of the SQLite repository therefore keeps a txBuf: rows it has read stay
// in memory (read-through, written through by every setter of this repository), and writes to rows that are
// read back and rewritten (account cash and checkpoint, event checkpoint stamps, strategy rows, order rows,
// ledger postings, strategy checkpoints) are collected and written as one statement per table when the
// transaction ends, or earlier when a statement that could observe them runs.
//
// The invariants that keep this equivalent to the statement-by-statement memory repository:
//   - The buffer lives in one transaction's repository; a rolled-back transaction never wrote it.
//   - Every statement that is not explicitly independent of the buffered tables (bufferIndependent) flushes
//     the buffer first, so any read or write outside the cached accessors sees the same database state as
//     before.
//   - Nothing is acknowledged before the flush: Store.commit flushes before COMMIT, and persist-before-send is
//     decided by COMMIT, not by individual statements.
//   - A repository without a buffer (pool reads, one-off maintenance) settles after every call: it flushes
//     and drops its cache, which is the statement-by-statement behavior.
//
// A posting for an unknown event or a strategy checkpoint that is not JSON therefore fails the transaction at
// its flush rather than at the call; both abort the transaction either way.
const maxBatchRows = 16

type allocKey struct{ order, id string }

type ckptKey struct {
	strategy ledger.StrategyID
	name     string
}

type ckptRow struct {
	key     ckptKey
	payload string
}

type stampRow struct {
	id         string
	checkpoint int64
}

type acctBuf struct {
	loaded, dirty bool
	cash          dnum.Dec
	checkpoint    int64
}

type stratBuf struct {
	present bool // the row exists (in the database or created in this transaction)
	inDB    bool // the row exists in the database
	dirty   bool
	cash    dnum.Dec
	fees    dnum.Dec
	funding dnum.Dec
}

type orderBuf struct {
	row   orderRow
	mode  string
	dirty bool
}

type txBuf struct {
	acct     acctBuf
	stamps   []stampRow
	strat    map[ledger.StrategyID]*stratBuf
	orders   map[string]*orderBuf
	allocs   map[allocKey]int64
	postings []PostingRow
	ckpt     []ckptRow
	ckptAt   map[ckptKey]int
	pending  bool
}

// bufferIndependent reports the statements that neither read nor write any table the buffer defers; they run
// without flushing. Every other statement flushes first.
func bufferIndependent(query string) bool {
	switch query {
	case sqlEvent, sqlInsertEvent, sqlLot, sqlPutLot, sqlActualPosition, sqlPutActualPosition,
		sqlAllocationFilled, sqlAddAllocationFilled, sqlStrategyCheckpoint,
		sqlLoadAccount, sqlLoadStrategy, sqlLoadOrder:
		return true
	}
	return false
}

const (
	sqlEvent               = "SELECT kind,payload FROM exec_event WHERE account=? AND id=?"
	sqlInsertEvent         = "INSERT INTO exec_event(account,id,kind,payload,order_id) VALUES(?,?,?,?,?)"
	sqlLot                 = "SELECT payload FROM exec_lot WHERE account=? AND strategy=? AND id=?"
	sqlPutLot              = "INSERT INTO exec_lot(account,strategy,id,quantity,payload) VALUES(?,?,?,?,?) ON CONFLICT(account,strategy,id) DO UPDATE SET quantity=excluded.quantity,payload=excluded.payload"
	sqlActualPosition      = "SELECT payload FROM exec_position WHERE account=? AND instrument=?"
	sqlPutActualPosition   = "INSERT INTO exec_position(account,instrument,payload) VALUES(?,?,?) ON CONFLICT(account,instrument) DO UPDATE SET payload=excluded.payload"
	sqlAllocationFilled    = "SELECT filled FROM exec_allocation WHERE account=? AND order_id=? AND id=?"
	sqlAddAllocationFilled = "UPDATE exec_allocation SET filled=filled+? WHERE account=? AND order_id=? AND id=?"
	sqlStrategyCheckpoint  = "SELECT payload FROM exec_checkpoint WHERE account=? AND kind='strategy' AND strategy=? AND name=?"
	sqlLoadAccount         = "SELECT cash,checkpoint FROM exec_account WHERE account=?"
	sqlLoadStrategy        = "SELECT cash,fees,funding FROM exec_strategy WHERE account=? AND strategy=?"
	sqlLoadOrder           = "SELECT payload,client_id,exchange_id,state,filled,fee,cost,attempt,generation,report_mode FROM exec_order WHERE account=? AND id=?"

	sqlFlushAccount  = "UPDATE exec_account SET cash=?,checkpoint=? WHERE account=?"
	sqlFlushStrategy = "UPDATE exec_strategy SET cash=?,fees=?,funding=? WHERE account=? AND strategy=?"
	sqlNewStrategy   = "INSERT INTO exec_strategy(account,strategy,cash,fees,funding) VALUES(?,?,?,?,?)"
	sqlFlushOrder    = "UPDATE exec_order SET state=?,filled=?,fee=?,cost=?,report_mode=?,attempt=?,generation=?,exchange_id=? WHERE account=? AND id=?"
	sqlStampOne      = "UPDATE exec_event SET checkpoint=? WHERE account=? AND id=?"
)

// shape returns the statement text of a batched write of n rows. The texts are built once per store and
// arity; a one-off repository (no statement cache) builds them on demand.
func (c *stmtCache) shape(kind byte, n int, build func(n int) string) string {
	if c == nil {
		return build(n)
	}
	key := string(rune(kind)) + strconv.Itoa(n)
	c.mu.Lock()
	defer c.mu.Unlock()
	if q, ok := c.shapes[key]; ok {
		return q
	}
	if c.shapes == nil {
		c.shapes = make(map[string]string)
	}
	q := build(n)
	c.shapes[key] = q
	return q
}

func repeatRows(row string, n int) string {
	var b strings.Builder
	b.Grow(len(row)*n + n)
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(row)
	}
	return b.String()
}

func buildPostings(n int) string {
	return "INSERT INTO exec_ledger(account,event_id,kind,strategy,lot,quantity,cash,fee,realized,at_ms) VALUES" + repeatRows("(?,?,?,?,?,?,?,?,?,?)", n)
}

func buildCheckpoints(n int) string {
	return "INSERT INTO exec_checkpoint(account,kind,strategy,name,payload) VALUES" + repeatRows("(?,'strategy',?,?,?)", n) +
		" ON CONFLICT(account,kind,strategy,name) DO UPDATE SET payload=excluded.payload"
}

func buildStamps(n int) string {
	return "UPDATE exec_event SET checkpoint=CASE id" + strings.Repeat(" WHEN ? THEN ?", n) + " END WHERE account=? AND id IN (?" + strings.Repeat(",?", n-1) + ")"
}

// run executes a statement without the buffer guard (the buffer's own loads and flushes).
func (r *sqlRepo) runRaw(query string, args ...any) error {
	st, err := r.stmtRaw(query)
	if err != nil {
		return err
	}
	if _, err = st.ExecContext(r.bg, args...); err != nil {
		return canceledRead(r.ctx, err)
	}
	return r.ctx.Err()
}

func (r *sqlRepo) queryRaw(query string, args []any, dest ...any) error {
	st, err := r.stmtRaw(query)
	if err != nil {
		return err
	}
	if err := st.QueryRowContext(r.bg, args...).Scan(dest...); err != nil {
		return canceledRead(r.ctx, err)
	}
	return r.ctx.Err()
}

// settle ends a repository call: a buffered repository keeps what it collected, an unbuffered one writes it
// and forgets its cache. err is passed through so callers can `return r.settle(err)`.
func (r *sqlRepo) settle(err error) error {
	if r.buffered {
		return err
	}
	if ferr := r.flush(); err == nil {
		err = ferr
	}
	r.buf = txBuf{}
	return err
}

// flush writes everything the buffer deferred. It is called by Store.commit before COMMIT and by every
// statement that is not bufferIndependent.
func (r *sqlRepo) flush() error {
	b := &r.buf
	if !b.pending {
		return nil
	}
	b.pending = false
	if err := r.flushAccount(); err != nil {
		return err
	}
	if err := r.flushStamps(); err != nil {
		return err
	}
	for id, s := range b.strat {
		if !s.dirty {
			continue
		}
		var err error
		if s.inDB {
			err = r.runRaw(sqlFlushStrategy, s.cash.String(), s.fees.String(), s.funding.String(), r.account, string(id))
		} else {
			err = r.runRaw(sqlNewStrategy, r.account, string(id), s.cash.String(), s.fees.String(), s.funding.String())
		}
		if err != nil {
			return err
		}
		s.dirty, s.inDB = false, true
	}
	for id, o := range b.orders {
		if !o.dirty {
			continue
		}
		row := o.row
		if err := r.runRaw(sqlFlushOrder, string(row.State), row.Filled, row.Fee.String(), row.Cost.String(), o.mode, row.Attempt, strconv.FormatUint(row.Generation, 10), row.ExchangeID, r.account, id); err != nil {
			return err
		}
		o.dirty = false
	}
	if err := r.flushPostings(); err != nil {
		return err
	}
	return r.flushCheckpoints()
}

func (r *sqlRepo) flushAccount() error {
	a := &r.buf.acct
	if !a.dirty {
		return nil
	}
	a.dirty = false
	return r.runRaw(sqlFlushAccount, a.cash.String(), a.checkpoint, r.account)
}

func (r *sqlRepo) flushStamps() error {
	b := &r.buf
	for len(b.stamps) > 0 {
		n := min(len(b.stamps), maxBatchRows)
		rows := b.stamps[:n]
		var err error
		if n == 1 {
			err = r.runRaw(sqlStampOne, rows[0].checkpoint, r.account, rows[0].id)
		} else {
			args := make([]any, 0, 3*n+1)
			for _, s := range rows {
				args = append(args, s.id, s.checkpoint)
			}
			args = append(args, r.account)
			for _, s := range rows {
				args = append(args, s.id)
			}
			err = r.runRaw(r.cache.shape('s', n, buildStamps), args...)
		}
		if err != nil {
			return err
		}
		b.stamps = b.stamps[n:]
	}
	b.stamps = nil
	return nil
}

func (r *sqlRepo) flushPostings() error {
	b := &r.buf
	for len(b.postings) > 0 {
		n := min(len(b.postings), maxBatchRows)
		args := make([]any, 0, 10*n)
		for _, p := range b.postings[:n] {
			args = append(args, r.account, p.EventID, p.Kind, string(p.Strategy), string(p.Lot), p.Quantity, p.Cash.String(), p.Fee.String(), p.Realized.String(), p.AtMS)
		}
		if err := r.runRaw(r.cache.shape('p', n, buildPostings), args...); err != nil {
			return err
		}
		b.postings = b.postings[n:]
	}
	b.postings = nil
	return nil
}

func (r *sqlRepo) flushCheckpoints() error {
	b := &r.buf
	for len(b.ckpt) > 0 {
		n := min(len(b.ckpt), maxBatchRows)
		args := make([]any, 0, 4*n)
		for _, c := range b.ckpt[:n] {
			args = append(args, r.account, string(c.key.strategy), c.key.name, c.payload)
		}
		if err := r.runRaw(r.cache.shape('c', n, buildCheckpoints), args...); err != nil {
			return err
		}
		b.ckpt = b.ckpt[n:]
	}
	b.ckpt, b.ckptAt = nil, nil
	return nil
}

// ---- cached accessors

// account loads the cash and checkpoint of the account row once per transaction.
func (r *sqlRepo) accountBuf() (*acctBuf, error) {
	a := &r.buf.acct
	if a.loaded {
		return a, r.ctx.Err()
	}
	var cash string
	if err := r.queryRaw(sqlLoadAccount, []any{r.account}, &cash, &a.checkpoint); err != nil {
		return nil, err
	}
	d, err := dnum.NewFromString(cash)
	if err != nil {
		return nil, err
	}
	a.cash, a.loaded = d, true
	return a, nil
}

func (r *sqlRepo) AccountCash() (dnum.Dec, error) {
	a, err := r.accountBuf()
	if err != nil {
		return dnum.Zero, r.settle(err)
	}
	cash := a.cash
	return cash, r.settle(nil)
}

func (r *sqlRepo) SetAccountCash(cash dnum.Dec) error {
	a, err := r.accountBuf()
	if errors.Is(err, sql.ErrNoRows) {
		return nil // an UPDATE of a missing row
	}
	if err != nil {
		return r.settle(err)
	}
	a.cash, a.checkpoint, a.dirty = cash, a.checkpoint+1, true
	r.buf.pending = true
	return r.settle(nil)
}

// StampEventCheckpoint gives an event the current account checkpoint. The checkpoint is known once the account
// row is cached, which SetAccountCash guarantees for every account event.
func (r *sqlRepo) StampEventCheckpoint(id string) error {
	if err := r.ctx.Err(); err != nil {
		return err
	}
	a := &r.buf.acct
	if !a.loaded {
		return r.settle(r.exec("UPDATE exec_event SET checkpoint=(SELECT checkpoint FROM exec_account WHERE account=?) WHERE account=? AND id=?", r.account, r.account, id))
	}
	r.buf.stamps = append(r.buf.stamps, stampRow{id: id, checkpoint: a.checkpoint})
	r.buf.pending = true
	return r.settle(nil)
}

func (r *sqlRepo) strategy(id ledger.StrategyID) (*stratBuf, error) {
	if s, ok := r.buf.strat[id]; ok {
		return s, r.ctx.Err()
	}
	s := &stratBuf{}
	var cash, fees, funding string
	err := r.queryRaw(sqlLoadStrategy, []any{r.account, string(id)}, &cash, &fees, &funding)
	if err == nil {
		d, derr := r.decs(cash, fees, funding)
		if derr != nil {
			return nil, derr
		}
		s.present, s.inDB, s.cash, s.fees, s.funding = true, true, d[0], d[1], d[2]
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if r.buf.strat == nil {
		r.buf.strat = make(map[ledger.StrategyID]*stratBuf)
	}
	r.buf.strat[id] = s
	return s, nil
}

func (r *sqlRepo) StrategyCash(id ledger.StrategyID) (dnum.Dec, error) {
	s, err := r.strategy(id)
	if err != nil {
		return dnum.Zero, r.settle(err)
	}
	if !s.present {
		return dnum.Zero, r.settle(sql.ErrNoRows)
	}
	return s.cash, r.settle(nil)
}

func (r *sqlRepo) PutStrategyCash(id ledger.StrategyID, cash dnum.Dec) error {
	s, err := r.strategy(id)
	if err != nil {
		return r.settle(err)
	}
	s.present, s.dirty, s.cash = true, true, cash
	r.buf.pending = true
	return r.settle(nil)
}

func (r *sqlRepo) EnsureStrategy(id ledger.StrategyID, cash dnum.Dec) error {
	s, err := r.strategy(id)
	if err != nil {
		return r.settle(err)
	}
	if !s.present {
		s.present, s.dirty, s.cash = true, true, cash
		r.buf.pending = true
	}
	return r.settle(nil)
}

func (r *sqlRepo) StrategyTotals(id ledger.StrategyID) (dnum.Dec, dnum.Dec, error) {
	s, err := r.strategy(id)
	if err != nil {
		return dnum.Zero, dnum.Zero, r.settle(err)
	}
	if !s.present {
		return dnum.Zero, dnum.Zero, r.settle(sql.ErrNoRows)
	}
	return s.fees, s.funding, r.settle(nil)
}

func (r *sqlRepo) SetStrategyTotals(id ledger.StrategyID, fees, funding dnum.Dec) error {
	s, err := r.strategy(id)
	if err != nil {
		return r.settle(err)
	}
	if s.present {
		s.dirty, s.fees, s.funding = true, fees, funding
		r.buf.pending = true
	}
	return r.settle(nil)
}

func (r *sqlRepo) InsertStrategy(id ledger.StrategyID, cash dnum.Dec) error {
	err := r.exec("INSERT INTO exec_strategy(account,strategy,cash) VALUES(?,?,?)", r.account, string(id), cash.String())
	delete(r.buf.strat, id)
	return err
}

func (r *sqlRepo) order(id string) (*orderBuf, error) {
	if o, ok := r.buf.orders[id]; ok {
		return o, r.ctx.Err()
	}
	o := &orderBuf{}
	var state, fee, cost, generation string
	row := &o.row
	if err := r.queryRaw(sqlLoadOrder, []any{r.account, id}, &row.Payload, &row.ClientID, &row.ExchangeID, &state, &row.Filled, &fee, &cost, &row.Attempt, &generation, &o.mode); err != nil {
		return nil, err
	}
	row.State = ledger.RealOrderState(state)
	d, err := r.decs(fee, cost)
	if err != nil {
		return nil, err
	}
	row.Fee, row.Cost = d[0], d[1]
	if row.Generation, err = parseGeneration(generation); err != nil {
		return nil, err
	}
	if r.buf.orders == nil {
		r.buf.orders = make(map[string]*orderBuf)
	}
	r.buf.orders[id] = o
	return o, nil
}

func (r *sqlRepo) Order(id string) (orderRow, error) {
	o, err := r.order(id)
	if err != nil {
		return orderRow{}, r.settle(err)
	}
	row := o.row
	return row, r.settle(nil)
}

func (r *sqlRepo) OrderReportMode(id string) (string, error) {
	o, err := r.order(id)
	if err != nil {
		return "", r.settle(err)
	}
	mode := o.mode
	return mode, r.settle(nil)
}

// setOrder applies a change to a cached order row; a missing row is a no-op, as the UPDATE it replaces was.
func (r *sqlRepo) setOrder(id string, change func(*orderBuf)) error {
	o, err := r.order(id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return r.settle(err)
	}
	change(o)
	o.dirty = true
	r.buf.pending = true
	return r.settle(nil)
}

func (r *sqlRepo) SetOrderState(id string, state ledger.RealOrderState) error {
	return r.setOrder(id, func(o *orderBuf) { o.row.State = state })
}

func (r *sqlRepo) SetOrderAttempt(id string, attempt int64, generation string) error {
	g, err := parseGeneration(generation)
	if err != nil {
		return err // the column holds a decimal string; anything else was never storable
	}
	return r.setOrder(id, func(o *orderBuf) { o.row.Attempt, o.row.Generation = attempt, g })
}

func (r *sqlRepo) SetOrderExchangeID(id, exchangeID string) error {
	return r.setOrder(id, func(o *orderBuf) { o.row.ExchangeID = exchangeID })
}

func (r *sqlRepo) SetOrderReportMode(id, mode string) error {
	return r.setOrder(id, func(o *orderBuf) { o.mode = mode })
}

func (r *sqlRepo) SetFillHighwater(id string, filled int64, fee, cost dnum.Dec, mode string) error {
	return r.setOrder(id, func(o *orderBuf) { o.row.Filled, o.row.Fee, o.row.Cost, o.mode = filled, fee, cost, mode })
}

func (r *sqlRepo) SetOrderFee(id string, fee dnum.Dec) error {
	return r.setOrder(id, func(o *orderBuf) { o.row.Fee = fee })
}

func (r *sqlRepo) InsertOrder(id, planID, payload, clientID string, state ledger.RealOrderState) error {
	err := r.exec("INSERT INTO exec_order(account,id,plan_id,payload,client_id,state) VALUES(?,?,?,?,?,?)", r.account, id, planID, bindPayload(payload), clientID, string(state))
	delete(r.buf.orders, id)
	return err
}

func (r *sqlRepo) InsertImportedOrder(o importedOrderRow) error {
	err := r.exec("INSERT INTO exec_order(account,id,plan_id,payload,client_id,exchange_id,state,filled,fee,cost,report_mode,attempt,generation) VALUES(?,?,?,?,?,?,?,?,?,?,'cumulative',?,?)",
		r.account, o.ID, o.PlanID, bindPayload(o.Payload), o.ClientID, o.ExchangeID, string(o.State), o.Filled, o.Fee.String(), o.Cost.String(), o.Attempt, strconv.FormatUint(o.Generation, 10))
	delete(r.buf.orders, o.ID)
	return err
}

func (r *sqlRepo) AllocationFilled(orderID, id string) (int64, error) {
	key := allocKey{orderID, id}
	if n, ok := r.buf.allocs[key]; ok {
		return n, r.settle(r.ctx.Err())
	}
	var n int64
	if err := r.rowIndependent(sqlAllocationFilled, []any{r.account, orderID, id}, &n); err != nil {
		return 0, r.settle(err)
	}
	if r.buf.allocs == nil {
		r.buf.allocs = make(map[allocKey]int64)
	}
	r.buf.allocs[key] = n
	return n, r.settle(nil)
}

func (r *sqlRepo) AddAllocationFilled(orderID, id string, units int64) error {
	err := r.exec(sqlAddAllocationFilled, units, r.account, orderID, id)
	key := allocKey{orderID, id}
	if n, ok := r.buf.allocs[key]; ok {
		r.buf.allocs[key] = n + units
	}
	return r.settle(err)
}

func (r *sqlRepo) InsertAllocation(a AllocationRow) error {
	err := r.exec("INSERT INTO exec_allocation(account,order_id,id,intent_id,strategy,lot,steps) VALUES(?,?,?,?,?,?,?)", r.account, a.OrderID, a.ID, a.IntentID, string(a.Strategy), string(a.Lot), a.Steps)
	delete(r.buf.allocs, allocKey{a.OrderID, a.ID})
	return err
}

func (r *sqlRepo) InsertImportedAllocation(a AllocationRow) error {
	err := r.exec("INSERT INTO exec_allocation(account,order_id,id,intent_id,strategy,lot,steps,filled) VALUES(?,?,?,?,?,?,?,?)", r.account, a.OrderID, a.ID, a.IntentID, string(a.Strategy), string(a.Lot), a.Steps, a.Filled)
	delete(r.buf.allocs, allocKey{a.OrderID, a.ID})
	return err
}

func (r *sqlRepo) InsertPosting(p PostingRow) error {
	if err := r.ctx.Err(); err != nil {
		return err
	}
	r.buf.postings = append(r.buf.postings, p)
	r.buf.pending = true
	return r.settle(nil)
}

func (r *sqlRepo) StrategyCheckpoint(strategy ledger.StrategyID, name string) (string, error) {
	if i, ok := r.buf.ckptAt[ckptKey{strategy, name}]; ok {
		return r.buf.ckpt[i].payload, r.settle(r.ctx.Err())
	}
	var s string
	err := r.rowIndependent(sqlStrategyCheckpoint, []any{r.account, string(strategy), name}, &s)
	return s, r.settle(err)
}

func (r *sqlRepo) PutStrategyCheckpoint(strategy ledger.StrategyID, name, payload string) error {
	if err := r.ctx.Err(); err != nil {
		return err
	}
	key := ckptKey{strategy, name}
	if i, ok := r.buf.ckptAt[key]; ok {
		r.buf.ckpt[i].payload = payload
	} else {
		if r.buf.ckptAt == nil {
			r.buf.ckptAt = make(map[ckptKey]int)
		}
		r.buf.ckptAt[key] = len(r.buf.ckpt)
		r.buf.ckpt = append(r.buf.ckpt, ckptRow{key, payload})
	}
	r.buf.pending = true
	return r.settle(nil)
}

// rowIndependent runs a single-row read that does not depend on the buffer.
func (r *sqlRepo) rowIndependent(query string, args []any, dest ...any) error {
	return r.row(query, args, dest...)
}

// StatementCount is the number of statements the store's write path has run since it opened (diagnostics and
// the statements-per-fill regression test).
func (s *Store) StatementCount() int64 {
	if s.stmts == nil {
		return 0
	}
	return s.stmts.runs.Load()
}
