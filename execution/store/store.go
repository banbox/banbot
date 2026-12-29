package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/sqlreclaim"
	_ "modernc.org/sqlite"
)

// Store is the account-scoped execution record facade for durable SQLite or
// process-local memory. AccountHandle serializes mutations and network attempts.
type Store struct {
	Db           *sql.DB `json:"-"` // the single serialized write connection
	stmts        *stmtCache
	readDb       *sql.DB      // read pool: read-only WAL snapshot connections (nil for memory stores)
	readStmts    *stmtCache   // statements of the read pool
	life         sync.RWMutex // held shared by every read-pool use; Close takes it exclusively
	readClosed   atomic.Bool
	policyOpened atomic.Bool   // this open of the store registered a policy already (RegisterAccountPolicy)
	commits      atomic.Uint64 // durable write transactions committed (one WAL fsync each)
	opened       string        // random identity of this open of the store (Version)
	changes      atomic.Uint64 // committed write transactions that changed a row
	decodedBook  atomic.Pointer[decodedPendingBook]
	Memory       *memoryState      `json:"-"`
	Key          ledger.AccountKey `json:"-"`
	AccountID    string            `json:"-"`
	mu           sync.Mutex
	closed       bool
	closing      bool
	Work         sync.WaitGroup `json:"-"`
	closeOnce    sync.Once
	closeErr     error
	space        spaceMaintenance // the periodic give-back of freed pages (store_space.go)
	ReleaseLease func() error     `json:"-"`

	boundMu sync.RWMutex
	bound   map[string]ledger.Instrument // rule-derived descriptors by identity (BindInstruments)
	extras  atomic.Int32                 // whether per-currency attribution / receivable records exist
	env     *ledger.LedgerEnv            // FX rates, calendars and marks injected by the account layer (UseEnv)
}

type StoreTxContextKey struct{}

type ScopedStoreTx struct {
	Store *Store    `json:"-"`
	Tx    *StoreTxn `json:"-"`
}

func (s *Store) Atomically(ctx context.Context, fn func(context.Context) error) error {
	return s.Commit(ctx, func(tx *StoreTxn) error {
		return fn(context.WithValue(ctx, StoreTxContextKey{}, ScopedStoreTx{Store: s, Tx: tx}))
	})
}

// schemaVersion is the execution ledger schema this code reads and writes; OpenStore rejects any other version.
const schemaVersion = 6

// ExecSchemaVersion is the execution store schema version of this build (the `exec_schema` row it reads and writes).
const ExecSchemaVersion = schemaVersion

const executionSchema = `
CREATE TABLE IF NOT EXISTS exec_schema(version INTEGER PRIMARY KEY);
INSERT OR IGNORE INTO exec_schema VALUES(6);
CREATE TABLE IF NOT EXISTS exec_account(account TEXT PRIMARY KEY,key_json TEXT NOT NULL,cash TEXT NOT NULL DEFAULT '0',unassigned TEXT NOT NULL DEFAULT '0',pnl_reclassification TEXT NOT NULL DEFAULT '0',frozen INTEGER NOT NULL DEFAULT 0,checkpoint INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS exec_strategy(account TEXT NOT NULL,strategy TEXT NOT NULL,cash TEXT NOT NULL,fees TEXT NOT NULL DEFAULT '0',funding TEXT NOT NULL DEFAULT '0',PRIMARY KEY(account,strategy));
CREATE TABLE IF NOT EXISTS exec_plan(account TEXT NOT NULL,id TEXT NOT NULL,sequence INTEGER NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(account,id),UNIQUE(account,sequence));
CREATE TABLE IF NOT EXISTS exec_virtual_intent(account TEXT NOT NULL,id TEXT NOT NULL,plan_id TEXT NOT NULL,payload TEXT NOT NULL,runtime_payload TEXT,PRIMARY KEY(account,id),FOREIGN KEY(account,plan_id) REFERENCES exec_plan(account,id));
CREATE TABLE IF NOT EXISTS exec_plan_intent(account TEXT NOT NULL,plan_id TEXT NOT NULL,intent_id TEXT NOT NULL,PRIMARY KEY(account,plan_id,intent_id),FOREIGN KEY(account,plan_id) REFERENCES exec_plan(account,id),FOREIGN KEY(account,intent_id) REFERENCES exec_virtual_intent(account,id));
CREATE TABLE IF NOT EXISTS exec_order(account TEXT NOT NULL,id TEXT NOT NULL,plan_id TEXT NOT NULL,payload TEXT NOT NULL,client_id TEXT NOT NULL,exchange_id TEXT NOT NULL DEFAULT '',state TEXT NOT NULL,filled INTEGER NOT NULL DEFAULT 0,fee TEXT NOT NULL DEFAULT '0',cost TEXT NOT NULL DEFAULT '0',report_mode TEXT NOT NULL DEFAULT '',attempt INTEGER NOT NULL DEFAULT 0,generation TEXT NOT NULL DEFAULT '0',PRIMARY KEY(account,id),UNIQUE(account,client_id),FOREIGN KEY(account,plan_id) REFERENCES exec_plan(account,id));
CREATE INDEX IF NOT EXISTS exec_order_state ON exec_order(account,state);
CREATE INDEX IF NOT EXISTS exec_order_plan ON exec_order(account,plan_id,id);
CREATE INDEX IF NOT EXISTS exec_order_active ON exec_order(account,id) WHERE state IN ('Prepared','Sending','Unknown','Acknowledged','Partial','CancelPending');
CREATE TABLE IF NOT EXISTS exec_allocation(account TEXT NOT NULL,order_id TEXT NOT NULL,id TEXT NOT NULL,intent_id TEXT NOT NULL,strategy TEXT NOT NULL,lot TEXT NOT NULL,steps INTEGER NOT NULL CHECK(steps>0),filled INTEGER NOT NULL DEFAULT 0 CHECK(filled>=0 AND filled<=steps),PRIMARY KEY(account,order_id,id),FOREIGN KEY(account,order_id) REFERENCES exec_order(account,id),FOREIGN KEY(account,intent_id) REFERENCES exec_virtual_intent(account,id));
CREATE TABLE IF NOT EXISTS exec_internal_allocation(account TEXT NOT NULL,event_id TEXT NOT NULL,intent_id TEXT NOT NULL,steps INTEGER NOT NULL CHECK(steps>0),PRIMARY KEY(account,event_id,intent_id),FOREIGN KEY(account,event_id) REFERENCES exec_event(account,id),FOREIGN KEY(account,intent_id) REFERENCES exec_virtual_intent(account,id));
CREATE INDEX IF NOT EXISTS exec_allocation_intent ON exec_allocation(account,intent_id,order_id);
CREATE INDEX IF NOT EXISTS exec_internal_allocation_intent ON exec_internal_allocation(account,intent_id,event_id);
CREATE TABLE IF NOT EXISTS exec_lot(account TEXT NOT NULL,strategy TEXT NOT NULL,id TEXT NOT NULL,quantity INTEGER NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(account,strategy,id));
CREATE INDEX IF NOT EXISTS exec_lot_active ON exec_lot(account,quantity) WHERE quantity<>0;
CREATE INDEX IF NOT EXISTS exec_lot_active_order ON exec_lot(account,strategy,id) WHERE quantity<>0;
CREATE TABLE IF NOT EXISTS exec_position(account TEXT NOT NULL,instrument TEXT NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(account,instrument));
CREATE TABLE IF NOT EXISTS exec_external_position(account TEXT NOT NULL,instrument TEXT NOT NULL,quantity INTEGER NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(account,instrument));
CREATE TABLE IF NOT EXISTS exec_event(account TEXT NOT NULL,id TEXT NOT NULL,kind TEXT NOT NULL,payload TEXT NOT NULL,checkpoint INTEGER NOT NULL DEFAULT 0,order_id TEXT NOT NULL DEFAULT '',PRIMARY KEY(account,id));
CREATE UNIQUE INDEX IF NOT EXISTS exec_event_checkpoint ON exec_event(account,checkpoint) WHERE checkpoint>0;
CREATE INDEX IF NOT EXISTS exec_event_tail ON exec_event(account,checkpoint);
` + checkpointSchema + `
CREATE TABLE IF NOT EXISTS exec_ledger(id INTEGER PRIMARY KEY AUTOINCREMENT,account TEXT NOT NULL,event_id TEXT NOT NULL,kind TEXT NOT NULL,strategy TEXT NOT NULL,lot TEXT NOT NULL,quantity INTEGER NOT NULL,cash TEXT NOT NULL,fee TEXT NOT NULL,realized TEXT NOT NULL,at_ms INTEGER NOT NULL,FOREIGN KEY(account,event_id) REFERENCES exec_event(account,id));
CREATE INDEX IF NOT EXISTS exec_ledger_account_event ON exec_ledger(account,event_id);
CREATE INDEX IF NOT EXISTS exec_ledger_lot_entry ON exec_ledger(account,strategy,lot,at_ms) WHERE kind IN ('ExchangeFill','InternalFill');

`

func OpenStore(path string, key ledger.AccountKey) (*Store, error) {
	// This default only fences processes sharing this host's temp directory.
	// Deployments must configure a stable shared lease directory explicitly;
	// neither variant provides a distributed or cross-host network fence.
	return OpenStoreWithLeaseDir(path, key, filepath.Join(os.TempDir(), "banbot", "execution-owner"))
}

func OpenStoreWithLeaseDir(path string, key ledger.AccountKey, leaseDir string) (*Store, error) {
	if err := key.Validate(); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(path) {
		return nil, errors.New("execution: absolute SQLite path required")
	}
	body, _ := json.Marshal(key)
	hash := sha256.Sum256(body)
	accountID := hex.EncodeToString(hash[:])
	release, leaseErr := AcquireSenderLeases(key, []string{key.SettlementDomain}, leaseDir)
	if leaseErr != nil {
		return nil, fmt.Errorf("execution: account sender lease unavailable: %w", leaseErr)
	}
	// Execution owns its pool and durability policy. Legacy trade pools use
	// NORMAL and create unrelated tables; neither belongs in the sender ledger.
	// auto_vacuum and journal_size_limit come first: a file created here is born incremental (sqlreclaim.OpenPragmas).
	options := url.Values{"mode": {"rwc"}, "_pragma": append(sqlreclaim.OpenPragmas(), "busy_timeout(10000)", "journal_mode(WAL)", "synchronous(FULL)", "foreign_keys(ON)")}
	dbPath := filepath.ToSlash(filepath.Clean(path))
	if len(dbPath) > 0 && dbPath[0] != '/' {
		dbPath = "/" + dbPath
	}
	dsn := (&url.URL{Scheme: "file", Path: dbPath, RawQuery: options.Encode()}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		release()
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	s := &Store{Db: db, stmts: &stmtCache{db: db}, Key: key, AccountID: accountID, ReleaseLease: release, opened: rand.Text()}
	if err := s.Transaction(context.Background(), func(tx *sql.Tx) error {
		if err := checkExecutionSchema(tx); err != nil {
			return err
		}
		_, err := tx.Exec("INSERT OR IGNORE INTO exec_account(account,key_json) VALUES(?,?)", s.AccountID, string(body))
		return err
	}); err != nil {
		db.Close()
		release()
		return nil, err
	}
	// A file of an older build is converted to incremental auto-vacuum here, while this process owns it and nothing is
	// in flight; later prunes give their pages back in bounded slices (store_space.go).
	s.startSpace(path)
	// Reads leave the write connection: the read pool is read-only WAL snapshots opened once the schema exists.
	readOptions := url.Values{"mode": {"ro"}, "_pragma": {"busy_timeout(10000)"}}
	readDb, err := sql.Open("sqlite", (&url.URL{Scheme: "file", Path: dbPath, RawQuery: readOptions.Encode()}).String())
	if err != nil {
		s.stopSpace()
		db.Close()
		release()
		return nil, err
	}
	readDb.SetMaxOpenConns(readPoolSize)
	readDb.SetMaxIdleConns(readPoolSize)
	s.readDb, s.readStmts = readDb, &stmtCache{db: readDb}
	return s, nil
}

// readPoolSize bounds the concurrent read snapshots of one account store.
const readPoolSize = 4

func (s *Store) Account() ledger.AccountKey { return s.Key }

// DurableCommits counts the write transactions this durable store has committed; each is one WAL sync.
func (s *Store) DurableCommits() uint64 { return s.commits.Load() }

// Version changes whenever the durable records may have: after every commit that wrote a row and on every new
// open. It is "" for a store that cannot tell.
func (s *Store) Version() string {
	if s.Memory != nil || s.opened == "" {
		return ""
	}
	return s.opened + "." + strconv.FormatUint(s.changes.Load(), 10)
}

// LatestPlanSequence is account wide; a strategy's own sequence must not be
// reused as the sequence of a combined account plan. Empty stores return -1.
func (s *Store) LatestPlanSequence(ctx context.Context) (int64, error) {
	var sequence int64
	err := s.ReadRecord(ctx, func(tx *StoreTxn) error {
		var err error
		sequence, err = tx.Repo.PlanSequence()
		return err
	})
	return sequence, err
}

func (s *Store) Close() error {
	s.closeOnce.Do(func() {
		s.stopSpace() // before the connections go: a slice in progress finishes first
		s.mu.Lock()
		s.closing = true
		s.mu.Unlock()
		s.Work.Wait()
		s.mu.Lock()
		defer s.mu.Unlock()
		s.closed = true
		s.readClosed.Store(true)
		s.life.Lock() // joins the readers that started before the close
		if s.readDb != nil {
			s.closeErr = errors.Join(s.readStmts.close(), s.readDb.Close())
		}
		s.life.Unlock()
		if s.Db != nil {
			s.closeErr = errors.Join(s.closeErr, s.stmts.close(), s.Db.Close())
		}
		if s.Memory != nil && s.Memory.History != nil {
			s.closeErr = errors.Join(s.closeErr, s.Memory.History.Db.Close())
		}
		if s.ReleaseLease != nil {
			s.closeErr = errors.Join(s.closeErr, s.ReleaseLease())
		}
	})
	return s.closeErr
}

func (s *Store) BeginOwnerOperation() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.closing {
		return errors.New("execution: store closing")
	}
	s.Work.Add(1)
	return nil
}

func (s *Store) Transaction(ctx context.Context, fn func(*sql.Tx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stmts != nil && !s.closed {
		s.stmts.fill(ctx) // the connection is free here
	}
	if s.closed {
		return errors.New("execution: store closed")
	}
	if s.Db == nil {
		return errors.New("execution: SQL maintenance requires a durable store")
	}
	conn, err := s.Db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	// SQLite foreign-key enforcement is per connection, and cannot be changed
	// after BEGIN. Keep explicit checks when acquiring the execution connection.
	if _, err := conn.ExecContext(ctx, "PRAGMA foreign_keys=ON"); err != nil {
		return err
	}
	// Every execution commit must sync its WAL before a send can occur. The ORM
	// pool defaults to NORMAL and may open a fresh connection for each call.
	if _, err := conn.ExecContext(ctx, "PRAGMA synchronous=FULL"); err != nil {
		return err
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Many reads of the account run as write transactions; only those that change a row move Version.
	const written = "SELECT total_changes()"
	var before, after int64
	if err := tx.QueryRowContext(ctx, written).Scan(&before); err != nil {
		return canceledRead(ctx, err)
	}
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, written).Scan(&after); err != nil {
		return canceledRead(ctx, err)
	}
	// database/sql rolls a transaction back asynchronously once its context is
	// cancelled, so Commit can race that rollback and report ErrTxDone; either way
	// nothing was committed and the cancellation is the cause.
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return canceledRead(ctx, err)
	}
	s.commits.Add(1)
	if after != before {
		s.changes.Add(1)
	}
	return nil // committed: a cancellation arriving afterwards does not undo it
}

func (s *Store) SavePlan(ctx context.Context, plan ledger.Plan) error {
	if !ledger.CanonicalID(plan.ID) || plan.Sequence < 0 || plan.DecisionMS < 0 || plan.ExpiresMS <= plan.DecisionMS {
		return errors.New("execution: invalid plan identity/validity")
	}
	seen := make(map[ledger.VirtualIntentID]bool)
	for _, intent := range plan.Intents {
		if err := intent.Validate(); err != nil {
			return err
		}
		if intent.Account != s.Key || seen[intent.ID] {
			return errors.New("execution: duplicate or foreign plan intent")
		}
		seen[intent.ID] = true
	}
	type conditionalKey struct {
		strategy ledger.StrategyID
		lot      ledger.VirtualLotID
		kind     ledger.ProtectionKind
	}
	conditionalSeen := make(map[conditionalKey]bool)
	for _, reservation := range plan.ConditionalIntents {
		if err := reservation.Validate(); err != nil {
			return err
		}
		intent := reservation.Intent
		if intent.Account != s.Key || seen[intent.ID] {
			return errors.New("execution: duplicate or foreign conditional plan intent")
		}
		key := conditionalKey{intent.Strategy, intent.Lot, reservation.Condition.Kind}
		if conditionalSeen[key] {
			return errors.New("execution: duplicate conditional protection kind")
		}
		conditionalSeen[key] = true
		seen[intent.ID] = true
	}
	body, err := ledger.Payload(plan)
	if err != nil {
		return err
	}
	return s.Commit(ctx, func(tx *StoreTxn) error {
		previous, err := tx.Repo.Plan(plan.ID)
		if err == nil {
			if previous != body {
				return errors.New("execution: immutable plan identity reused")
			}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		latest, err := tx.Repo.PlanSequence()
		if err != nil {
			return err
		}
		if plan.Sequence <= latest {
			return errors.New("execution: new account plan sequence must advance")
		}
		retired, err := tx.Repo.OrderIDsByState(ledger.OrderPrepared)
		if err != nil {
			return err
		}
		for _, id := range retired {
			if _, err := s.TransitionOrder(tx, id, ledger.EventCancelLocal, ledger.OrderFacts{}); err != nil {
				return err
			}
		}
		if err := tx.Repo.InsertPlan(plan.ID, plan.Sequence, body); err != nil {
			return err
		}
		intents := append([]ledger.EligibleIntent(nil), plan.Intents...)
		for _, reservation := range plan.ConditionalIntents {
			intents = append(intents, reservation.Intent)
		}
		for _, intent := range intents {
			definition := intent
			definition.State = ""
			definition.FilledSteps = 0
			definition.ReservedSteps = 0
			definition.Triggered = false
			definition.TrailingActive = false
			definition.TrailingAnchor = dnum.Zero
			b, err := ledger.Payload(definition)
			if err != nil {
				return err
			}
			previousIntent, err := tx.Repo.Intent(string(intent.ID))
			if err == nil && previousIntent != b {
				return errors.New("execution: stable virtual intent definition changed across plans")
			}
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			runtime := intent
			runtime.FilledSteps = 0
			runtime.ReservedSteps = 0
			runtimeBody, err := ledger.Payload(runtime)
			if err != nil {
				return err
			}
			if err := tx.Repo.EnsureIntent(string(intent.ID), plan.ID, b, runtimeBody); err != nil {
				return err
			}
			if err := tx.Repo.InsertPlanMembership(plan.ID, string(intent.ID)); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) PrepareOrder(ctx context.Context, order ledger.OrderIntent, nowMS int64) error {
	if err := validateRealOrder(&order, nowMS); err != nil {
		return err
	}
	s.rememberInstrument(order.Instrument)
	body, err := s.orderDefinitionPayload(order)
	if err != nil {
		return err
	}
	hash := sha256.Sum256([]byte(s.AccountID + "/" + order.ID))
	clientID := "exec-" + hex.EncodeToString(hash[:12])
	return s.Commit(ctx, func(tx *StoreTxn) error {
		return s.prepareOrderTx(ctx, tx, &order, body, clientID, nowMS)
	})
}

// validateRealOrder is the stateless check of a real order and its frozen allocations.
func validateRealOrder(order *ledger.OrderIntent, nowMS int64) error {
	if err := order.Instrument.CheckExecutionTime(nowMS); err != nil {
		return err
	}
	if err := order.Instrument.Validate(); err != nil {
		return err
	}
	if !ledger.CanonicalID(order.ID) || !ledger.CanonicalID(order.PlanID) || order.Steps <= 0 || (order.Side != ledger.Buy && order.Side != ledger.Sell) || order.Limit.IsNegative() || order.PostOnly && !order.Limit.IsPositive() || nowMS < 0 {
		return errors.New("execution: invalid real order")
	}
	if order.Steps < order.Instrument.MinSteps || !order.ReduceOnly && order.Instrument.Notional(order.Steps, order.Observation.Price).LessThan(order.Instrument.MinNotional) {
		return errors.New("execution: order below instrument minimum units/notional")
	}
	var sum int64
	seen := make(map[string]bool)
	for _, a := range order.Allocations {
		if !ledger.CanonicalID(a.ID) || a.Steps <= 0 || a.Steps > order.Steps-sum || a.Side != order.Side || seen[a.ID] {
			return errors.New("execution: invalid frozen allocation")
		}
		sum += a.Steps
		seen[a.ID] = true
	}
	if sum != order.Steps {
		return errors.New("execution: allocation quantity must equal real order")
	}
	return nil
}

// prepareOrderTx persists a new Prepared order in the transaction: an identical existing definition is an
// idempotent success; otherwise the rules, plan, observation, account and intent guards must pass before the
// order and its allocations are inserted.
func (s *Store) prepareOrderTx(ctx context.Context, tx *StoreTxn, order *ledger.OrderIntent, body, clientID string, nowMS int64) error {
	existing, err := tx.Repo.OrderDefinition(order.ID)
	if err == nil {
		if !sameOrderDefinition(existing, body) {
			return errors.New("execution: frozen order identity reused")
		}
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err := s.rejectSettledOption(tx, order.Instrument); err != nil {
		return err
	}
	if err := s.admitByRules(ctx, tx, *order, nowMS); err != nil {
		return err
	}
	plan, err := checkPreparePlan(tx, order, nowMS)
	if err != nil {
		return err
	}
	observation := order.Observation
	if !observation.Price.IsPositive() || observation.AtMS < 0 || observation.AtMS > nowMS || observation.ValidUntilMS <= nowMS || observation.Bar < 0 {
		return errors.New("execution: order requires visible unexpired execution observation")
	}
	frozen, err := tx.Repo.AccountFrozen()
	if err != nil {
		return err
	}
	if frozen {
		return errors.New("execution: external/reconciliation risk freeze")
	}
	if order.Conditional != nil {
		if err := s.ValidateConditionalSend(context.WithValue(ctx, StoreTxContextKey{}, ScopedStoreTx{Store: s, Tx: tx}), *order, plan); err != nil {
			return err
		}
	}
	if err := checkPrepareAllocations(tx, order, nowMS); err != nil {
		return err
	}
	if err := tx.Repo.InsertOrder(order.ID, order.PlanID, body, clientID, ledger.OrderPrepared); err != nil {
		return err
	}
	for _, a := range order.Allocations {
		if err := tx.Repo.InsertAllocation(AllocationRow{OrderID: order.ID, ID: a.ID, IntentID: string(a.IntentID), Strategy: a.Strategy, Lot: a.Lot, Steps: a.Steps}); err != nil {
			return err
		}
	}
	return s.recordOrderState(tx, order.ID)
}

// checkPreparePlan loads the order's plan and requires it to be the latest one, valid at nowMS.
func checkPreparePlan(tx *StoreTxn, order *ledger.OrderIntent, nowMS int64) (ledger.Plan, error) {
	var plan ledger.Plan
	planBody, err := tx.Repo.Plan(order.PlanID)
	if err != nil {
		return plan, err
	}
	if err := json.Unmarshal([]byte(planBody), &plan); err != nil {
		return plan, err
	}
	if _, err := ledger.ConditionalReservationFor(plan, *order); err != nil {
		return plan, err
	}
	if nowMS < plan.DecisionMS || nowMS >= plan.ExpiresMS {
		return plan, errors.New("execution: plan outside validity")
	}
	latest, err := tx.Repo.PlanSequence()
	if err != nil {
		return plan, err
	}
	if plan.Sequence != latest {
		return plan, errors.New("execution: superseded plan cannot prepare new orders")
	}
	return plan, nil
}

// checkPrepareAllocations requires every frozen allocation to match its eligible virtual intent (identity,
// post-only and limit conditions) and to fit within the intent's unallocated quantity.
func checkPrepareAllocations(tx *StoreTxn, order *ledger.OrderIntent, nowMS int64) error {
	observation := order.Observation
	newAllocation := make(map[ledger.VirtualIntentID]int64)
	for _, a := range order.Allocations {
		intentBody, err := tx.Repo.PlanIntentRuntime(order.PlanID, string(a.IntentID))
		if err != nil {
			return err
		}
		var intent ledger.EligibleIntent
		if err := json.Unmarshal([]byte(intentBody), &intent); err != nil {
			return err
		}
		if intent.Strategy != a.Strategy || intent.Lot != a.Lot || intent.Instrument != order.Instrument.ID || intent.Side != a.Side || intent.Kind != a.Kind {
			return errors.New("execution: allocation does not match eligible virtual intent")
		}
		if intent.Conditions.PostOnly && !order.PostOnly {
			return errors.New("execution: frozen order drops contributor post-only condition")
		}
		if limit := intent.Conditions.Limit; limit.IsPositive() && (!order.Limit.IsPositive() || order.Side == ledger.Buy && order.Limit.GreaterThan(limit) || order.Side == ledger.Sell && order.Limit.LessThan(limit)) {
			return errors.New("execution: frozen order drops contributor limit")
		}
		available, err := intent.AvailableForSubmission(observation.Price, nowMS, observation.Bar)
		if err != nil {
			return err
		}
		allocated, err := tx.Repo.IntentConsumed(string(a.IntentID))
		if err != nil {
			return err
		}
		newAllocation[a.IntentID] += a.Steps
		if newAllocation[a.IntentID] > available-allocated {
			return errors.New("execution: virtual intent already allocated")
		}
	}
	return nil
}

// orderDefinitionPayload is the stored form of a frozen order: compact binary on a durable store, JSON on the
// memory store (whose records are archived as JSON documents).
func (s *Store) orderDefinitionPayload(order ledger.OrderIntent) (string, error) {
	if s.Memory != nil {
		return ledger.Payload(order)
	}
	return encodeOrderIntent(order)
}

func (s *Store) Plan(ctx context.Context, id string) (ledger.Plan, error) {
	var plan ledger.Plan
	err := s.ReadRecord(ctx, func(tx *StoreTxn) error {
		body, err := tx.Repo.Plan(id)
		if err != nil {
			return err
		}
		return json.Unmarshal([]byte(body), &plan)
	})
	return plan, err
}

func (s *Store) ReadOrder(ctx context.Context, db *StoreTxn, id string) (ledger.StoredOrder, error) {
	var o ledger.StoredOrder
	if err := ctx.Err(); err != nil {
		return o, err
	}
	row, err := db.Repo.Order(id)
	if err != nil {
		return o, err
	}
	o.ClientID, o.ExchangeID, o.State, o.FilledSteps = row.ClientID, row.ExchangeID, row.State, row.Filled
	o.ReportedFee, o.ReportedCost, o.Attempt, o.Generation = row.Fee, row.Cost, row.Attempt, row.Generation
	if def, ok := db.defs[id]; ok {
		o.Intent = def
		o.Intent.Allocations = append([]ledger.FillAllocation(nil), def.Allocations...)
		o.Intent.RequiresFilled = append([]string(nil), def.RequiresFilled...)
	} else {
		if o.Intent, err = decodeOrderIntent(row.Payload); err != nil {
			return o, err
		}
		if db.defs == nil {
			db.defs = make(map[string]ledger.OrderIntent)
		}
		def = o.Intent
		def.Allocations = append([]ledger.FillAllocation(nil), o.Intent.Allocations...)
		def.RequiresFilled = append([]string(nil), o.Intent.RequiresFilled...)
		db.defs[id] = def
	}
	// the stored descriptor carries no rule set: re-bind it, or refuse a rule-derived one that is unbound
	if o.Intent.Instrument, err = s.BoundInstrument(o.Intent.Instrument); err != nil {
		return o, err
	}
	o.AllocationFilled = make(map[string]int64, len(o.Intent.Allocations))
	for _, a := range o.Intent.Allocations {
		filled, err := db.Repo.AllocationFilled(id, a.ID)
		if err != nil {
			return o, err
		}
		o.AllocationFilled[a.ID] = filled
	}
	return o, nil
}

func (s *Store) Order(ctx context.Context, id string) (ledger.StoredOrder, error) {
	var order ledger.StoredOrder
	err := s.ReadRecord(ctx, func(tx *StoreTxn) error { var err error; order, err = s.ReadOrder(ctx, tx, id); return err })
	return order, err
}

func (s *Store) SetOrderState(tx *StoreTxn, id string, state ledger.RealOrderState) error {
	if err := tx.Repo.SetOrderState(id, state); err != nil {
		return err
	}
	return s.recordOrderState(tx, id)
}

func (s *Store) recordOrderState(tx *StoreTxn, id string) error {
	order, err := s.ReadOrder(tx.ctx, tx, id)
	if err != nil {
		return err
	}
	event := OrderStateEvent{OrderID: id, ExchangeID: order.ExchangeID, ClientID: order.ClientID, State: order.State, Allocations: order.Intent.Allocations, AllocationFilled: order.AllocationFilled, FilledSteps: order.FilledSteps, Attempt: order.Attempt, Generation: order.Generation}
	// The event identity is the hash of the stored bytes: the compact form on a durable store, JSON on the memory
	// store (whose records are archived as JSON documents).
	var body string
	if s.Memory != nil {
		if body, err = ledger.Payload(event); err != nil {
			return err
		}
	} else {
		body = encodeOrderState(event)
	}
	hash := sha256.Sum256([]byte(body))
	eventID := "state-" + hex.EncodeToString(hash[:])
	fresh, err := s.recordEvent(tx, eventID, "OrderState", body, id)
	if err != nil || !fresh {
		return err
	}
	return s.CommitAccountEvent(tx, eventID, dnum.Zero, nil)
}
