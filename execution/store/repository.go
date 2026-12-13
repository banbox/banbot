package store

import (
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)


// repository is the typed, account-scoped record access of one execution transaction. It is the only
// storage boundary of the Store: every domain read and write is a named method with typed arguments and
// results, so no caller builds SQL, positional argument lists or dynamically typed rows.
//
// Two implementations satisfy it and share one contract suite (repository_contract_test.go):
//   - sqlRepo: durable SQLite with prepared statements (live trading, crash recovery);
//   - memRepo: process-local records with an undo journal and optional cold history (backtest / dry run).
//
// Single-row reads return database/sql.ErrNoRows when the row does not exist. Writes of rows that must exist
// (the Update*/Set* family) are no-ops for a missing row, as the SQL UPDATE statements they replace were.
// Payload strings are the JSON documents the domain layer marshals; money values are exact decimals.
type repository interface {
	accountRepo
	strategyRepo
	orderRepo
	allocationRepo
	lotRepo
	positionRepo
	eventRepo
	checkpointRepo
	planRepo
	migrationRepo
}


type accountRepo interface {
	// AccountRow reads cash, unassigned cash, PnL reclassification, the risk freeze and the checkpoint.
	AccountRow() (accountRow, error)
	AccountCash() (dnum.Dec, error)
	// SetAccountCash writes the account cash and advances the account checkpoint by one.
	SetAccountCash(cash dnum.Dec) error
	UnassignedCash() (dnum.Dec, error)
	SetUnassignedCash(cash dnum.Dec) error
	PnLReclassification() (dnum.Dec, error)
	SetPnLReclassification(amount dnum.Dec) error
	AccountFrozen() (bool, error)
	SetAccountFrozen(frozen bool) error
	AccountCheckpoint() (int64, error)
	// AccountGenesis reads the imported genesis balances and the checkpoint; SetAccountGenesis restates them.
	AccountGenesis() (accountRow, error)
	SetAccountGenesis(cash, unassigned, reclassification dnum.Dec) error
}


type strategyRepo interface {
	StrategyCash(strategy ledger.StrategyID) (dnum.Dec, error)
	PutStrategyCash(strategy ledger.StrategyID, cash dnum.Dec) error
	// EnsureStrategy creates the strategy row with the given cash unless it exists.
	EnsureStrategy(strategy ledger.StrategyID, cash dnum.Dec) error
	InsertStrategy(strategy ledger.StrategyID, cash dnum.Dec) error
	StrategyCashes() ([]strategyCashRow, error)
	StrategyTotals(strategy ledger.StrategyID) (fees, funding dnum.Dec, err error)
	SetStrategyTotals(strategy ledger.StrategyID, fees, funding dnum.Dec) error
}


type orderRepo interface {
	Order(id string) (orderRow, error)
	OrderDefinition(id string) (string, error)
	InsertOrder(id, planID, payload, clientID string, state ledger.RealOrderState) error
	InsertImportedOrder(o importedOrderRow) error
	SetOrderState(id string, state ledger.RealOrderState) error
	SetOrderAttempt(id string, attempt int64, generation string) error
	SetOrderExchangeID(id, exchangeID string) error
	OrderReportMode(id string) (string, error)
	SetOrderReportMode(id, mode string) error
	// SetFillHighwater restates the cumulative filled steps, fee, cost and report mode of an order.
	SetFillHighwater(id string, filled int64, fee, cost dnum.Dec, mode string) error
	SetOrderFee(id string, fee dnum.Dec) error
	// FindVenueOrder matches a non-empty client or exchange identity.
	FindVenueOrder(clientID, exchangeID string) (string, error)
	ActiveOrderIDs() ([]string, error)
	OrderIDsByState(state ledger.RealOrderState) ([]string, error)
	PlanOrderIDs(planID string) ([]string, error)
	// CountUncertainOrders counts orders in Unknown, Sending or CancelPending.
	CountUncertainOrders() (int64, error)
	// RecoveryOrderIDs pages orders with a durable send attempt or venue identity after the given id.
	RecoveryOrderIDs(after string, limit int) ([]string, error)
}


type allocationRepo interface {
	AllocationFilled(orderID, id string) (int64, error)
	AddAllocationFilled(orderID, id string, units int64) error
	InsertAllocation(a AllocationRow) error
	InsertImportedAllocation(a AllocationRow) error
	InsertInternalAllocation(eventID, intentID string, steps int64) error
	IntentFilled(intentID string) (int64, error)
	IntentReserved(intentID string) (int64, error)
	IntentConsumed(intentID string) (int64, error)
	AllocatedSteps(intentID string) (int64, error)
}


type lotRepo interface {
	Lot(strategy ledger.StrategyID, id ledger.VirtualLotID) (string, error)
	PutLot(strategy ledger.StrategyID, id ledger.VirtualLotID, quantity int64, payload string) error
	InsertLot(strategy ledger.StrategyID, id ledger.VirtualLotID, quantity int64, payload string) error
	// ActiveLots lists the payloads of lots with a nonzero quantity ordered by strategy and id.
	ActiveLots() ([]string, error)
	// LotEntryAt is the latest fill time of the lot in its entry direction (buy: positive quantity).
	LotEntryAt(strategy ledger.StrategyID, lot ledger.VirtualLotID, buy bool) (int64, error)
	// LotEntrySteps is the committed entry quantity of the lot in that direction.
	LotEntrySteps(strategy ledger.StrategyID, lot ledger.VirtualLotID, buy bool) (int64, error)
}


type positionRepo interface {
	ActualPosition(instrument string) (string, error)
	PutActualPosition(instrument, payload string) error
	InsertActualPosition(instrument, payload string) error
	// ActualPositions lists position payloads ordered by instrument.
	ActualPositions() ([]string, error)
	ExternalPosition(instrument string) (string, error)
	PutExternalPosition(instrument string, quantity int64, payload string) error
	ExternalPositions() ([]string, error)
	// CountExternalPositions counts external positions with a nonzero quantity.
	CountExternalPositions() (int64, error)
}


type eventRepo interface {
	Event(id string) (kind, payload string, err error)
	InsertEvent(id, kind, payload string) error
	// InsertOrderEvent is InsertEvent for an event that belongs to one real order; the durable store keeps the order
	// reference as a column so readers need no payload parsing.
	InsertOrderEvent(id, kind, payload, orderID string) error
	// StampEventCheckpoint stores the account's current checkpoint on the event.
	StampEventCheckpoint(id string) error
	// AttemptEvents lists the OrderAttempt payloads of an order in checkpoint order.
	AttemptEvents(orderID string) ([]string, error)
	CommittedEvents(afterCheckpoint int64, limit int) ([]eventRow, error)
	InsertPosting(p PostingRow) error
	EventPostings(eventID string) ([]PostingRow, error)
}


type checkpointRepo interface {
	StrategyCheckpoint(strategy ledger.StrategyID, name string) (string, error)
	PutStrategyCheckpoint(strategy ledger.StrategyID, name, payload string) error
	// StrategyCheckpointPage lists one lexical page of names with the prefix after the cursor.
	StrategyCheckpointPage(strategy ledger.StrategyID, prefix, after string, limit int) ([]checkpointRow, error)
	Projection(name string) (int64, error)
	PutProjection(name string, checkpoint int64) error
}


type planRepo interface {
	Plan(id string) (string, error)
	LatestPlan() (string, error)
	// PlanSequence is the highest plan sequence, -1 when there is none.
	PlanSequence() (int64, error)
	InsertPlan(id string, sequence int64, payload string) error
	Intent(id string) (string, error)
	IntentRuntime(id string) (string, error)
	// PlanIntent and PlanIntentRuntime read an intent only as a member of the plan.
	PlanIntent(planID, intentID string) (string, error)
	PlanIntentRuntime(planID, intentID string) (string, error)
	// EnsureIntent inserts the intent unless it exists.
	EnsureIntent(id, planID, payload, runtime string) error
	SetIntentRuntime(id, runtime string) error
	InsertPlanMembership(planID, intentID string) error
}


type migrationRepo interface {
	// TableExists reports whether an optional legacy-migration table is present.
	TableExists(name string) (bool, error)
	Migration(id string) (migrationRow, error)
	CountMigrations() (int64, error)
	CountPendingMigrations() (int64, error)
	// CountMigrationDestination counts the records a migration would overwrite.
	CountMigrationDestination() (int64, error)
	InsertMigration(m migrationRow, payload string) error
	FinishMigration(id string) error
	LegacySource(strategy ledger.StrategyID, lot ledger.VirtualLotID) (string, error)
	InsertLegacySource(migrationID string, strategy ledger.StrategyID, lot ledger.VirtualLotID, payload string) error
}


type accountRow struct {
	Cash, Unassigned, PnLReclassification dnum.Dec
	Frozen                                bool
	Checkpoint                            int64
}


type strategyCashRow struct {
	Strategy ledger.StrategyID
	Cash     dnum.Dec
}


type orderRow struct {
	Payload, ClientID, ExchangeID string
	State                         ledger.RealOrderState
	Filled                        int64
	Fee, Cost                     dnum.Dec
	Attempt                       int64
	Generation                    uint64
}


type importedOrderRow struct {
	ID, PlanID, Payload, ClientID, ExchangeID string
	State                                     ledger.RealOrderState
	Filled                                    int64
	Fee, Cost                                 dnum.Dec
	Attempt                                   int64
	Generation                                uint64
}


type AllocationRow struct {
	OrderID, ID, IntentID string
	Strategy              ledger.StrategyID
	Lot                   ledger.VirtualLotID
	Steps, Filled         int64
}


type eventRow struct {
	ID, Kind, Payload string
	Checkpoint        int64
}


type PostingRow struct {
	ID                  int64 // assigned on insert
	EventID, Kind       string
	Strategy            ledger.StrategyID
	Lot                 ledger.VirtualLotID
	Quantity            int64
	Cash, Fee, Realized dnum.Dec
	AtMS                int64
}


type checkpointRow struct{ Name, Payload string }


type migrationRow struct {
	ID, SourceHash, SourceVersion string
	SchemaVersion                 int64
	State                         string
}


// paperArchive is the memory repository's cold archive of settled paper orders (paper_history.go).
type PaperArchive interface {
	ArchivePaperOrder(id, clientID, payload string) error
	// PaperOrder reads by id, or by client identity when id is empty; ErrNoRows when unknown.
	PaperOrder(id, clientID string) (string, error)
}
