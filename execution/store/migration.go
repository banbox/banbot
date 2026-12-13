package store

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)


const LegacyMigrationSchemaVersion = 1


type LegacySourceMapping struct {
	Strategy   ledger.StrategyID
	Lot        ledger.VirtualLotID
	TaskID     int64
	IOrderID   int64
	ExOrderIDs []string
	TriggerIDs []string
	RawJSON    json.RawMessage
}


type LegacyCheckpoint struct {
	Strategy ledger.StrategyID
	Name     string
	Payload  json.RawMessage
}


// LegacyVenueOrder is normalized by the authoritative adapter against the same
// immutable instrument catalog as the import. Instrument is its stable ID;
// Steps/FilledSteps use that descriptor's QuantityStep and Cost/Fee use its
// settlement currency. Raw venue symbols or contract units are never accepted.
// Import verifies exact order identity, normalized quantities and economics
// against the mapped durable OrderIntent; catalog changes require a new import.
type LegacyVenueOrder struct {
	ExchangeID  string
	ClientID    string
	Instrument  string
	Side        ledger.OrderSide
	Steps       int64
	FilledSteps int64
	Cost        dnum.Dec // authoritative cumulative fill settlement notional
	Fee         dnum.Dec // authoritative cumulative settlement-currency fee
}


type LegacyVenueSnapshot struct {
	Complete    bool // authoritative cash, positions and the full open-order inventory
	AccountCash dnum.Dec
	Positions   []ledger.VirtualLot // exact actual basis; strategy/id are ignored
	OpenOrders  []LegacyVenueOrder
	AtMS        int64
}


type LegacyMigration struct {
	Preflight         func() error `json:"-"` // caller verifies stop/join, account claim and snapshot capability
	ID                string
	SourceVersion     string
	SourceSnapshotID  string
	StoppedOwnerProof string // evidence from the stopped legacy owner, verified by caller
	BackupPath        string // caller-created immutable backup; import never modifies it
	BackupSHA256      string // binds the exact preserved source backup bytes
	AccountCash       dnum.Dec
	StrategyCash      map[ledger.StrategyID]dnum.Dec
	UnassignedCash    dnum.Dec
	Lots              []ledger.VirtualLot
	ActualPositions   []ledger.VirtualLot
	Plans             []ledger.Plan
	Orders            []ledger.StoredOrder
	Checkpoints       []LegacyCheckpoint
	RawLegacyMap      []LegacySourceMapping
	VenueSnapshot     LegacyVenueSnapshot
}


type MigrationCheckpoint struct {
	ID            string
	SourceHash    string
	SourceVersion string
	SchemaVersion int
	State         string // pending survives every import failure; ready is committed with all books
}


func (s *Store) Migration(ctx context.Context, id string) (MigrationCheckpoint, error) {
	var result MigrationCheckpoint
	err := s.Commit(ctx, func(tx *StoreTxn) error {
		present, err := tableExists(tx, "exec_migration")
		if err != nil {
			return err
		}
		if !present {
			return sql.ErrNoRows
		}
		row, err := tx.Repo.Migration(id)
		result = MigrationCheckpoint{ID: row.ID, SourceHash: row.SourceHash, SourceVersion: row.SourceVersion, SchemaVersion: int(row.SchemaVersion), State: row.State}
		return err
	})
	return result, err
}


func (s *Store) LegacySource(ctx context.Context, strategy ledger.StrategyID, lot ledger.VirtualLotID) (LegacySourceMapping, error) {
	var mapping LegacySourceMapping
	err := s.Commit(ctx, func(tx *StoreTxn) error {
		present, err := tableExists(tx, "exec_legacy_source")
		if err != nil {
			return err
		}
		if !present {
			return sql.ErrNoRows
		}
		body, err := tx.Repo.LegacySource(strategy, lot)
		if err != nil {
			return err
		}
		return json.Unmarshal([]byte(body), &mapping)
	})
	return mapping, err
}
