package account

import (
	"context"
	"encoding/json"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// The business layer reads and writes the account's records through RecordStore and the record vocabulary below;
// it never imports execution/store and never holds the *store.Store of an account. The vocabulary are the
// event/checkpoint/policy value types the order projection kernel (biz/orders) folds and the loss-stop/admission
// configuration it sends. They are aliases: one definition, owned by store.
type (
	CommittedEvent         = store.CommittedEvent
	StrategyAcceptedEvent  = store.StrategyAcceptedEvent
	OrderStateEvent        = store.OrderStateEvent
	TerminalSettlement     = store.TerminalSettlement
	OptionExpiry           = store.OptionExpiry
	TimeSeriesMetadata     = store.TimeSeriesMetadata
	PendingFeedProgress    = store.PendingFeedProgress
	StrategyCheckpoint     = store.StrategyCheckpoint
	LegacySourceMapping    = store.LegacySourceMapping
	MemoryHistoryStats     = store.MemoryHistoryStats
	AdmissionPolicy        = store.AdmissionPolicy
	AdmissionStatus        = store.AdmissionStatus
	LossStopPolicy         = store.LossStopPolicy
	LossStopWindow         = store.LossStopWindow
	LossStopStatus         = store.LossStopStatus
	OrderHalt              = store.OrderHalt
	StrategyTotals         = store.StrategyTotals
	FundingSettlement      = store.FundingSettlement
	HubPolicyEntriesCancel = store.HubPolicyEntriesCancel
	AccountReconciliation  = store.AccountReconciliation
)

// RejectVenueRefused is the refusal reason of a venue that declined an order; ErrReconciliation* are the
// settlement-reconciliation disagreements. Same values as in store.
const RejectVenueRefused = store.RejectVenueRefused

var (
	ErrReconciliationCashMismatch     = store.ErrReconciliationCashMismatch
	ErrReconciliationPositionMismatch = store.ErrReconciliationPositionMismatch
)

// PendingBookCheckpoint packs the pending-order definitions into the checkpoint that persists them.
func PendingBookCheckpoint(definitions []ledger.PendingDefinition) (StrategyCheckpoint, error) {
	return store.PendingBookCheckpoint(definitions)
}

// RecordStore is the narrow persistence surface of one account the business layer may use: projection reads and
// cursor, strategy checkpoints, settlement and the read-your-writes snapshot. *store.Store implements it.
type RecordStore interface {
	Snapshot(ctx context.Context) (ledger.AccountSnapshot, error)
	Order(ctx context.Context, id string) (ledger.StoredOrder, error)
	Lot(ctx context.Context, strategy ledger.StrategyID, id ledger.VirtualLotID) (ledger.VirtualLot, error)
	LoadPendingBook(ctx context.Context) ([]ledger.PendingDefinition, error)
	EventsAfter(ctx context.Context, checkpoint int64, limit int) ([]CommittedEvent, error)
	ProjectionCursor(ctx context.Context, name string) (int64, error)
	AdvanceProjection(ctx context.Context, name string, checkpoint int64) error
	StrategyCheckpoint(ctx context.Context, strategy ledger.StrategyID, name string) (json.RawMessage, error)
	StrategyCheckpointsAfter(ctx context.Context, strategy ledger.StrategyID, prefix, afterName string, limit int) ([]StrategyCheckpoint, error)
	LotEntrySteps(ctx context.Context, strategy ledger.StrategyID, lot ledger.VirtualLotID, entrySide ledger.OrderSide) (int64, error)
	LotEntryTime(ctx context.Context, strategy ledger.StrategyID, lot ledger.VirtualLotID, entrySide ledger.OrderSide) (int64, error)
	LegacySource(ctx context.Context, strategy ledger.StrategyID, lot ledger.VirtualLotID) (LegacySourceMapping, error)
	ApplyBookEvent(ctx context.Context, ev ledger.BookEvent) (bool, error)
	SettleState(ctx context.Context) (store.SettleState, error)
	HasMemoryHistory() bool
	MemoryHistoryStats(ctx context.Context) (MemoryHistoryStats, error)
}

var _ RecordStore = (*store.Store)(nil)

// Records is the account's persistence behind the RecordStore capability (valid inside the account's serial
// section, like Store).
func (s *SharedAccount) Records() RecordStore {
	if s.AccountStore == nil {
		return nil // never a non-nil interface around a nil *Store
	}
	return s.AccountStore
}

// RecordSettleSource is the SettleSource over an account's records, reached through the account's serial section
// (withRecords runs fn with the RecordStore inside it).
func RecordSettleSource(ctx context.Context, withRecords func(fn func(RecordStore) error) error) SettleSource {
	return func() (store.SettleState, error) {
		var state store.SettleState
		err := withRecords(func(s RecordStore) error {
			var err error
			state, err = s.SettleState(ctx)
			return err
		})
		return state, err
	}
}
