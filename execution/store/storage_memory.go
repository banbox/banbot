package store

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"

	"github.com/banbox/banbot/execution/ledger"
)

type Durability string

const (
	MemoryOnly Durability = "memory"
	Durable    Durability = "durable"
)

// NewMemoryStore creates process-local execution state, with no SQL driver,
// files, or sender lease. The account owner still serializes commands. Its
// journal stages all changed records under that lock and undoes them on error,
// panic, or canceled commit; existing domain validation and attribution run
// unchanged. MemoryOnly must never be selected for a real trading session.
func NewMemoryStore(key ledger.AccountKey) (*Store, error) {
	if err := key.Validate(); err != nil {
		return nil, err
	}
	body, err := json.Marshal(key)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(body)
	s := &Store{Key: key, AccountID: hex.EncodeToString(hash[:]), Memory: &memoryState{
		Records: make(map[recordKind]map[MemoryKey]memoryRecord), latestSequence: -1,
		planSequences: make(map[int64]string), clientOrders: make(map[string]string), eventCheckpoints: make(map[int64]string),
		ActiveLots: make(map[MemoryKey]bool), activeOrders: make(map[MemoryKey]bool),
		postingsByEvent: make(map[MemoryKey][]MemoryKey), allocationsByIntent: make(map[MemoryKey][]MemoryKey), internalByIntent: make(map[MemoryKey][]MemoryKey),
		postingsByLot: make(map[MemoryKey][]MemoryKey),
	}}
	s.Memory.Records[recordsAccount] = map[MemoryKey]memoryRecord{{s.AccountID, "", ""}: {Account: s.AccountID, KeyJson: string(body), Cash: "0", Unassigned: "0", PnlReclassification: "0"}}
	return s, nil
}

func (s *Store) Durability() Durability {
	if s.Memory != nil {
		return MemoryOnly
	}
	return Durable
}

type MemoryKey struct {
	Account string `json:"-"`
	First   string `json:"-"`
	second  string
}

type memoryState struct {
	History             *memoryHistory                            `json:"-"`
	Records             map[recordKind]map[MemoryKey]memoryRecord `json:"-"`
	Version             uint64                                    `json:"-"`
	nextPosting         int64
	migrationEnabled    bool
	latestSequence      int64
	latestPlanID        string
	planSequences       map[int64]string
	clientOrders        map[string]string
	eventCheckpoints    map[int64]string
	ActiveLots          map[MemoryKey]bool `json:"-"`
	activeOrders        map[MemoryKey]bool
	postingsByEvent     map[MemoryKey][]MemoryKey
	allocationsByIntent map[MemoryKey][]MemoryKey
	internalByIntent    map[MemoryKey][]MemoryKey
	postingsByLot       map[MemoryKey][]MemoryKey
}

type recordConflict uint8

const (
	insertRecord recordConflict = iota
	ignoreRecord
	replaceRecord
)

func TerminalOrder(state string) bool {
	return state == "Canceled" || state == "Rejected" || state == "Filled"
}

func recordKey(kind recordKind, r memoryRecord) MemoryKey {
	key := MemoryKey{Account: r.Account}
	switch kind {
	case recordsAccount:
	case recordsStrategy:
		key.First = r.Strategy
	case recordsPlan, recordsVirtualIntent, recordsOrder, RecordsEvent, recordsMigration, recordsPaperOrder:
		key.First = r.ID
	case recordsPlanIntent:
		key.First, key.second = r.PlanId, r.IntentId
	case recordsAllocation:
		key.First, key.second = r.OrderId, r.ID
	case recordsInternalAllocation:
		key.First, key.second = r.EventId, r.IntentId
	case recordsLot:
		key.First, key.second = r.Strategy, r.ID
	case recordsPosition, recordsExternalPosition:
		key.First = r.Instrument
	case recordsCheckpoint:
		key.First, key.second = r.Kind+":"+r.Strategy, r.Name
	case recordsLedger:
		key.First = strconv.FormatInt(r.PostingID, 10)
	case recordsLegacySource:
		key.First, key.second = r.Strategy, r.Lot
	default:
		panic("execution: invalid record kind")
	}
	return key
}

func (tx *memRepo) selectRecords(kind recordKind, predicate func(memoryRecord) bool) []memoryRecord {
	return tx.selectRecordsWhere(kind, "", nil, predicate)
}

func (tx *memRepo) selectRecordsWhere(kind recordKind, where string, args []any, predicate func(memoryRecord) bool) []memoryRecord {
	var records []memoryRecord
	for _, r := range tx.memory.Records[kind] {
		if predicate(r) {
			records = append(records, r)
		}
	}
	tx.visitHistory(kind, where, args, func(r memoryRecord) {
		if predicate(r) {
			records = append(records, r)
		}
	})
	return records
}

func (tx *memRepo) validateRecord(kind recordKind, r memoryRecord, key MemoryKey) error {
	has := func(kind recordKind, a, b string) bool {
		_, ok := tx.memoryRecord(kind, MemoryKey{r.Account, a, b})
		return ok
	}
	valid := true
	switch kind {
	case recordsVirtualIntent, recordsOrder:
		valid = has(recordsPlan, r.PlanId, "")
	case recordsPlanIntent:
		valid = has(recordsPlan, r.PlanId, "") && has(recordsVirtualIntent, r.IntentId, "")
	case recordsAllocation:
		valid = r.Steps > 0 && r.Filled >= 0 && r.Filled <= r.Steps && has(recordsOrder, r.OrderId, "") && has(recordsVirtualIntent, r.IntentId, "")
	case recordsInternalAllocation:
		valid = r.Steps > 0 && has(RecordsEvent, r.EventId, "") && has(recordsVirtualIntent, r.IntentId, "")
	case recordsLedger:
		valid = has(RecordsEvent, r.EventId, "")
	case recordsLegacySource:
		valid = has(recordsMigration, r.MigrationId, "")
	}
	if !valid {
		return errors.New("execution: invalid execution record reference/quantity")
	}
	var existing string
	switch kind {
	case recordsPlan:
		existing = tx.memory.planSequences[r.Sequence]
		if existing == "" {
			existing = tx.historyIndex(kind, "sequence", r.Sequence)
		}
	case recordsOrder:
		existing = tx.memory.clientOrders[r.ClientId]
		if existing == "" {
			existing = tx.historyIndex(kind, "client", r.ClientId)
		}
	case RecordsEvent:
		if r.Checkpoint > 0 {
			existing = tx.memory.eventCheckpoints[r.Checkpoint]
			if existing == "" {
				existing = tx.historyIndex(kind, "checkpoint", r.Checkpoint)
			}
		}
	}
	if existing != "" && existing != r.ID {
		return errors.New("execution: duplicate execution record sequence/identity")
	}
	return nil
}

func (tx *memRepo) stageRecord(kind recordKind, key MemoryKey, r memoryRecord) {
	rows := tx.memory.Records[kind]
	if rows == nil {
		rows = make(map[MemoryKey]memoryRecord)
		tx.memory.Records[kind] = rows
	}
	old, present := rows[key]
	tx.undo = append(tx.undo, func() {
		if present {
			rows[key] = old
		} else {
			delete(rows, key)
		}
	})
	rows[key] = r
	if tx.memory.History != nil {
		if tx.changed == nil {
			tx.changed = make(map[historyRecordKey]bool)
		}
		tx.changed[historyRecordKey{kind, key}] = true
	}
	switch kind {
	case recordsPlan:
		stageMemoryIndex(tx, tx.memory.planSequences, r.Sequence, r.ID)
		if r.Sequence > tx.memory.latestSequence {
			previousSequence, previousID := tx.memory.latestSequence, tx.memory.latestPlanID
			tx.undo = append(tx.undo, func() { tx.memory.latestSequence, tx.memory.latestPlanID = previousSequence, previousID })
			tx.memory.latestSequence, tx.memory.latestPlanID = r.Sequence, r.ID
		}
	case recordsOrder:
		stageMemoryIndex(tx, tx.memory.clientOrders, r.ClientId, r.ID)
		stageActiveRecord(tx, tx.memory.activeOrders, key, !TerminalOrder(r.State))
	case RecordsEvent:
		if r.Checkpoint > 0 {
			stageMemoryIndex(tx, tx.memory.eventCheckpoints, r.Checkpoint, r.ID)
		}
	case recordsLot:
		stageActiveRecord(tx, tx.memory.ActiveLots, key, r.Quantity != 0)
	case recordsLedger:
		if !present {
			tx.indexRecord(tx.memory.postingsByEvent, MemoryKey{r.Account, r.EventId, ""}, key)
			if r.Kind == "ExchangeFill" || r.Kind == "InternalFill" || r.Kind == "ExternalAttribution" {
				tx.indexRecord(tx.memory.postingsByLot, MemoryKey{r.Account, r.Strategy, r.Lot}, key)
			}
		}
	case recordsAllocation:
		if !present {
			tx.indexRecord(tx.memory.allocationsByIntent, MemoryKey{r.Account, r.IntentId, ""}, key)
		}
	case recordsInternalAllocation:
		if !present {
			tx.indexRecord(tx.memory.internalByIntent, MemoryKey{r.Account, r.IntentId, ""}, key)
		}
	}
}

func stageMemoryIndex[K comparable, V comparable](tx *memRepo, index map[K]V, key K, value V) {
	previous, present := index[key]
	if present && previous == value {
		return
	}
	tx.undo = append(tx.undo, func() {
		if present {
			index[key] = previous
		} else {
			delete(index, key)
		}
	})
	index[key] = value
}

func stageActiveRecord(tx *memRepo, index map[MemoryKey]bool, key MemoryKey, active bool) {
	if active {
		stageMemoryIndex(tx, index, key, true)
		return
	}
	if previous, present := index[key]; present {
		tx.undo = append(tx.undo, func() { index[key] = previous })
		delete(index, key)
	}
}

func (tx *memRepo) indexRecord(index map[MemoryKey][]MemoryKey, owner, key MemoryKey) {
	previous, present := index[owner]
	tx.undo = append(tx.undo, func() {
		if present {
			index[owner] = previous
		} else {
			delete(index, owner)
		}
	})
	index[owner] = append(previous, key)
}

func (tx *memRepo) lookupRecords(kind recordKind, key MemoryKey) []memoryRecord {
	r, present := tx.memoryRecord(kind, key)
	if !present {
		return nil
	}
	return []memoryRecord{r}
}

func (tx *memRepo) activeRecords(kind recordKind, index map[MemoryKey]bool, predicate func(memoryRecord) bool) []memoryRecord {
	var records []memoryRecord
	for key, active := range index {
		if active {
			r := tx.memory.Records[kind][key]
			if predicate(r) {
				records = append(records, r)
			}
		}
	}
	return records
}

func (tx *memRepo) indexedRecords(kind recordKind, index map[MemoryKey][]MemoryKey, owner MemoryKey) []memoryRecord {
	var records []memoryRecord
	for _, key := range index[owner] {
		records = append(records, tx.memory.Records[kind][key])
	}
	where := " AND intent=?"
	args := []any{owner.First}
	if kind == recordsLedger {
		where = " AND event=?"
		if owner.second != "" {
			where = " AND strategy=? AND lot=?"
			args = []any{owner.First, owner.second}
		}
	}
	tx.visitHistory(kind, where, args, func(r memoryRecord) {
		if kind != recordsLedger || owner.second == "" || r.Kind == "ExchangeFill" || r.Kind == "InternalFill" || r.Kind == "ExternalAttribution" {
			records = append(records, r)
		}
	})
	return records
}

func (tx *memRepo) putRecord(kind recordKind, r memoryRecord, conflict recordConflict, update func(*memoryRecord)) error {
	if r.Cash == "" {
		r.Cash = "0"
	}
	if r.Unassigned == "" {
		r.Unassigned = "0"
	}
	if r.PnlReclassification == "" {
		r.PnlReclassification = "0"
	}
	if r.Fee == "" {
		r.Fee = "0"
	}
	if r.Fees == "" {
		r.Fees = "0"
	}
	if r.Funding == "" {
		r.Funding = "0"
	}
	if r.Cost == "" {
		r.Cost = "0"
	}
	if r.Generation == "" {
		r.Generation = "0"
	}
	if kind == recordsLedger {
		previous := tx.memory.nextPosting
		tx.undo = append(tx.undo, func() { tx.memory.nextPosting = previous })
		tx.memory.nextPosting++
		r.PostingID = tx.memory.nextPosting
	}
	key := recordKey(kind, r)
	if old, present := tx.memoryRecord(kind, key); present {
		if conflict == ignoreRecord {
			return nil
		}
		if conflict == insertRecord {
			return errors.New("execution: duplicate execution record")
		}
		update(&old)
		r = old
	}
	if err := tx.validateRecord(kind, r, key); err != nil {
		return err
	}
	tx.stageRecord(kind, key, r)
	return nil
}

func (tx *memRepo) updateRecord(kind recordKind, key MemoryKey, update func(*memoryRecord)) error {
	r, present := tx.memoryRecord(kind, key)
	if !present {
		return nil
	}
	update(&r)
	if err := tx.validateRecord(kind, r, key); err != nil {
		return err
	}
	tx.stageRecord(kind, key, r)
	return nil
}
