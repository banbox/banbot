package ormtest

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// sidRegistryFakeDB is the instrument_sid_registry table: one row per (scope, symbol) with a unique sid, the
// write time and the payload of the first writer.
type sidRegistryFakeDB struct {
	mu    sync.Mutex
	next  int32
	ByKey map[string]sidRegistryFakeRecord
	bySID map[int32]string
}

type sidRegistryFakeRecord struct {
	scope, symbol, payload string
	sid                    int32
	writeTS                time.Time
}

func NewSIDRegistryFakeDB() *sidRegistryFakeDB {
	return &sidRegistryFakeDB{next: 1, ByKey: make(map[string]sidRegistryFakeRecord), bySID: make(map[int32]string)}
}

func (db *sidRegistryFakeDB) Exec(_ context.Context, _ string, args ...interface{}) (pgconn.CommandTag, error) {
	if len(args) == 1 {
		if floor, ok := args[0].(int32); ok {
			db.mu.Lock()
			if floor >= db.next {
				db.next = floor + 1
			}
			db.mu.Unlock()
		}
	}
	if len(args) == 3 { // Adopt re-keys a sid that is registered under another identity
		scope, _ := args[0].(string)
		symbol, _ := args[1].(string)
		sid, _ := args[2].(int32)
		key := orm.InstrumentKey(scope, symbol)
		db.mu.Lock()
		defer db.mu.Unlock()
		oldKey := db.bySID[sid]
		if _, taken := db.ByKey[key]; oldKey == "" || oldKey == key || taken {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		}
		rec := db.ByKey[oldKey]
		delete(db.ByKey, oldKey)
		rec.scope, rec.symbol = scope, symbol
		db.ByKey[key], db.bySID[sid] = rec, key
		return pgconn.NewCommandTag("UPDATE 1"), nil
	}
	return pgconn.NewCommandTag("CREATE 0"), nil
}

func (db *sidRegistryFakeDB) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	db.mu.Lock()
	defer db.mu.Unlock()
	if !strings.Contains(sql, "instrument_sid_registry") {
		return FakeRow{Err: fmt.Errorf("unexpected SQL: %s", sql)}
	}
	scope, _ := args[0].(string)
	symbol, _ := args[1].(string)
	adopt := len(args) == 4 // Adopt passes the physical sid, Reserve lets the sequence assign one
	key := orm.InstrumentKey(scope, symbol)
	row := func(rec sidRegistryFakeRecord) pgx.Row {
		return FakeRow{Vals: []any{rec.scope, rec.symbol, rec.sid, rec.writeTS, rec.payload}}
	}
	if existing, ok := db.ByKey[key]; ok {
		// ON CONFLICT keeps the stored row; Adopt compares the returned sid itself
		return row(existing)
	}
	rec := sidRegistryFakeRecord{scope: scope, symbol: symbol,
		writeTS: time.Unix(1_700_000_000+int64(db.next), 0).UTC()}
	if adopt {
		rec.sid, _ = args[2].(int32)
		rec.payload, _ = args[3].(string)
	} else {
		rec.payload, _ = args[2].(string)
		rec.sid = db.next
		db.next++
	}
	if rec.sid <= 0 {
		return FakeRow{Err: fmt.Errorf("invalid SID %d", rec.sid)}
	}
	if owner := db.bySID[rec.sid]; owner != "" && owner != key {
		return FakeRow{Err: fmt.Errorf("SID %d already belongs to %s", rec.sid, owner)}
	}
	db.ByKey[key] = rec
	db.bySID[rec.sid] = key
	return row(rec)
}
