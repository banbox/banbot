package download

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestAddSymbolsQuestVisibilityTimeoutKeepsPendingIdentity(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(1)
	dataDir := t.TempDir()
	allocator := catalog.NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	catalogtest.CleanupSharedSIDReservations(t, allocator)
	state := catalog.NewCatalogWithAllocator(allocator)
	state.SetMaxSID(41)
	if err := catalog.BindExSymbolRecoveryDir(state, dataDir); err != nil {
		t.Fatal(err)
	}

	var insertArgs []interface{}
	db := &ormtest.VisibilityDBStub{
		ExecX: func(_ string, args ...interface{}) (pgconn.CommandTag, error) {
			insertArgs = append([]interface{}{}, args...)
			return pgconn.NewCommandTag("INSERT 0 1"), nil
		},
		QueryRowX: func(sql string, args ...interface{}) pgx.Row {
			switch {
			case strings.Contains(sql, "SELECT max(sid) FROM instrument_q"):
				return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
					var maxVal *int32
					*dest[0].(**int32) = maxVal
					return nil
				}}
			case strings.Contains(sql, "LATEST BY sid"):
				return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
					return pgx.ErrNoRows
				}}
			default:
				t.Fatalf("unexpected sql: %s", sql)
				return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error { return nil }}
			}
		},
	}

	n, err := catalog.On(storagetest.TestQueries(t, db, true, poll)).WithCatalog(state).AddInstruments(context.Background(), []*orm.Instrument{{
		Scope:  "binance",
		Kind:   orm.KindSpot,
		Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
		Combined: true,
		ListMs:   123,
		DelistMs: 456,
	}})
	var timeoutErr *errs.Error
	if err == nil || !errors.As(err, &timeoutErr) || timeoutErr.Code != core.ErrTimeout ||
		!strings.Contains(timeoutErr.Short(), "instrument rows not visible before timeout") {
		t.Fatalf("AddSymbols timeout = %v, want retryable visibility timeout", err)
	}
	if n != 1 {
		t.Fatalf("expected one inserted row, got %d", n)
	}
	if len(insertArgs) != 37 {
		t.Fatalf("expected full metadata insert args, got %d", len(insertArgs))
	}
	if written := ormtest.InstrumentFromArgs(insertArgs); written.ID != 42 || written.Key() != "binance:BTC/USDT" || !written.Combined ||
		written.ListMs != 123 || written.DelistMs != 456 || written.Base != "BTC" || written.Quote != "USDT" || insertArgs[36] != false {
		t.Fatalf("inserted version = %+v deleted=%v", written, insertArgs[36])
	}

	if got := state.Get("binance", "BTC/USDT"); got != nil {
		t.Fatalf("unconfirmed WAL row was cached: %+v", got)
	}
	key := orm.InstrumentKey("binance", "BTC/USDT")
	if got := allocator.ReservedSID(key); got != 0 {
		t.Fatalf("unconfirmed WAL row became confirmed reservation: %d", got)
	}
	if got := allocator.PendingSID(key); got != 42 {
		t.Fatalf("pending WAL reservation = %d, want 42", got)
	}
	sibling := catalog.NewCatalogWithAllocator(allocator)
	target := &orm.Instrument{Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	if resolved, resolveErr := resolveEnsuredSymbol(allocator, sibling, target); resolveErr != nil || resolved != nil {
		t.Fatalf("shared allocator exposed unconfirmed identity: resolved=%+v target=%+v", resolved, target)
	}
	markers, err := filepath.Glob(filepath.Join(dataDir, "recovery", "exsymbol-*.pending.json"))
	if err != nil {
		t.Fatalf("find recovery markers: %v", err)
	}
	if len(markers) != 1 {
		t.Fatalf("visibility timeout must retain one recovery marker, got %v", markers)
	}
}
