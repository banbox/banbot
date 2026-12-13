package catalog

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// TestAddSymbolsQuestDBRegistryVisibilityTimeoutKeepsMarkers: the registry write is a recoverable second phase.
// When the inserted row stays invisible past the poll budget the call fails with a timeout, caches nothing and
// keeps the recovery marker and the pending SID, instead of treating the empty read as "not written".
func TestAddSymbolsQuestDBRegistryVisibilityTimeoutKeepsMarkers(t *testing.T) {
	storage := storagetest.TestStorage(t, true, storagetest.WithScriptedPoll(1))
	registry := newSymbolSIDRegistryForDB(ormtest.NewSIDRegistryFakeDB())
	row := &orm.Instrument{Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	inserts := 0
	db := &ormtest.VisibilityDBStub{
		ExecX: func(sql string, args ...interface{}) (pgconn.CommandTag, error) {
			if !strings.Contains(sql, "INSERT INTO instrument_q") {
				t.Fatalf("unexpected Exec: %s", sql)
			}
			inserts++
			return pgconn.NewCommandTag("INSERT 0 1"), nil
		},
		QueryRowX: func(sql string, args ...interface{}) pgx.Row {
			if strings.Contains(sql, "SELECT max(sid) FROM instrument_q") {
				return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
					maxSID := int32(17)
					*dest[0].(**int32) = &maxSID
					return nil
				}}
			}
			if !strings.Contains(sql, "LATEST BY sid") {
				t.Fatalf("unexpected QueryRow: %s", sql)
			}
			// the WAL row never shows up
			return ExSymbolRecoveryDBRow(ExSymbolRecoveryRow{}, pgx.ErrNoRows)
		},
	}
	dataDir := t.TempDir()
	allocator := NewSIDAllocatorForStorageWithRegistry("registry-timeout:"+t.Name(), dataDir, registry)
	CleanupSharedSIDReservations(t, allocator)
	state := NewCatalogWithAllocatorForVenue(allocator, row.Scope)
	if err := BindExSymbolRecoveryDir(state, dataDir); err != nil {
		t.Fatal(err)
	}

	n, err := On(storage.NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), []*orm.Instrument{row})
	var timeoutErr *errs.Error
	if n != 1 || !errors.As(err, &timeoutErr) || timeoutErr.Code != core.ErrTimeout ||
		!strings.Contains(err.Error(), "questdb registry instrument rows not visible before timeout") {
		t.Fatalf("AddInstruments = (%d, %v), want (1, registry visibility timeout)", n, err)
	}
	if inserts != 1 {
		t.Fatalf("inserted %d rows, want exactly one", inserts)
	}
	if got := state.Get(row.Scope, row.Symbol); got != nil {
		t.Fatalf("unconfirmed identity was cached: %+v", got)
	}
	key := orm.InstrumentKey(row.Scope, row.Symbol)
	if allocator.PendingSID(key) == 0 {
		t.Fatal("the pending SID was dropped on a visibility timeout")
	}
	markers, globErr := filepath.Glob(filepath.Join(dataDir, "recovery", "exsymbol-*.pending.json"))
	if globErr != nil || len(markers) != 1 {
		t.Fatalf("recovery markers = %v (err %v), want one retained marker", markers, globErr)
	}
}

func TestAllocateInstrumentRowsPrefersPendingSIDAndStampsVersions(t *testing.T) {
	allocator := NewSIDAllocatorForStorage("alloc-plan:"+t.Name(), t.TempDir())
	state := NewCatalogWithAllocatorForVenue(allocator, "test")
	a := &orm.Instrument{Scope: "test", Kind: orm.KindSpot, Symbol: "A/USDT"}
	b := &orm.Instrument{Scope: "test", Kind: orm.KindSpot, Symbol: "B/USDT"}
	if err := allocator.reservePendingSIDBatch([]sidReservation{{key: orm.InstrumentKey(b.Scope, b.Symbol), id: 40}}); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	rows := allocateInstrumentRows(allocator, state, []*orm.Instrument{a, b}, now)
	if len(rows) != 2 || rows[1].ID != 40 {
		t.Fatalf("rows = %+v, want B to keep its pending sid 40", rows)
	}
	if rows[0].ID == 40 || rows[0].ID <= 0 {
		t.Fatalf("A got sid %d", rows[0].ID)
	}
	for i, row := range rows {
		wantTS := now.Add(time.Duration(i) * time.Microsecond)
		if !row.WriteTS.Equal(wantTS) || row.Ver != wantTS.UnixMicro() {
			t.Fatalf("row %d write ts/ver = %v/%d, want %v/%d", i, row.WriteTS, row.Ver, wantTS, wantTS.UnixMicro())
		}
	}
}

func TestRegistryInstrumentRowsStableTimestamp(t *testing.T) {
	allocator := NewSIDAllocatorForStorage("registry-rows:"+t.Name(), t.TempDir())
	state := NewCatalogWithAllocatorForVenue(allocator, "test")
	stable := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC).Add(5 * time.Second)
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	reservations := []SIDRegistryReservation{
		{Instrument: orm.Instrument{ID: 31, Scope: "test", Kind: orm.KindSpot, Symbol: "A/USDT"}, WriteTS: stable},
		{Instrument: orm.Instrument{ID: 32, Scope: "test", Kind: orm.KindSpot, Symbol: "B/USDT"}},
	}
	rows, err := registryInstrumentRows(state, reservations, now)
	if err != nil {
		t.Fatal(err)
	}
	if !rows[0].WriteTS.Equal(stable) || rows[0].Ver != stable.UnixMicro() {
		t.Fatalf("registry timestamp was replaced: %+v", rows[0])
	}
	wantTS := now.Add(time.Microsecond)
	if !rows[1].WriteTS.Equal(wantTS) || rows[1].Ver != wantTS.UnixMicro() {
		t.Fatalf("missing registry timestamp fell back to %v, want %v", rows[1].WriteTS, wantTS)
	}
	if got := latestReservationTS(reservations); !got.Equal(stable) {
		t.Fatalf("latestReservationTS = %v, want %v", got, stable)
	}
}

func TestPlanMarkerReservationsRejectsDuplicatesAndForeignNamespace(t *testing.T) {
	allocator := NewSIDAllocatorForStorage("marker-plan:"+t.Name(), t.TempDir())
	state := NewCatalogWithAllocatorForVenue(allocator, "test")
	rowA := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 51, Scope: "test", Kind: orm.KindSpot, Symbol: "A/USDT"}}
	rowB := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 52, Scope: "test", Kind: orm.KindSpot, Symbol: "B/USDT"}}
	mk := func(path, ns string, rows ...ExSymbolRecoveryRow) pendingExSymbolMarker {
		return pendingExSymbolMarker{path: path, marker: exSymbolRecoveryMarker{Namespace: ns, Rows: rows}}
	}
	ns := allocator.Namespace()

	got, err := planMarkerReservations(state, ns, []pendingExSymbolMarker{mk("m1", ns, rowA), mk("m2", "", rowB)})
	if err != nil || len(got) != 2 || got[0].id != 51 || got[1].id != 52 {
		t.Fatalf("plan = (%+v, %v), want the two reservations in marker order", got, err)
	}
	if _, err := planMarkerReservations(state, ns, []pendingExSymbolMarker{mk("m1", "other", rowA)}); err == nil ||
		!strings.Contains(err.Error(), "belongs to storage namespace") {
		t.Fatalf("foreign namespace error = %v", err)
	}
	if _, err := planMarkerReservations(state, ns, []pendingExSymbolMarker{mk("m1", ns, rowA), mk("m2", ns, rowA)}); err == nil ||
		!strings.Contains(err.Error(), "is also present in m1") {
		t.Fatalf("duplicate symbol error = %v", err)
	}
	dupSID := rowB
	dupSID.ID = 51
	if _, err := planMarkerReservations(state, ns, []pendingExSymbolMarker{mk("m1", ns, rowA), mk("m2", ns, dupSID)}); err == nil ||
		!strings.Contains(err.Error(), "sid 51 is also present in m1") {
		t.Fatalf("duplicate sid error = %v", err)
	}
}
