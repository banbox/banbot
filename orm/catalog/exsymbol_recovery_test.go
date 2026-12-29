package catalog

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestExSymbolRecoveryRootOwnedBySymbolState(t *testing.T) {
	dataDir := t.TempDir()
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	first := NewCatalogWithAllocatorForVenue(allocator, "binance")
	second := NewCatalogWithAllocatorForVenue(allocator, "binance")

	if err := BindExSymbolRecoveryDir(first, dataDir); err != nil {
		t.Fatal(err)
	}
	if err := BindExSymbolRecoveryDir(second, dataDir); err != nil {
		t.Fatalf("bind shared allocator to same root: %v", err)
	}
	want := filepath.Join(dataDir, "recovery")
	if got, err := exSymbolRecoveryRoot(second); err != nil || got != want {
		t.Fatalf("symbol state recovery root = %q, %v; want %q", got, err, want)
	}

	other := filepath.Join(t.TempDir(), "recovery")
	if err := BindExSymbolRecoveryDir(second, filepath.Dir(other)); err == nil ||
		!strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), other) {
		t.Fatalf("rebind shared allocator error = %v; want both roots", err)
	}

	second.recoveryMu.RLock()
	ownedRoot := second.recoveryRoot
	second.recoveryMu.RUnlock()
	if ownedRoot != want {
		t.Fatalf("state-owned recovery root = %q, want %q", ownedRoot, want)
	}
}

func TestBindExSymbolRecoveryDirUsesSharedStorageIdentityForReservations(t *testing.T) {
	runtimeDataDir, siblingDataDir := t.TempDir(), t.TempDir()
	namespace := ormStorage.CanonicalDatabaseIdentityForType("postgresql://admin:quest@questdb:8812/banbot", runtimeDataDir, "questdb")
	allocator := NewSIDAllocatorForStorage(namespace, runtimeDataDir)
	sibling := NewSIDAllocatorForStorage(namespace, siblingDataDir)
	state := NewCatalogWithAllocator(allocator)
	if err := BindExSymbolRecoveryDir(state, runtimeDataDir); err != nil {
		t.Fatal(err)
	}
	if root := sidReservationRootForAllocator(allocator); root == "" || root != sidReservationRootForAllocator(sibling) {
		t.Fatalf("reservation roots split shared storage identity: %q and %q", root, sidReservationRootForAllocator(sibling))
	}
}

func TestQuestDBSIDAllocationRejectsMissingStorageIdentity(t *testing.T) {
	_, err := acquireSIDReservationLease(ormStorage.RecoverySync{}, context.Background(), NewSIDAllocatorForNamespace(""), true)
	var configErr *errs.Error
	if !errors.As(err, &configErr) || configErr.Code != core.ErrBadConfig {
		t.Fatalf("missing storage identity error = %v, want BadConfig", err)
	}
}

func TestExSymbolRecoveryRootConcurrentBindAndRead(t *testing.T) {
	dataDir := t.TempDir()
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	want := filepath.Join(dataDir, "recovery")
	if err := BindExSymbolRecoveryDir(state, dataDir); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for range 16 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := BindExSymbolRecoveryDir(state, dataDir); err != nil {
				errs <- err
			}
		}()
		go func() {
			defer wg.Done()
			root, err := exSymbolRecoveryRoot(state)
			if err != nil {
				errs <- err
			} else if root != want {
				errs <- fmt.Errorf("recovery root = %q, want %q", root, want)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if root, err := exSymbolRecoveryRoot(state); err != nil || root != want {
		t.Fatalf("final recovery root = %q, %v; want %q", root, err, want)
	}
}

func TestSIDAllocatorNamespacesIsolateReservations(t *testing.T) {
	key := orm.InstrumentKey("binance", "BTC/USDT")
	first := NewSIDAllocatorForNamespace("storage-a")
	second := NewSIDAllocatorForNamespace("storage-b")
	if got := first.reserveSID(key, 7); got != 7 {
		t.Fatalf("first namespace reservation = %d, want 7", got)
	}
	if got := second.ReservedSID(key); got != 0 {
		t.Fatalf("reservation crossed namespace boundary: %d", got)
	}
	if got := second.reserveSID(key, 11); got != 11 {
		t.Fatalf("second namespace reservation = %d, want 11", got)
	}
}

func TestSIDAllocatorPendingReservationRequiresConfirmation(t *testing.T) {
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	key := orm.InstrumentKey("binance", "ETH/USDT")
	reservation := []sidReservation{{key: key, id: 9}}
	if err := allocator.reservePendingSIDBatch(reservation); err != nil {
		t.Fatal(err)
	}
	if got := allocator.ReservedSID(key); got != 0 {
		t.Fatalf("pending reservation was visible as confirmed SID %d", got)
	}
	if got := allocator.PendingSID(key); got != 9 {
		t.Fatalf("pending reservation = %d, want 9", got)
	}
	if err := allocator.markSIDConfirmed(key, 9); err != nil {
		t.Fatal(err)
	}
	if got := allocator.PendingSID(key); got != 0 {
		t.Fatalf("confirmed reservation remained pending as SID %d", got)
	}
	if got := allocator.ReservedSID(key); got != 9 {
		t.Fatalf("confirmed reservation = %d, want 9", got)
	}
}

func TestReconcilePendingExSymbolMarkerRejectsForeignNamespace(t *testing.T) {
	root := filepath.Join(t.TempDir(), "recovery")
	row := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 23, Scope: "binance", Kind: orm.KindSpot, Symbol: "SOL/USDT"}}
	if _, err := writePendingExSymbolMarkerForNamespace(ormStorage.RecoverySync{}, root, "storage-a", []ExSymbolRecoveryRow{row}); err != nil {
		t.Fatal(err)
	}
	allocator := NewSIDAllocatorForNamespace("storage-b")
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	db := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
		t.Fatal("foreign namespace marker reached database visibility query")
		return nil
	}}
	err := reconcilePendingExSymbolMarkers(context.Background(), storagetest.TestQueries(t, db, false), state, root)
	if err == nil || !strings.Contains(err.Error(), "storage namespace") {
		t.Fatalf("foreign namespace reconciliation error = %v", err)
	}
	if got := allocator.PendingSID(orm.InstrumentKey(row.Scope, row.Symbol)); got != 0 {
		t.Fatalf("foreign marker reserved SID %d", got)
	}
}

func TestReconcileSharedSIDReservationForeignRowWaitsForVisibility(t *testing.T) {
	storage := storagetest.TestStorage(t, true)

	allocator := NewSIDAllocatorForNamespace("shared:" + t.Name())
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	row := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 23, Scope: "okx", Kind: orm.KindPerp, Symbol: "BTC/USDT"}}
	path, err := publishSharedSIDReservations(ormStorage.RecoverySync{}, allocator, []ExSymbolRecoveryRow{row})
	if err != nil {
		t.Fatal(err)
	}

	missing := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
		return ormtest.VisibilityRowStub{ScanX: func(...interface{}) error { return pgx.ErrNoRows }}
	}}
	if err := reconcileSharedSIDReservations(context.Background(), storage.NewQueries(missing), state, allocator); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("unresolved shared reservation was removed: %v", err)
	}
	if got := allocator.PendingSID(orm.InstrumentKey(row.Scope, row.Symbol)); got != row.ID {
		t.Fatalf("unresolved shared reservation SID = %d, want %d", got, row.ID)
	}

	visible := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
		return ExSymbolRecoveryDBRow(row, nil)
	}}
	if err := reconcileSharedSIDReservations(context.Background(), storage.NewQueries(visible), state, allocator); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("confirmed shared reservation was not removed: %v", err)
	}
	if got := allocator.ReservedSID(orm.InstrumentKey(row.Scope, row.Symbol)); got != row.ID {
		t.Fatalf("confirmed foreign reservation SID = %d, want %d", got, row.ID)
	}
}

func TestReadSharedSIDReservationMarkerRejectsIncompleteEntryAfterPublishedMarker(t *testing.T) {
	root := t.TempDir()
	allocator := NewSIDAllocatorForNamespace("test:" + t.Name())
	allocator.identityMu.Lock()
	allocator.reservationRoot = root
	allocator.identityMu.Unlock()
	row := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 23, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT"}}
	marker := exSymbolRecoveryMarker{
		Version:   exSymbolRecoveryVersion,
		CreatedAt: time.Now().UTC(),
		Namespace: allocator.Namespace(),
		Rows:      []ExSymbolRecoveryRow{row},
	}
	if _, err := persistExSymbolRecoveryMarker(ormStorage.RecoverySync{}, root, filepath.Join(root, sidReservationMarkerName), marker); err != nil {
		t.Fatal(err)
	}
	incomplete := filepath.Join(root, "sid-reservation~incomplete")
	if err := os.WriteFile(incomplete, []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}

	_, _, err := readSharedSIDReservationMarker(allocator)
	if err == nil || !strings.Contains(err.Error(), "incomplete shared SID reservation marker") {
		t.Fatalf("shared marker read error = %v, want incomplete marker error", err)
	}
}

func TestPublishSharedSIDReservationsResyncsExistingMarkerFileAndDirectory(t *testing.T) {
	hooks := &ormStorage.StorageHooks{}
	rs := ormStorage.RecoverySync{Hooks: hooks}
	root := t.TempDir()
	allocator := NewSIDAllocatorForNamespace("test:" + t.Name())
	allocator.identityMu.Lock()
	allocator.reservationRoot = root
	allocator.identityMu.Unlock()
	row := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 29, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT"}}
	path, err := publishSharedSIDReservations(rs, allocator, []ExSymbolRecoveryRow{row})
	if err != nil {
		t.Fatal(err)
	}

	var events []string
	hooks.SyncRecoveryFile = func(*os.File) error {
		events = append(events, "file")
		return nil
	}
	hooks.SyncRecoveryDir = func(dir string) error {
		if dir != root {
			return fmt.Errorf("unexpected directory sync: %s", dir)
		}
		events = append(events, "directory")
		return nil
	}

	if got, err := publishSharedSIDReservations(rs, allocator, []ExSymbolRecoveryRow{row}); err != nil || got != path {
		t.Fatalf("republish existing marker = (%q, %v), want %q", got, err, path)
	}
	if !reflect.DeepEqual(events, []string{"file", "directory"}) {
		t.Fatalf("existing marker durability sync order = %v, want file then directory", events)
	}
}

func TestRemovePendingExSymbolMarkerSyncsParentDirectory(t *testing.T) {
	hooks := &ormStorage.StorageHooks{}
	rs := ormStorage.RecoverySync{Hooks: hooks}
	root := t.TempDir()
	path := filepath.Join(root, "exsymbol-1.pending.json")
	if err := os.WriteFile(path, []byte("marker"), 0o600); err != nil {
		t.Fatal(err)
	}
	var synced string
	hooks.SyncRecoveryDir = func(dir string) error {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			return fmt.Errorf("marker still exists during directory sync: %v", err)
		}
		synced = dir
		return nil
	}

	if err := removePendingExSymbolMarker(rs, path); err != nil {
		t.Fatal(err)
	}
	if synced != root {
		t.Fatalf("synced directory = %q, want %q", synced, root)
	}
}

func TestRemovePendingExSymbolMarkerRestoresOnDirectorySyncFailure(t *testing.T) {
	hooks := &ormStorage.StorageHooks{}
	rs := ormStorage.RecoverySync{Hooks: hooks}
	root := t.TempDir()
	path := filepath.Join(root, "exsymbol-1.pending.json")
	want := []byte("marker")
	if err := os.WriteFile(path, want, 0o600); err != nil {
		t.Fatal(err)
	}
	hooks.SyncRecoveryDir = func(string) error { return errors.New("directory sync failed") }

	if err := removePendingExSymbolMarker(rs, path); err == nil {
		t.Fatal("marker removal unexpectedly succeeded")
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("recovery marker was not restored: %v", err)
	}
	if string(got) != string(want) {
		t.Fatalf("restored marker = %q, want %q", got, want)
	}
}

func TestRemovePendingExSymbolMarkerSyncsFileBeforeDirectory(t *testing.T) {
	hooks := &ormStorage.StorageHooks{}
	rs := ormStorage.RecoverySync{Hooks: hooks}
	root := t.TempDir()
	path := filepath.Join(root, "exsymbol-1.pending.json")
	if err := os.WriteFile(path, []byte("marker"), 0o600); err != nil {
		t.Fatal(err)
	}
	var events []string
	hooks.SyncRecoveryFile = func(*os.File) error {
		events = append(events, "file")
		return nil
	}
	hooks.SyncRecoveryDir = func(dir string) error {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			return fmt.Errorf("marker still exists during directory sync: %v", err)
		}
		events = append(events, "directory")
		if dir != root {
			return fmt.Errorf("unexpected directory sync: %s", dir)
		}
		return nil
	}

	if err := removePendingExSymbolMarker(rs, path); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(events, []string{"file", "directory"}) {
		t.Fatalf("removal durability sync order = %v, want file then directory", events)
	}
}

func TestRemovePendingExSymbolMarkerRowsPreservesUnresolvedRows(t *testing.T) {
	root := t.TempDir()
	rows := []ExSymbolRecoveryRow{
		{Instrument: orm.Instrument{ID: 11, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT"}},
		{Instrument: orm.Instrument{ID: 12, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT"}},
	}
	path, err := WritePendingExSymbolMarker(ormStorage.RecoverySync{}, root, rows)
	if err != nil {
		t.Fatal(err)
	}
	if err := removePendingExSymbolMarkerRows(ormStorage.RecoverySync{}, path, rows[1:]); err != nil {
		t.Fatal(err)
	}
	marker, err := readPendingExSymbolMarker(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(marker.Rows, rows[:1]) {
		t.Fatalf("remaining recovery rows = %+v, want %+v", marker.Rows, rows[:1])
	}
	if err := removePendingExSymbolMarkerRows(ormStorage.RecoverySync{}, path, rows[:1]); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("fully resolved marker still exists: %v", err)
	}
}

func TestWritePendingExSymbolMarkerSyncsNewDirectoryParentsBeforePublish(t *testing.T) {
	hooks := &ormStorage.StorageHooks{}
	rs := ormStorage.RecoverySync{Hooks: hooks}
	base := t.TempDir()
	root := filepath.Join(base, "nested", "recovery")
	var synced []string
	hooks.SyncRecoveryDir = func(dir string) error {
		synced = append(synced, dir)
		return qdbx.SyncDirectory(dir)
	}

	path, err := WritePendingExSymbolMarker(rs, root, []ExSymbolRecoveryRow{{Instrument: orm.Instrument{ID: 1, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT"}}})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{base, filepath.Join(base, "nested"), root}
	if !reflect.DeepEqual(synced, want) {
		t.Fatalf("directory sync order = %v, want %v", synced, want)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("published marker missing: %v", err)
	}
}

func TestWritePendingExSymbolMarkerRetainsPublishedFileWhenDirectorySyncFails(t *testing.T) {
	hooks := &ormStorage.StorageHooks{}
	rs := ormStorage.RecoverySync{Hooks: hooks}
	root := t.TempDir()
	var syncCalls int
	hooks.SyncRecoveryDir = func(dir string) error {
		syncCalls++
		if dir == root {
			return errors.New("published directory sync failed")
		}
		return qdbx.SyncDirectory(dir)
	}

	path, err := WritePendingExSymbolMarker(rs, root, []ExSymbolRecoveryRow{{Instrument: orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT"}}})
	if err == nil || !strings.Contains(err.Error(), "published directory sync failed") {
		t.Fatalf("write error = %v, want published directory sync failure", err)
	}
	if syncCalls != 1 {
		t.Fatalf("published marker directory sync calls = %d, want 1", syncCalls)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("published marker was lost after directory sync failure: %v", err)
	}
	if _, err := readPendingExSymbolMarker(path); err != nil {
		t.Fatalf("published marker became unreadable after directory sync failure: %v", err)
	}
}

func TestWritePendingExSymbolMarkerSyncsFileBeforeDirectory(t *testing.T) {
	hooks := &ormStorage.StorageHooks{}
	rs := ormStorage.RecoverySync{Hooks: hooks}
	root := t.TempDir()
	var events []string
	hooks.SyncRecoveryFile = func(*os.File) error {
		events = append(events, "file")
		return nil
	}
	hooks.SyncRecoveryDir = func(dir string) error {
		if dir != root {
			return fmt.Errorf("unexpected directory sync: %s", dir)
		}
		events = append(events, "directory")
		return nil
	}

	path, err := WritePendingExSymbolMarker(rs, root, []ExSymbolRecoveryRow{{Instrument: orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT"}}})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(events, []string{"file", "directory"}) {
		t.Fatalf("durability sync order = %v, want file then directory", events)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("published marker missing: %v", err)
	}
}

func TestWritePendingExSymbolMarkerDoesNotPublishWhenFileSyncFails(t *testing.T) {
	hooks := &ormStorage.StorageHooks{}
	rs := ormStorage.RecoverySync{Hooks: hooks}
	root := t.TempDir()
	wantErr := errors.New("file sync failed")
	directorySyncs := 0
	hooks.SyncRecoveryFile = func(*os.File) error { return wantErr }
	hooks.SyncRecoveryDir = func(string) error {
		directorySyncs++
		return nil
	}

	if _, err := WritePendingExSymbolMarker(rs, root, []ExSymbolRecoveryRow{{Instrument: orm.Instrument{ID: 8, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT"}}}); !errors.Is(err, wantErr) {
		t.Fatalf("write error = %v, want %v", err, wantErr)
	}
	if directorySyncs != 0 {
		t.Fatalf("directory was synced after file fsync failure: %d", directorySyncs)
	}
	markers, err := filepath.Glob(filepath.Join(root, exSymbolRecoveryMarkerPrefix+"*"+exSymbolRecoveryMarkerSuffix))
	if err != nil {
		t.Fatal(err)
	}
	if len(markers) != 0 {
		t.Fatalf("file-sync failure published markers: %v", markers)
	}
}

func TestFindPendingExSymbolMarkerMergesAndSyncsCompatibleRows(t *testing.T) {
	hooks := &ormStorage.StorageHooks{}
	rs := ormStorage.RecoverySync{Hooks: hooks}
	root := t.TempDir()
	first := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT"}}
	second := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 8, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT"}}
	path, err := WritePendingExSymbolMarker(rs, root, []ExSymbolRecoveryRow{first})
	if err != nil {
		t.Fatal(err)
	}
	var synced string
	hooks.SyncRecoveryDir = func(dir string) error {
		synced = dir
		return nil
	}

	got, err := findPendingExSymbolMarker(rs, root, "", []ExSymbolRecoveryRow{first, second})
	if err != nil || got != path {
		t.Fatalf("find/update marker = (%q, %v), want %q", got, err, path)
	}
	if synced != root {
		t.Fatalf("updated marker synced directory = %q, want %q", synced, root)
	}
	marker, err := readPendingExSymbolMarker(path)
	if err != nil {
		t.Fatal(err)
	}
	if !sameExSymbolRecoveryRows(marker.Rows, []ExSymbolRecoveryRow{first, second}) {
		t.Fatalf("merged marker rows = %+v", marker.Rows)
	}
}

func TestFindPendingExSymbolMarkerMergesMultipleOverlappingMarkers(t *testing.T) {
	root := t.TempDir()
	first := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT"}}
	second := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 8, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT"}}
	if _, err := WritePendingExSymbolMarker(ormStorage.RecoverySync{}, root, []ExSymbolRecoveryRow{first}); err != nil {
		t.Fatal(err)
	}
	if _, err := WritePendingExSymbolMarker(ormStorage.RecoverySync{}, root, []ExSymbolRecoveryRow{second}); err != nil {
		t.Fatal(err)
	}

	path, err := findPendingExSymbolMarker(ormStorage.RecoverySync{}, root, "", []ExSymbolRecoveryRow{first, second})
	if err != nil {
		t.Fatalf("merge multiple markers: %v", err)
	}
	if path == "" {
		t.Fatal("merge multiple markers returned no path")
	}
	markers, err := readPendingExSymbolMarkers(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(markers) != 1 {
		t.Fatalf("merged marker count = %d, want one: %+v", len(markers), markers)
	}
	if markers[0].path != path {
		t.Fatalf("returned marker path = %q, remaining path = %q", path, markers[0].path)
	}
	if !sameExSymbolRecoveryRows(markers[0].marker.Rows, []ExSymbolRecoveryRow{first, second}) {
		t.Fatalf("merged marker rows = %+v", markers[0].marker.Rows)
	}
}

func TestFindPendingExSymbolMarkerRetainsUpdatedStateWhenDirectorySyncFails(t *testing.T) {
	hooks := &ormStorage.StorageHooks{}
	rs := ormStorage.RecoverySync{Hooks: hooks}
	root := t.TempDir()
	first := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT"}}
	second := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 8, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT"}}
	path, err := WritePendingExSymbolMarker(rs, root, []ExSymbolRecoveryRow{first})
	if err != nil {
		t.Fatal(err)
	}
	hooks.SyncRecoveryDir = func(string) error { return errors.New("directory sync failed") }

	if _, err := findPendingExSymbolMarker(rs, root, "", []ExSymbolRecoveryRow{first, second}); err == nil {
		t.Fatal("marker update unexpectedly succeeded")
	}
	marker, err := readPendingExSymbolMarker(path)
	if err != nil {
		t.Fatalf("updated marker was not retained: %v", err)
	}
	if !sameExSymbolRecoveryRows(marker.Rows, []ExSymbolRecoveryRow{first, second}) {
		t.Fatalf("retained marker rows = %+v", marker.Rows)
	}
}

func TestReconcilePendingExSymbolMarkerReservesUnresolvedIdentityBeforeQuery(t *testing.T) {
	root := filepath.Join(t.TempDir(), "recovery")
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	row := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 23, Scope: "binance", Kind: orm.KindSpot, Symbol: "SOL/USDT"}}
	if _, err := WritePendingExSymbolMarker(ormStorage.RecoverySync{}, root, []ExSymbolRecoveryRow{row}); err != nil {
		t.Fatal(err)
	}
	queried := false
	db := &ormtest.VisibilityDBStub{
		ExecX: func(string, ...interface{}) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, nil
		},
		QueryRowX: func(_ string, args ...interface{}) pgx.Row {
			queried = true
			if got := allocator.PendingSID(orm.InstrumentKey(row.Scope, row.Symbol)); got != row.ID {
				return ormtest.VisibilityRowStub{ScanX: func(...interface{}) error {
					return fmt.Errorf("SID reservation was not published before visibility query: %d", got)
				}}
			}
			if args[0].(int32) != row.ID {
				t.Fatalf("queried sid = %v, want %d", args[0], row.ID)
			}
			return ExSymbolRecoveryDBRow(row, pgx.ErrNoRows)
		},
	}

	if err := reconcilePendingExSymbolMarkers(context.Background(), storagetest.TestQueries(t, db, false, storagetest.WithScriptedPoll(1)), state, root); err != nil {
		t.Fatal(err)
	}
	if !queried {
		t.Fatal("unresolved marker was not checked for visibility")
	}
	if got := allocator.PendingSID(orm.InstrumentKey(row.Scope, row.Symbol)); got != row.ID {
		t.Fatalf("unresolved identity reservation = %d, want %d", got, row.ID)
	}
}

type addSymbolsRetryScenario struct {
	storage     *ormStorage.Storage
	dataDir     string
	allocator   *SIDAllocator
	state       *Catalog
	row         ExSymbolRecoveryRow
	visible     bool
	inserts     int
	insertedSID int32
	db          *ormtest.VisibilityDBStub
}

func newAddSymbolsRetryScenario(t *testing.T) *addSymbolsRetryScenario {
	t.Helper()
	storage := storagetest.TestStorage(t, true, storagetest.WithScriptedPoll(1))

	dataDir := t.TempDir()
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), dataDir)
	CleanupSharedSIDReservations(t, allocator)
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	if err := BindExSymbolRecoveryDir(state, dataDir); err != nil {
		t.Fatal(err)
	}
	row := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 23, Scope: "binance", Kind: orm.KindSpot, Symbol: "SOL/USDT"}}
	if _, err := writePendingExSymbolMarkerForNamespace(ormStorage.RecoverySync{}, filepath.Join(dataDir, "recovery"), allocator.Namespace(), []ExSymbolRecoveryRow{row}); err != nil {
		t.Fatal(err)
	}
	scenario := &addSymbolsRetryScenario{
		storage:   storage,
		dataDir:   dataDir,
		allocator: allocator,
		state:     state,
		row:       row,
	}
	scenario.db = &ormtest.VisibilityDBStub{
		ExecX: func(_ string, args ...interface{}) (pgconn.CommandTag, error) {
			scenario.inserts++
			scenario.insertedSID = args[0].(int32)
			return pgconn.CommandTag{}, nil
		},
		QueryRowX: func(sql string, args ...interface{}) pgx.Row {
			if strings.Contains(sql, "SELECT max(sid)") {
				return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
					*dest[0].(**int32) = nil
					return nil
				}}
			}
			if !strings.Contains(sql, "LATEST BY sid") {
				t.Fatalf("unexpected query during unresolved retry: %s", sql)
			}
			if got := allocator.reservationSID(orm.InstrumentKey(row.Scope, row.Symbol)); got != row.ID {
				t.Fatalf("retry queried before reservation: %d sql=%q visible=%v", got, sql, scenario.visible)
			}
			if args[0].(int32) != row.ID {
				t.Fatalf("retry queried sid = %v, want %d", args[0], row.ID)
			}
			if !scenario.visible {
				return ExSymbolRecoveryDBRow(row, pgx.ErrNoRows)
			}
			return ExSymbolRecoveryDBRow(row, nil)
		},
	}
	return scenario
}

func (s *addSymbolsRetryScenario) add() (int64, error) {
	return On(s.storage.NewQueries(s.db)).WithCatalog(s.state).AddInstruments(context.Background(), []*orm.Instrument{{
		Scope: s.row.Scope, Kind: s.row.Kind, Symbol: s.row.Symbol,
	}})
}

func TestAddSymbolsRetryPermanentErrNoRowsReplaysMissingRowAndKeepsMarker(t *testing.T) {
	scenario := newAddSymbolsRetryScenario(t)

	n, err := scenario.add()
	var timeoutErr *errs.Error
	if n != 1 || err == nil || !errors.As(err, &timeoutErr) || timeoutErr.Code != core.ErrTimeout {
		t.Fatalf("AddSymbols unresolved retry = (%d, %v), want one retained reservation and a visibility timeout", n, err)
	}
	if scenario.inserts != 1 {
		t.Fatalf("unresolved retry inserted %d rows, want one recovery INSERT", scenario.inserts)
	}
	if got := scenario.state.Get(scenario.row.Scope, scenario.row.Symbol); got != nil {
		t.Fatalf("unresolved retry cached unconfirmed identity: %+v", got)
	}
	key := orm.InstrumentKey(scenario.row.Scope, scenario.row.Symbol)
	if got := scenario.allocator.ReservedSID(key); got != 0 {
		t.Fatalf("unresolved retry became confirmed reservation: %d", got)
	}
	if got := scenario.allocator.PendingSID(key); got != scenario.row.ID {
		t.Fatalf("unresolved retry lost pending SID: %d", got)
	}
	markers, globErr := filepath.Glob(filepath.Join(scenario.dataDir, "recovery", "exsymbol-*.pending.json"))
	if globErr != nil || len(markers) != 1 {
		t.Fatalf("unresolved retry recovery markers = %v, err=%v; want one retained marker", markers, globErr)
	}
	if _, marker, markerErr := readSharedSIDReservationMarker(scenario.allocator); markerErr != nil {
		t.Fatal(markerErr)
	} else if len(marker.Rows) != 1 || marker.Rows[0].ID != scenario.row.ID {
		t.Fatalf("unresolved retry shared marker = %+v, want retained sid %d", marker.Rows, scenario.row.ID)
	}
}

func TestAddSymbolsRetryReconcilesWhenMarkerBecomesVisible(t *testing.T) {
	scenario := newAddSymbolsRetryScenario(t)
	n, err := scenario.add()
	var timeoutErr *errs.Error
	if n != 1 || err == nil || !errors.As(err, &timeoutErr) || timeoutErr.Code != core.ErrTimeout {
		t.Fatalf("AddSymbols unresolved retry = (%d, %v), want retained pending marker and a visibility timeout", n, err)
	}
	if scenario.inserts != 1 {
		t.Fatalf("unresolved retry inserted %d rows, want one recovery INSERT", scenario.inserts)
	}

	scenario.visible = true
	n, err = scenario.add()
	if err != nil || n != 1 {
		t.Fatalf("AddSymbols visible retry = (%d, %v), want one reused symbol", n, err)
	}
	if scenario.inserts != 1 {
		t.Fatalf("visible retry inserted %d rows, want one recovery INSERT", scenario.inserts)
	}
	if got := scenario.state.Get(scenario.row.Scope, scenario.row.Symbol); got == nil || got.ID != scenario.row.ID {
		t.Fatalf("visible retry did not cache confirmed identity: %+v", got)
	}
	key := orm.InstrumentKey(scenario.row.Scope, scenario.row.Symbol)
	if got := scenario.allocator.PendingSID(key); got != 0 {
		t.Fatalf("visible retry retained pending SID: %d", got)
	}
	if got := scenario.allocator.ReservedSID(key); got != scenario.row.ID {
		t.Fatalf("visible retry did not confirm SID: %d", got)
	}
	markers, globErr := filepath.Glob(filepath.Join(scenario.dataDir, "recovery", "exsymbol-*.pending.json"))
	if globErr != nil || len(markers) != 0 {
		t.Fatalf("visible retry retained recovery marker: markers=%v err=%v", markers, globErr)
	}
	if path, marker, markerErr := readSharedSIDReservationMarker(scenario.allocator); markerErr != nil {
		t.Fatal(markerErr)
	} else if path != "" || len(marker.Rows) != 0 {
		t.Fatalf("visible retry retained shared marker: path=%q rows=%+v", path, marker.Rows)
	}
}

func TestAddSymbolsRecoversPartialBatchAndCleansMarkers(t *testing.T) {
	storage := storagetest.TestStorage(t, true, storagetest.WithScriptedPoll(1))

	dataDir := t.TempDir()
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), dataDir)
	CleanupSharedSIDReservations(t, allocator)
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	if err := BindExSymbolRecoveryDir(state, dataDir); err != nil {
		t.Fatal(err)
	}
	arg := []*orm.Instrument{
		{Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		{Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"},
	}
	rows := map[int32]ExSymbolRecoveryRow{
		1: recoveryRowOf(1, arg[0]),
		2: recoveryRowOf(2, arg[1]),
	}
	visible := make(map[int32]bool)
	writeTS := make(map[int32]time.Time)
	inserted := make([]int32, 0, 3)
	secondInsertErr := errors.New("second row insert failed")
	secondInsertFailed := false
	db := &ormtest.VisibilityDBStub{
		ExecX: func(sql string, args ...interface{}) (pgconn.CommandTag, error) {
			if !strings.Contains(sql, "INSERT INTO instrument_q") {
				t.Fatalf("unexpected Exec: %s", sql)
			}
			sid := args[0].(int32)
			ts := args[1].(time.Time)
			if previous, ok := writeTS[sid]; ok && !ts.Equal(previous) {
				t.Fatalf("SID %d recovery timestamp changed from %s to %s", sid, previous, ts)
			}
			writeTS[sid] = ts
			inserted = append(inserted, sid)
			if sid == 2 && !secondInsertFailed {
				secondInsertFailed = true
				return pgconn.CommandTag{}, secondInsertErr
			}
			visible[sid] = true
			return pgconn.NewCommandTag("INSERT 0 1"), nil
		},
		QueryRowX: func(sql string, args ...interface{}) pgx.Row {
			if strings.Contains(sql, "SELECT max(sid)") {
				return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
					*dest[0].(**int32) = nil
					return nil
				}}
			}
			if !strings.Contains(sql, "LATEST BY sid") {
				t.Fatalf("unexpected QueryRow: %s", sql)
			}
			sid := args[0].(int32)
			row := rows[sid]
			if !visible[sid] {
				return ExSymbolRecoveryDBRow(row, pgx.ErrNoRows)
			}
			return ExSymbolRecoveryDBRow(row, nil)
		},
	}

	n, err := On(storage.NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), arg)
	if n != 1 || !errors.Is(err, secondInsertErr) {
		t.Fatalf("partial AddSymbols = (%d, %v), want first row committed and second insert failure", n, err)
	}
	markers, err := readPendingExSymbolMarkers(filepath.Join(dataDir, "recovery"))
	if err != nil || len(markers) != 1 {
		t.Fatalf("partial recovery markers = %d/%v, want one marker", len(markers), err)
	}
	if markers[0].marker.Rows[0].Inserted == nil || !*markers[0].marker.Rows[0].Inserted ||
		markers[0].marker.Rows[1].Inserted == nil || *markers[0].marker.Rows[1].Inserted {
		t.Fatalf("partial marker insertion states = %+v, want [inserted, pending]", markers[0].marker.Rows)
	}

	n, err = On(storage.NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), arg)
	if err != nil || n != int64(len(arg)) {
		t.Fatalf("recovery AddSymbols = (%d, %v), want both symbols", n, err)
	}
	if !reflect.DeepEqual(inserted, []int32{1, 2, 2}) {
		t.Fatalf("physical INSERT SIDs = %v, want initial [1 2] plus recovery [2]", inserted)
	}
	markers, err = readPendingExSymbolMarkers(filepath.Join(dataDir, "recovery"))
	if err != nil || len(markers) != 0 {
		t.Fatalf("recovery markers after replay = %d/%v, want none", len(markers), err)
	}
	if path, marker, err := readSharedSIDReservationMarker(allocator); err != nil {
		t.Fatal(err)
	} else if path != "" || len(marker.Rows) != 0 {
		t.Fatalf("shared recovery marker after replay = path %q rows %+v, want none", path, marker.Rows)
	}
	for _, row := range rows {
		if got := state.BySID(row.ID); got == nil || got.Symbol != row.Symbol {
			t.Fatalf("recovered symbol %d was not cached: %+v", row.ID, got)
		}
	}
}

func TestReconcilePendingExSymbolMarkerRejectsSIDReservationConflict(t *testing.T) {
	root := filepath.Join(t.TempDir(), "recovery")
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	reservedKey := orm.InstrumentKey("binance", "BTC/USDT")
	if got := allocator.reserveSID(reservedKey, 23); got != 23 {
		t.Fatalf("initial reservation = %d, want 23", got)
	}
	conflict := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 23, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT"}}
	path, err := WritePendingExSymbolMarker(ormStorage.RecoverySync{}, root, []ExSymbolRecoveryRow{conflict})
	if err != nil {
		t.Fatal(err)
	}
	queries := 0
	db := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
		queries++
		return ExSymbolRecoveryDBRow(conflict, nil)
	}}

	err = reconcilePendingExSymbolMarkers(context.Background(), storagetest.TestQueries(t, db, false), state, root)
	if err == nil || !strings.Contains(err.Error(), "sid 23") {
		t.Fatalf("reconcile error = %v, want SID conflict", err)
	}
	if queries != 0 {
		t.Fatalf("SID conflict made %d visibility queries", queries)
	}
	if _, statErr := os.Stat(path); statErr != nil {
		t.Fatalf("conflicting marker was removed: %v", statErr)
	}
	if got := allocator.ReservedSID(orm.InstrumentKey(conflict.Scope, conflict.Symbol)); got != 0 {
		t.Fatalf("conflicting identity was reserved as sid %d", got)
	}
}

func TestReconcilePendingExSymbolMarkerRejectsCanonicalMetadataConflict(t *testing.T) {
	root := filepath.Join(t.TempDir(), "recovery")
	state := NewCatalogForVenue("binance")
	state.Cache(&orm.Instrument{ID: 23, Scope: "binance", Kind: orm.KindSpot, Symbol: "SOL/USDT", Base: "SOL", Quote: "USDT", ListMs: 10})
	conflict := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 23, Scope: "binance", Kind: orm.KindSpot, Symbol: "SOL/USDT", ListMs: 20}}
	path, err := WritePendingExSymbolMarker(ormStorage.RecoverySync{}, root, []ExSymbolRecoveryRow{conflict})
	if err != nil {
		t.Fatal(err)
	}
	queries := 0
	db := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
		queries++
		return ExSymbolRecoveryDBRow(conflict, nil)
	}}

	err = reconcilePendingExSymbolMarkers(context.Background(), storagetest.TestQueries(t, db, false), state, root)
	if err == nil || !strings.Contains(err.Error(), "canonical metadata") {
		t.Fatalf("reconcile error = %v, want canonical metadata conflict", err)
	}
	if queries != 0 {
		t.Fatalf("metadata conflict made %d visibility queries", queries)
	}
	if _, statErr := os.Stat(path); statErr != nil {
		t.Fatalf("conflicting marker was removed: %v", statErr)
	}
	if got := state.BySID(conflict.ID); got == nil || got.ListMs != 10 {
		t.Fatalf("canonical metadata was overwritten: %+v", got)
	}
}

func TestAddSymbolsReconcilesPendingMarkerBeforeNewBatch(t *testing.T) {
	storage := storagetest.TestStorage(t, true)

	dataDir := t.TempDir()
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), dataDir)
	CleanupSharedSIDReservations(t, allocator)
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	if err := BindExSymbolRecoveryDir(state, dataDir); err != nil {
		t.Fatal(err)
	}
	previous := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 17, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT"}}
	if _, err := WritePendingExSymbolMarker(ormStorage.RecoverySync{}, filepath.Join(dataDir, "recovery"), []ExSymbolRecoveryRow{previous}); err != nil {
		t.Fatal(err)
	}
	next := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 18, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT"}}
	inserts := 0
	db := &ormtest.VisibilityDBStub{
		ExecX: func(string, ...interface{}) (pgconn.CommandTag, error) {
			inserts++
			return pgconn.NewCommandTag("INSERT 0 1"), nil
		},
		QueryRowX: func(sql string, args ...interface{}) pgx.Row {
			if strings.Contains(sql, "SELECT max(sid)") {
				return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
					maxSID := previous.ID
					*dest[0].(**int32) = &maxSID
					return nil
				}}
			}
			if args[0].(int32) == previous.ID {
				return ExSymbolRecoveryDBRow(previous, nil)
			}
			return ExSymbolRecoveryDBRow(next, nil)
		},
	}

	n, err := On(storage.NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), []*orm.Instrument{{
		Scope: next.Scope, Kind: next.Kind, Symbol: next.Symbol,
	}})
	if err != nil || n != 1 {
		t.Fatalf("AddSymbols = (%d, %v), want one new row", n, err)
	}
	if inserts != 1 {
		t.Fatalf("new batch inserts = %d, want 1", inserts)
	}
	markers, err := filepath.Glob(filepath.Join(dataDir, "recovery", "exsymbol-*.pending.json"))
	if err != nil || len(markers) != 0 {
		t.Fatalf("confirmed old and new markers should be removed: markers=%v err=%v", markers, err)
	}
	for _, row := range []ExSymbolRecoveryRow{previous, next} {
		if got := state.BySID(row.ID); got == nil || got.Symbol != row.Symbol {
			t.Fatalf("row %d was not reconciled into state: %+v", row.ID, got)
		}
	}
}

func TestAddSymbolsReusesIdentityReservedByRecoveryBeforeInsert(t *testing.T) {
	storage := storagetest.TestStorage(t, true)

	dataDir := t.TempDir()
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), dataDir)
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	if err := BindExSymbolRecoveryDir(state, dataDir); err != nil {
		t.Fatal(err)
	}
	row := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 17, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT"}}
	if _, err := WritePendingExSymbolMarker(ormStorage.RecoverySync{}, filepath.Join(dataDir, "recovery"), []ExSymbolRecoveryRow{row}); err != nil {
		t.Fatal(err)
	}
	inserts := 0
	db := &ormtest.VisibilityDBStub{
		ExecX: func(string, ...interface{}) (pgconn.CommandTag, error) {
			inserts++
			return pgconn.CommandTag{}, nil
		},
		QueryRowX: func(sql string, _ ...interface{}) pgx.Row {
			if !strings.Contains(sql, "LATEST BY sid") {
				t.Fatalf("unexpected query after recovered reservation: %s", sql)
			}
			return ExSymbolRecoveryDBRow(row, nil)
		},
	}

	n, err := On(storage.NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), []*orm.Instrument{{
		Scope: row.Scope, Kind: row.Kind, Symbol: row.Symbol,
	}})
	if err != nil || n != 1 {
		t.Fatalf("AddSymbols = (%d, %v)", n, err)
	}
	if inserts != 0 {
		t.Fatalf("recovered identity was inserted again: %d", inserts)
	}
	if got := state.Get(row.Scope, row.Symbol); got == nil || got.ID != row.ID {
		t.Fatalf("recovered identity not reused: %+v", got)
	}
}

func TestReconcilePendingExSymbolMarkerRejectsMalformedBeforeChangingState(t *testing.T) {
	root := filepath.Join(t.TempDir(), "recovery")
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	if err := BindExSymbolRecoveryDir(state, filepath.Dir(root)); err != nil {
		t.Fatal(err)
	}
	visible := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 18, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT"}}
	unresolved := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 19, Scope: "binance", Kind: orm.KindSpot, Symbol: "SOL/USDT"}}
	pending, err := WritePendingExSymbolMarker(ormStorage.RecoverySync{}, root, []ExSymbolRecoveryRow{visible, unresolved})
	if err != nil {
		t.Fatal(err)
	}
	malformed := filepath.Join(root, "exsymbol-malformed.pending.json")
	if err := os.WriteFile(malformed, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	db := &ormtest.VisibilityDBStub{QueryRowX: func(_ string, args ...interface{}) pgx.Row {
		if args[0].(int32) == visible.ID {
			return ExSymbolRecoveryDBRow(visible, nil)
		}
		return ExSymbolRecoveryDBRow(unresolved, pgx.ErrNoRows)
	}}

	err = reconcilePendingExSymbolMarkers(context.Background(), storagetest.TestQueries(t, db, false), state, root)
	if err == nil || !strings.Contains(err.Error(), "decode exsymbol recovery marker") {
		t.Fatalf("reconcile error = %v, want malformed marker error", err)
	}
	for _, path := range []string{pending, malformed} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("unresolved marker %s was removed: %v", path, err)
		}
	}
	if got := state.BySID(visible.ID); got != nil {
		t.Fatalf("valid marker was partially reconciled before malformed marker rejection: %+v", got)
	}
	if got := state.BySID(unresolved.ID); got != nil {
		t.Fatalf("unresolved row was cached: %+v", got)
	}
	if got := allocator.max.Load(); got != 0 {
		t.Fatalf("malformed reconciliation fenced SID %d, want 0", got)
	}
}

func TestReconcilePendingExSymbolMarkerRejectsIncompleteTemporaryFile(t *testing.T) {
	root := filepath.Join(t.TempDir(), "recovery")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	tempMarker := filepath.Join(root, "exsymbol-1234-5678")
	if err := os.WriteFile(tempMarker, []byte("{\"version\":1"), 0o600); err != nil {
		t.Fatal(err)
	}
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	db := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
		t.Fatal("incomplete marker reached database visibility query")
		return nil
	}}

	err := reconcilePendingExSymbolMarkers(context.Background(), storagetest.TestQueries(t, db, false), state, root)
	if err == nil || !strings.Contains(err.Error(), "incomplete exsymbol recovery marker") {
		t.Fatalf("incomplete marker error = %v", err)
	}
	if allocator.max.Load() != 0 || state.MaxSID() != 0 {
		t.Fatalf("incomplete marker changed allocation state: allocator=%d state=%d", allocator.max.Load(), state.MaxSID())
	}
	if _, err := os.Stat(tempMarker); err != nil {
		t.Fatalf("incomplete marker was removed: %v", err)
	}
}

func TestAddSymbolsMalformedRecoveryMarkerBlocksAllocationAndInsert(t *testing.T) {
	storage := storagetest.TestStorage(t, true)

	dataDir := t.TempDir()
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), dataDir)
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	if err := BindExSymbolRecoveryDir(state, dataDir); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(dataDir, "recovery", "exsymbol-malformed.pending.json")
	if err := os.MkdirAll(filepath.Dir(marker), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(marker, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	dbCalls := 0
	db := &ormtest.VisibilityDBStub{
		ExecX: func(string, ...interface{}) (pgconn.CommandTag, error) {
			dbCalls++
			return pgconn.CommandTag{}, nil
		},
		QueryRowX: func(string, ...interface{}) pgx.Row {
			dbCalls++
			return ormtest.VisibilityRowStub{ScanX: func(...interface{}) error { return nil }}
		},
	}

	n, err := On(storage.NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), []*orm.Instrument{{
		Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT",
	}})
	if n != 0 || err == nil || !strings.Contains(err.Error(), "decode exsymbol recovery marker") {
		t.Fatalf("AddSymbols = (%d, %v), want malformed marker error", n, err)
	}
	if dbCalls != 0 {
		t.Fatalf("malformed marker allowed %d database calls", dbCalls)
	}
	if state.MaxSID() != 0 || allocator.max.Load() != 0 || state.SymbolCount() != 0 {
		t.Fatalf("malformed marker changed state: max=%d allocator=%d symbols=%v",
			state.MaxSID(), allocator.max.Load(), state.ListVenue(""))
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("malformed marker was not retained: %v", err)
	}
}

// A catalog holds every scope, so the marker of an instrument of another venue is reconciled like any other
// (the old single-venue state skipped it): the row is verified, cached, its SID fenced and the marker removed.
func TestReconcilePendingExSymbolMarkerOfAnotherScopeIsConfirmedAndFencesSID(t *testing.T) {
	root := filepath.Join(t.TempDir(), "recovery")
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	if err := BindExSymbolRecoveryDir(state, filepath.Dir(root)); err != nil {
		t.Fatal(err)
	}
	other := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 101, Scope: "okx", Kind: orm.KindPerp, Symbol: "BTC/USDT"}}
	path, err := WritePendingExSymbolMarker(ormStorage.RecoverySync{}, root, []ExSymbolRecoveryRow{other})
	if err != nil {
		t.Fatal(err)
	}
	queries := 0
	db := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
		queries++
		return ExSymbolRecoveryDBRow(other, nil)
	}}

	if err := reconcilePendingExSymbolMarkers(context.Background(), storagetest.TestQueries(t, db, false), state, root); err != nil {
		t.Fatal(err)
	}
	if queries == 0 {
		t.Fatal("marker of another scope was not verified against the database")
	}
	if got := state.BySID(other.ID); got == nil || got.Scope != "okx" || got.Symbol != other.Symbol {
		t.Fatalf("marker of another scope was not cached: %+v", got)
	}
	if got := state.Get("okx", other.Symbol); got == nil || got.ID != other.ID {
		t.Fatalf("identity of another scope = %+v", got)
	}
	if _, err := state.Resolve(other.Symbol); err == nil {
		t.Fatal("instrument of another venue answered for the default venue")
	}
	if got := allocator.max.Load(); got != other.ID {
		t.Fatalf("marker SID was not fenced: max=%d want=%d", got, other.ID)
	}
	if got := allocator.ReservedSID(orm.InstrumentKey(other.Scope, other.Symbol)); got != other.ID {
		t.Fatalf("confirmed reservation = %d, want %d", got, other.ID)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("confirmed marker was not removed: %v", err)
	}
}

func TestReconcilePendingExSymbolMarkerPropagatesHardQueryFailure(t *testing.T) {
	root := filepath.Join(t.TempDir(), "recovery")
	state := NewCatalogForVenue("binance")
	row := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 19, Scope: "binance", Kind: orm.KindSpot, Symbol: "SOL/USDT"}}
	path, err := WritePendingExSymbolMarker(ormStorage.RecoverySync{}, root, []ExSymbolRecoveryRow{row})
	if err != nil {
		t.Fatal(err)
	}
	want := errors.New("scan failed")
	db := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
		return ormtest.VisibilityRowStub{ScanX: func(...interface{}) error { return want }}
	}}

	err = reconcilePendingExSymbolMarkers(context.Background(), storagetest.TestQueries(t, db, false), state, root)
	if !errors.Is(err, want) {
		t.Fatalf("reconcile error = %v, want %v", err, want)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("hard failure removed recovery marker: %v", err)
	}
}

func TestReconcilePendingExSymbolMarkerRejectsVisibleMetadataConflict(t *testing.T) {
	root := filepath.Join(t.TempDir(), "recovery")
	state := NewCatalogForVenue("binance")
	want := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 19, Scope: "binance", Kind: orm.KindSpot, Symbol: "SOL/USDT"}}
	actual := want
	actual.Symbol = "ETH/USDT"
	path, err := WritePendingExSymbolMarker(ormStorage.RecoverySync{}, root, []ExSymbolRecoveryRow{want})
	if err != nil {
		t.Fatal(err)
	}
	db := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
		return ExSymbolRecoveryDBRow(actual, nil)
	}}

	err = reconcilePendingExSymbolMarkers(context.Background(), storagetest.TestQueries(t, db, false), state, root)
	if err == nil || !strings.Contains(err.Error(), "metadata conflict") {
		t.Fatalf("reconcile error = %v, want metadata conflict", err)
	}
	if _, statErr := os.Stat(path); statErr != nil {
		t.Fatalf("conflicting recovery marker was removed: %v", statErr)
	}
	if state.BySID(actual.ID) != nil {
		t.Fatal("conflicting visible row was cached")
	}
}

func TestAddSymbolsHardVisibilityFailureKeepsRecoveryMarker(t *testing.T) {
	storage := storagetest.TestStorage(t, true)

	dataDir := t.TempDir()
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), dataDir)
	CleanupSharedSIDReservations(t, allocator)
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	if err := BindExSymbolRecoveryDir(state, dataDir); err != nil {
		t.Fatal(err)
	}
	want := errors.New("connection lost")
	db := &ormtest.VisibilityDBStub{
		ExecX: func(string, ...interface{}) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag("INSERT 0 1"), nil
		},
		QueryRowX: func(sql string, _ ...interface{}) pgx.Row {
			if strings.Contains(sql, "SELECT max(sid)") {
				return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
					*dest[0].(**int32) = nil
					return nil
				}}
			}
			return ormtest.VisibilityRowStub{ScanX: func(...interface{}) error { return want }}
		},
	}

	n, err := On(storage.NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), []*orm.Instrument{{
		Scope: "binance", Kind: orm.KindSpot, Symbol: "ADA/USDT", Base: "ADA", Quote: "USDT",
	}})
	if n != 1 || !errors.Is(err, want) {
		t.Fatalf("AddSymbols = (%d, %v), want inserted row and hard visibility error", n, err)
	}
	markers, globErr := filepath.Glob(filepath.Join(dataDir, "recovery", "exsymbol-*.pending.json"))
	if globErr != nil || len(markers) != 1 {
		t.Fatalf("hard failure must retain one recovery marker: markers=%v err=%v", markers, globErr)
	}
}

func TestAddSymbolsStopsBeforeInsertWhenRecoveryDirectorySyncFails(t *testing.T) {
	storage := storagetest.TestStorage(t, true)
	storage.Opts.Hooks.SyncRecoveryDir = func(string) error { return errors.New("directory sync failed") }

	dataDir := t.TempDir()
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), dataDir)
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	if err := BindExSymbolRecoveryDir(state, dataDir); err != nil {
		t.Fatal(err)
	}
	inserts := 0
	db := &ormtest.VisibilityDBStub{
		ExecX: func(string, ...interface{}) (pgconn.CommandTag, error) {
			inserts++
			return pgconn.CommandTag{}, nil
		},
		QueryRowX: func(string, ...interface{}) pgx.Row {
			return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
				*dest[0].(**int32) = nil
				return nil
			}}
		},
	}

	n, err := On(storage.NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), []*orm.Instrument{{
		Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
	}})
	if n != 0 || err == nil || !strings.Contains(err.Error(), "directory sync failed") {
		t.Fatalf("AddSymbols = (%d, %v), want directory sync failure", n, err)
	}
	if inserts != 0 {
		t.Fatalf("database insert ran after directory sync failure: %d", inserts)
	}
	markers, globErr := filepath.Glob(filepath.Join(dataDir, "recovery", "exsymbol-*.pending.json"))
	if globErr != nil || len(markers) != 0 {
		t.Fatalf("marker must not be published before directory sync succeeds: markers=%v err=%v", markers, globErr)
	}
}

func TestExplicitSymbolStateRequiresRecoveryDirectoryBinding(t *testing.T) {
	storage := storagetest.TestStorage(t, true)
	t.Setenv("BanDataDir", t.TempDir())
	marker := filepath.Join(config.ResolveDataDir(""), "recovery", "exsymbol-malformed.pending.json")
	if err := os.MkdirAll(filepath.Dir(marker), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(marker, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	state := NewCatalog()
	dbCalls := 0
	db := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
		dbCalls++
		return ormtest.VisibilityRowStub{}
	}}

	_, err := On(storage.NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), nil)
	if err == nil || !strings.Contains(err.Error(), "no recovery directory") {
		t.Fatalf("unbound explicit state error = %v", err)
	}
	if dbCalls != 0 {
		t.Fatalf("unbound explicit state made %d database calls", dbCalls)
	}
}

// recoveryRowOf is the pending recovery row of item once it is assigned sid id.
func recoveryRowOf(id int32, item *orm.Instrument) ExSymbolRecoveryRow {
	return pendingExSymbolRows([]*orm.Instrument{item}, []int32{id})[0]
}

// A first sync records written rows in the markers a batch at a time, not with one synced rewrite per row.
func TestAddSymbolsMarksInsertedRowsInBatches(t *testing.T) {
	storage := storagetest.TestStorage(t, true, storagetest.WithScriptedPoll(1))
	dataDir := t.TempDir()
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), dataDir)
	CleanupSharedSIDReservations(t, allocator)
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	if err := BindExSymbolRecoveryDir(state, dataDir); err != nil {
		t.Fatal(err)
	}
	total := insertMarkBatch + 2
	arg := make([]*orm.Instrument, total)
	for i := range arg {
		base := fmt.Sprintf("C%d", i)
		arg[i] = &orm.Instrument{Scope: "binance", Kind: orm.KindSpot, Symbol: base + "/USDT", Base: base, Quote: "USDT"}
	}
	stop := errors.New("process stops")
	marked := map[int]int{} // inserts seen -> rows recorded as inserted at that moment
	count := 0
	db := &ormtest.VisibilityDBStub{
		ExecX: func(string, ...interface{}) (pgconn.CommandTag, error) {
			count++
			if count == 10 || count == total {
				markers, err := readPendingExSymbolMarkers(filepath.Join(dataDir, "recovery"))
				if err != nil || len(markers) != 1 {
					t.Fatalf("markers = %d/%v", len(markers), err)
				}
				for _, row := range markers[0].marker.Rows {
					if !exSymbolRecoveryRowNeedsReplay(row) {
						marked[count]++
					}
				}
			}
			if count == total {
				return pgconn.CommandTag{}, stop
			}
			return pgconn.NewCommandTag("INSERT 0 1"), nil
		},
		QueryRowX: func(string, ...interface{}) pgx.Row {
			return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
				*dest[0].(**int32) = nil
				return nil
			}}
		},
	}
	n, err := On(storage.NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), arg)
	if n != int64(total-1) || !errors.Is(err, stop) {
		t.Fatalf("AddInstruments = (%d, %v)", n, err)
	}
	if marked[10] != 0 || marked[total] != insertMarkBatch {
		t.Fatalf("rows marked at insert 10 / %d = %d / %d, want 0 / %d", total, marked[10], marked[total], insertMarkBatch)
	}
	markers, err := readPendingExSymbolMarkers(filepath.Join(dataDir, "recovery"))
	if err != nil || len(markers) != 1 {
		t.Fatalf("markers = %d/%v", len(markers), err)
	}
	for i, row := range markers[0].marker.Rows {
		if want := i == total-1; exSymbolRecoveryRowNeedsReplay(row) != want {
			t.Fatalf("row %d needs replay = %v, want %v", i, !want, want)
		}
	}
}
