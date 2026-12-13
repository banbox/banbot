package catalog

import (
	"testing"

	"github.com/banbox/banbot/orm"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/jackc/pgx/v5"
)

func CleanupSharedSIDReservations(t *testing.T, allocator *SIDAllocator) {
	t.Helper()
	cleanup := func() {
		_, marker, err := readSharedSIDReservationMarker(allocator)
		if err != nil {
			t.Errorf("read shared SID reservation marker during cleanup: %v", err)
			return
		}
		if len(marker.Rows) > 0 {
			if err := removeSharedSIDReservations(ormStorage.RecoverySync{}, allocator, marker.Rows); err != nil {
				t.Errorf("remove shared SID reservation marker during cleanup: %v", err)
			}
		}
	}
	// Clear a marker left by an interrupted test run before the test publishes
	// its own rows, then repeat the cleanup after the test completes.
	cleanup()
	t.Cleanup(cleanup)
}

// exSymbolRecoveryDBRow is the instrument_q row of a recovery row as a read returns it.
func ExSymbolRecoveryDBRow(row ExSymbolRecoveryRow, err error) pgx.Row {
	if err != nil {
		return orm.FakeRow{Err: err}
	}
	return orm.InstrumentFakeRow(row.exSymbol())
}
