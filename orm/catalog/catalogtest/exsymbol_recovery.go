package catalogtest

import (
	"testing"

	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/jackc/pgx/v5"
)

func CleanupSharedSIDReservations(t *testing.T, allocator *catalog.SIDAllocator) {
	t.Helper()
	cleanup := func() {
		if err := catalog.ClearSharedSIDReservations(ormStorage.RecoverySync{}, allocator); err != nil {
			t.Errorf("clear shared SID reservations during cleanup: %v", err)
		}
	}
	// Clear a marker left by an interrupted test run before the test publishes
	// its own rows, then repeat the cleanup after the test completes.
	cleanup()
	t.Cleanup(cleanup)
}

// exSymbolRecoveryDBRow is the instrument_q row of a recovery row as a read returns it.
func ExSymbolRecoveryDBRow(row catalog.ExSymbolRecoveryRow, err error) pgx.Row {
	if err != nil {
		return ormtest.FakeRow{Err: err}
	}
	item := row.Instrument.Clone()
	if !row.WriteTS.IsZero() {
		item.Ver = row.WriteTS.UnixMicro()
	}
	return ormtest.InstrumentFakeRow(item)
}
