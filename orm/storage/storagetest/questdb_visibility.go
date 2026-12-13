package storagetest

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
	"github.com/jackc/pgx/v5"
)

// questScriptedPoll replaces the visibility polling loop by at most checks evaluations without sleeping; a check
// that never holds ends in a timeout.
func QuestScriptedPoll(checks int) storage.StorageOption {
	return WithVisibilityPoll(func(_ context.Context, _ qdbx.Window, check func() (bool, error)) (bool, error) {
		for i := 0; i < checks; i++ {
			ok, err := check()
			if err != nil {
				return false, err
			}
			if ok {
				return true, nil
			}
		}
		return false, nil
	})
}

// klineRowNeverVisibleDB answers the row probe with "not visible" and the
// wal_tables() probe with the given state.
func KlineRowNeverVisibleDB(t *testing.T, suspended bool, walErr error) storage.DBTX {
	t.Helper()
	return ormtest.WalProbeDB{VisibilityDBStub: &ormtest.VisibilityDBStub{
		QueryRowX: func(sql string, args ...interface{}) pgx.Row {
			if strings.Contains(sql, "wal_tables()") {
				if len(args) != 1 || args[0] != "bar_crypto_1m" {
					t.Fatalf("unexpected wal_tables args: %v", args)
				}
				return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
					if walErr != nil {
						return walErr
					}
					*dest[0].(*int64) = 9
					*dest[1].(*int64) = 4
					*dest[2].(*bool) = suspended
					return nil
				}}
			}
			return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
				*dest[0].(*bool) = false
				return nil
			}}
		},
	}}
}
