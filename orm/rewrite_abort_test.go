package orm

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/qdbx"
	"github.com/jackc/pgx/v5/pgconn"
)

type failedRewriteCleanupDB struct{ fail bool }

func (db *failedRewriteCleanupDB) Exec(context.Context, string, ...interface{}) (pgconn.CommandTag, error) {
	if db.fail {
		return pgconn.CommandTag{}, errors.New("temporary cleanup failed")
	}
	return pgconn.CommandTag{}, nil
}

func TestAbortQuestRewritePreservesIntentUntilCleanupSucceeds(t *testing.T) {
	for _, kind := range []string{"table", "compact"} {
		t.Run(kind, func(t *testing.T) {
			store := qdbx.NewMemIntentStore()
			if err := store.Save(&qdbx.Intent{Version: 1, Source: "source", Temp: "tmp", Backup: "backup", Kind: kind}); err != nil {
				t.Fatal(err)
			}
			swapper := testStorage(t, true, withMemIntents(store)).swapper()
			db := &failedRewriteCleanupDB{fail: true}
			cause := errors.New("rename source to backup failed")
			err := swapper.Abort(context.Background(), db, "source", "tmp", cause)
			if !errors.Is(err, cause) || !strings.Contains(err.Error(), "temporary cleanup failed") || !store.Pending("source") {
				t.Fatalf("failed cleanup lost recovery state: %v, pending=%v", err, store.Pending("source"))
			}
			db.fail = false
			err = swapper.Abort(context.Background(), db, "source", "tmp", cause)
			if !errors.Is(err, cause) || store.Pending("source") {
				t.Fatalf("successful cleanup retained recovery state: %v, pending=%v", err, store.Pending("source"))
			}
		})
	}
}
