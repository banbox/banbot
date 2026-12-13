package storage

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
)

func TestAbortQuestRewritePreservesIntentUntilCleanupSucceeds(t *testing.T) {
	for _, kind := range []string{"table", "compact"} {
		t.Run(kind, func(t *testing.T) {
			store := qdbx.NewMemIntentStore()
			if err := store.Save(&qdbx.Intent{Version: 1, Source: "source", Temp: "tmp", Backup: "backup", Kind: kind}); err != nil {
				t.Fatal(err)
			}
			swapper := newTestStorage(t, true, withMemIntents(store)).swapper()
			db := &ormtest.FailedRewriteCleanupDB{Fail: true}
			cause := errors.New("rename source to backup failed")
			err := swapper.Abort(context.Background(), db, "source", "tmp", cause)
			if !errors.Is(err, cause) || !strings.Contains(err.Error(), "temporary cleanup failed") || !store.Pending("source") {
				t.Fatalf("failed cleanup lost recovery state: %v, pending=%v", err, store.Pending("source"))
			}
			db.Fail = false
			err = swapper.Abort(context.Background(), db, "source", "tmp", cause)
			if !errors.Is(err, cause) || store.Pending("source") {
				t.Fatalf("successful cleanup retained recovery state: %v, pending=%v", err, store.Pending("source"))
			}
		})
	}
}
