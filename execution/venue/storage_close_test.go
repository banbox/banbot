package venue

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
)


func TestSQLiteCanceledTransactionCloseReleasesFile(t *testing.T) {
	for range 100 {
		path := filepath.Join(t.TempDir(), "canceled.db")
		store, err := storepkg.OpenStoreWithLeaseDir(path, testIntent(ledger.Buy).Account, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		err = store.Commit(ctx, func(tx *storepkg.StoreTxn) error {
			if _, err := tx.Repo.AccountCheckpoint(); err != nil {
				return err
			}
			cancel()
			return nil
		})
		cancel()
		if err == nil {
			t.Fatal("canceled transaction committed")
		}
		if !errors.Is(err, context.Canceled) && err.Error() != "sql: transaction has already been committed or rolled back" {
			t.Fatal(err)
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		if stats := store.Db.Stats(); stats.InUse != 0 || stats.OpenConnections != 0 {
			t.Fatal("closed pool retained connections", stats)
		}
		if err := os.Remove(path); err != nil {
			t.Fatal("closed execution database remains locked", err)
		}
	}
}


func TestSQLiteCanceledReadsFinalizeBeforeClose(t *testing.T) {
	for _, kind := range []string{"rows", "row"} {
		t.Run(kind, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "reads.db")
			store, err := storepkg.OpenStoreWithLeaseDir(path, testIntent(ledger.Buy).Account, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			fundStrategies(t, store)
			ctx, cancel := context.WithCancel(context.Background())
			err = store.Commit(ctx, func(tx *storepkg.StoreTxn) error {
				cancel()
				if kind == "rows" {
					rows, err := tx.Repo.StrategyCashes()
					if len(rows) != 0 {
						t.Fatal("canceled rows continued reading")
					}
					return err
				}
				_, err := tx.Repo.AccountCheckpoint()
				return err
			})
			cancel()
			if !errors.Is(err, context.Canceled) {
				t.Fatal("read cancellation lost", err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			if stats := store.Db.Stats(); stats.InUse != 0 || stats.OpenConnections != 0 {
				t.Fatal("closed pool retained read", stats)
			}
			if err := os.Remove(path); err != nil {
				t.Fatal("read statement leaked Windows handle", err)
			}
		})
	}
}
