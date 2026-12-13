package series

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestTransferPoolWrapperBeginsBeforeSavepoint(t *testing.T) {
	q := ormStorage.TestQueries(t, &ormStorage.SubQueries{Db: orm.BeginDelegatingDB{}}, false)
	_, err := On(q).insertOHLCVSeriesPg(orm.BarFamilyByName(orm.BarFamilyCrypto), "1d", nil)
	if err == nil || !strings.Contains(err.Error(), context.Canceled.Error()) {
		t.Fatalf("did not call underlying Begin: %v", err)
	}
}

func TestTransferTransactionClassification(t *testing.T) {
	for _, db := range []ormStorage.DBTX{(*pgx.Conn)(nil), (*pgxpool.Conn)(nil), (*pgxpool.Pool)(nil), &ormStorage.SubQueries{Db: orm.BeginDelegatingDB{}}, &ormStorage.SubQueries{Db: &ormStorage.SubQueries{Db: orm.BeginDelegatingDB{}}}} {
		if isOHLCVTransaction(db) {
			t.Fatalf("root %T mistaken for transaction", db)
		}
	}
	tx := &TransferWriteTx{}
	if !isOHLCVTransaction(tx) || !isOHLCVTransaction(&ormStorage.SubQueries{Db: tx}) {
		t.Fatal("actual transaction not recognized")
	}
}

type transferRootDB struct {
	ormStorage.DBTX
	tx     *transferCommitTx
	begins int
}

func (d *transferRootDB) Begin(context.Context) (pgx.Tx, error) { d.begins++; return d.tx, nil }

type transferCommitTx struct {
	TransferWriteTx
	commits int
}

func (d *transferCommitTx) Commit(context.Context) error { d.commits++; return nil }

func (d *transferCommitTx) Rollback(context.Context) error { return nil }

func TestTransferWrappedRootCommitsAndOuterTransactionRemainsOwned(t *testing.T) {
	tx := &transferCommitTx{}
	root := &transferRootDB{tx: tx}
	q := ormStorage.TestQueries(t, &ormStorage.SubQueries{Db: root}, false)
	rows := []*orm.DataSeries{{Sid: 99, TimeMS: 1735689600000, EndMS: 1735776000000, Values: map[string]any{"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 3.0}}}
	if _, err := On(q).insertOHLCVSeriesPg(orm.BarFamilyByName(orm.BarFamilyCrypto), "1d", rows); err != nil {
		t.Fatal(err)
	}
	if root.begins != 1 || tx.commits != 1 || len(tx.Execs) < 2 || !strings.HasPrefix(tx.Execs[0], "SAVEPOINT ") {
		t.Fatalf("root transaction missing: begins=%d commits=%d execs=%v", root.begins, tx.commits, tx.Execs)
	}
	outer := ormStorage.TestQueries(t, &ormStorage.SubQueries{Db: tx}, false)
	if _, err := On(outer).insertOHLCVSeriesPg(orm.BarFamilyByName(orm.BarFamilyCrypto), "1d", rows); err != nil {
		t.Fatal(err)
	}
	if tx.commits != 1 {
		t.Fatal("writer committed caller-owned outer transaction")
	}
}

func TestTransferAlreadyCanceledDoesNotBegin(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	root := &TransferContextRoot{Tx: &TransferContextTx{}}
	q := ormStorage.NewWithStorage(root, &ormStorage.Storage{}).WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{ClockValid: true, NowMS: 1736294400000})
	if _, err := On(q).Insert(ctx, InsertRequest{TimeFrame: "1d", Sid: 99, Rows: nil}); err == nil {
		t.Fatal("canceled write succeeded")
	}
	if root.BeginCtx != nil {
		t.Fatal("canceled write began transaction")
	}
}
