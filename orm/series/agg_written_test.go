package series

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Whether a coarse bar is stored decides whether it is overwritten: it is only read once the table's pending
// writes are applied, and a timeout writes nothing.
func TestUpdateBigHyperWrittenWaitsBeforeOverwriting(t *testing.T) {
	applied := false
	var reads, writes int
	db := walStub{applied: &applied, VisibilityDBStub: &ormtest.VisibilityDBStub{
		QueryX: func(sql string, _ ...interface{}) (pgx.Rows, error) {
			if !applied {
				t.Fatalf("read before the WAL was applied: %s", sql)
			}
			reads++
			if strings.Contains(sql, "bar_crypto_5m") {
				return ormtest.NewInterfaceRows([][]any{{int64(600_000)}}), nil
			}
			return ormtest.NewInterfaceRows(nil), nil
		},
		ExecX: func(string, ...interface{}) (pgconn.CommandTag, error) {
			writes++
			return pgconn.CommandTag{}, nil
		},
	}}
	q := On(storagetest.TestQueries(t, db, true, storagetest.QuestScriptedPoll(2)))
	ins := &orm.Instrument{ID: 1, Kind: orm.KindSpot, Symbol: "BTC/USDT"}
	// the fetched range starts inside the 5m bucket of minute 10 and stored nothing
	fetched := orm.MSRange{Start: 780_000, Stop: 900_000}
	err := q.UpdateBigHyperWritten(context.Background(), ins, "1m", fetched, orm.MSRange{})
	if err == nil || reads != 0 || writes != 0 {
		t.Fatalf("lagging table: err=%v reads=%d writes=%d", err, reads, writes)
	}
}
