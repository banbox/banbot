package series

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// pendingQuestDB scripts the QuestDB side of the recovery of one pending-insert marker (sid 1, 1m, bars of
// [100000, 700000)): the marker row, the WAL state of the bar table and the stored bar times.
type pendingQuestDB struct {
	mu       sync.Mutex
	barTable string
	walSeq   int64 // sequencerTxn of the bar table
	walWrite func() int64
	suspend  bool
	times    []int64
	execs    []string
	walReads int
}

func (d *pendingQuestDB) db() storage.DBTX {
	return ormtest.WalProbeDB{VisibilityDBStub: &ormtest.VisibilityDBStub{
		ExecX: func(sql string, _ ...interface{}) (pgconn.CommandTag, error) {
			d.mu.Lock()
			defer d.mu.Unlock()
			d.execs = append(d.execs, sql)
			return pgconn.CommandTag{}, nil
		},
		QueryX: func(sql string, _ ...interface{}) (pgx.Rows, error) {
			if strings.Contains(sql, "cast(ts as long)/1000 from "+d.barTable) {
				rows := make([][]any, len(d.times))
				for i, ts := range d.times {
					rows[i] = []any{ts}
				}
				return ormtest.NewInterfaceRows(rows), nil
			}
			return nil, errors.New("unexpected query: " + sql)
		},
		QueryRowX: func(sql string, args ...interface{}) pgx.Row {
			switch {
			case strings.Contains(sql, "wal_tables()"):
				if args[0] == d.barTable {
					d.mu.Lock()
					d.walReads++
					written := d.walWrite()
					d.mu.Unlock()
					return ormtest.ScriptedRow{Values: []any{d.walSeq, written, d.suspend}}
				}
				return ormtest.ScriptedRow{Values: []any{int64(0), int64(0), false}}
			case strings.Contains(sql, "FROM ins_kline_q"):
				return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
					*dest[0].(*int32) = 1
					*dest[1].(*string) = "1m"
					*dest[2].(*time.Time) = time.UnixMicro(5)
					*dest[3].(*int64) = 100_000
					*dest[4].(*int64) = 700_000
					return nil
				}}
			}
			return ormtest.ScriptedRow{Values: []any{int64(0)}}
		},
	}}
}

func pendingIns(t *testing.T) *orm.Instrument {
	t.Helper()
	return &orm.Instrument{ID: 1, Scope: "X", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
}

// QuestDB: the rows of an interrupted insert are not yet applied (WAL lag). The marker must stay, nothing is
// deleted or recorded, the ownership is released again and the caller sees a keep, not an error.
func TestRecoverOrphanInsQuestKeepsMarkerOnVisibilityTimeout(t *testing.T) {
	ins := pendingIns(t)
	d := &pendingQuestDB{barTable: ins.BarTable("1m"), walSeq: 7, walWrite: func() int64 { return 6 }, times: []int64{100_000}}
	q := On(storagetest.TestQueries(t, d.db(), true, storagetest.QuestScriptedPoll(3)))
	for i := 0; i < 2; i++ { // the second pass proves the ownership was released
		out, err := q.RecoverOrphanIns(context.Background(), 1, "1m", ins)
		if err != nil || out != OrphanKept {
			t.Fatalf("pass %d: outcome=%v err=%v, want the marker kept", i, out, err)
		}
	}
	if len(d.execs) != 0 {
		t.Fatalf("a marker whose rows are not visible was changed: %v", d.execs)
	}
}

// QuestDB: the poll path waits for the WAL to apply; once applied with no stored rows the marker is deleted and no
// range is recorded.
func TestRecoverOrphanInsQuestRecoversWhenWalApplied(t *testing.T) {
	ins := pendingIns(t)
	reads := 0
	d := &pendingQuestDB{barTable: ins.BarTable("1m"), walSeq: 7}
	d.walWrite = func() int64 {
		reads++
		if reads < 3 {
			return 6
		}
		return 7
	}
	q := On(storagetest.TestQueries(t, d.db(), true, storagetest.QuestScriptedPoll(5)))
	out, err := q.RecoverOrphanIns(context.Background(), 1, "1m", ins)
	if err != nil || out != OrphanRecovered {
		t.Fatalf("outcome=%v err=%v, want recovered", out, err)
	}
	if d.walReads != 3 {
		t.Fatalf("polled the WAL %d times, want 3", d.walReads)
	}
	if len(d.execs) != 1 || !strings.Contains(d.execs[0], "INSERT INTO ins_kline_q") {
		t.Fatalf("want exactly the marker deletion, got %v", d.execs)
	}
}

// A suspended WAL never applies: the recovery reports it as an error and leaves the marker alone.
func TestRecoverOrphanInsQuestSuspendedWalFails(t *testing.T) {
	ins := pendingIns(t)
	d := &pendingQuestDB{barTable: ins.BarTable("1m"), walSeq: 7, walWrite: func() int64 { return 6 }, suspend: true}
	q := On(storagetest.TestQueries(t, d.db(), true, storagetest.QuestScriptedPoll(3)))
	out, err := q.RecoverOrphanIns(context.Background(), 1, "1m", ins)
	if err == nil || out == OrphanRecovered {
		t.Fatalf("outcome=%v err=%v, want a failure", out, err)
	}
	if len(d.execs) != 0 {
		t.Fatalf("marker changed on a suspended WAL: %v", d.execs)
	}
}

// UpdatePendingIns (process start) passes every marker through RecoverOrphanIns: a kept marker is no failure.
func TestUpdatePendingInsKeepsInvisibleMarker(t *testing.T) {
	ins := pendingIns(t)
	d := &pendingQuestDB{barTable: ins.BarTable("1m"), walSeq: 7, walWrite: func() int64 { return 6 }}
	base := d.db().(ormtest.WalProbeDB)
	base.QueryX = func(sql string, args ...interface{}) (pgx.Rows, error) {
		if strings.Contains(sql, "FROM ins_kline_q") {
			return ormtest.NewInterfaceRows([][]any{{int32(1), "1m", time.UnixMicro(5), int64(100_000), int64(700_000)}}), nil
		}
		return nil, errors.New("unexpected query: " + sql)
	}
	q := On(storagetest.TestQueries(t, base, true, storagetest.QuestScriptedPoll(2)))
	q.SymbolSrc = pendingSymbols{ins}
	if err := q.UpdatePendingIns(context.Background()); err != nil {
		t.Fatalf("UpdatePendingIns: %v", err)
	}
	if len(d.execs) != 0 {
		t.Fatalf("marker changed: %v", d.execs)
	}
}

type pendingSymbols struct{ ins *orm.Instrument }

func (s pendingSymbols) BySID(id int32) *orm.Instrument {
	if id == s.ins.ID {
		return s.ins
	}
	return nil
}

// The holes of an aggregated run are only read from the table once its WAL is applied: a timeout or a suspended
// WAL records nothing.
func TestRepairAggHolesQuestWaitsForTableWal(t *testing.T) {
	ins := pendingIns(t)
	for _, suspended := range []bool{false, true} {
		d := &pendingQuestDB{barTable: ins.BarTable("5m"), walSeq: 7, walWrite: func() int64 { return 6 }, suspend: suspended}
		q := On(storagetest.TestQueries(t, d.db(), true, storagetest.QuestScriptedPoll(3)))
		err := q.repairAggHoles(context.Background(), 1, "5m", d.barTable, [2]int64{0, 900_000})
		if err == nil {
			t.Fatalf("suspended=%v: a table with pending writes must fail the repair", suspended)
		}
		if len(d.execs) != 0 || d.walReads == 0 {
			t.Fatalf("suspended=%v: execs=%v walReads=%d", suspended, d.execs, d.walReads)
		}
	}
}
