package orm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type memFakeVersion struct {
	ts  time.Time
	row membershipRow
}

type memFakeMark struct {
	ts      time.Time
	state   MembershipSyncState
	deleted bool
}

// memFakeDB emulates membership / membership_sync of either backend. On QuestDB the tables keep every version
// and inserted versions stay invisible until the max(ts) probe of their table has been asked applyAfter times
// (never when applyAfter < 0), which is how a WAL table behaves between commit and apply.
type memFakeDB struct {
	quest bool

	rows, pendingRows   []memFakeVersion
	marks, pendingMarks []memFakeMark

	applyAfter           int
	holdMarks            bool // the watermark versions never apply inside a wait
	rowProbes, markProbe int
	walLag               map[string]int // table -> polls that still report unapplied transactions (-1: forever)
	walSuspended         map[string]bool
	walProbes            map[string]int
	log                  []string // "exec <table>" in call order
	seq                  int64
}

func newMemFakeDB(quest bool) *memFakeDB {
	return &memFakeDB{quest: quest, walLag: map[string]int{}, walSuspended: map[string]bool{}, walProbes: map[string]int{}}
}

// apply makes every pending QuestDB version visible, as the WAL apply job eventually does.
func (db *memFakeDB) apply() {
	db.rows, db.pendingRows = append(db.rows, db.pendingRows...), nil
	db.marks, db.pendingMarks = append(db.marks, db.pendingMarks...), nil
}

func (db *memFakeDB) nextTS() time.Time {
	db.seq++
	return time.UnixMicro(db.seq)
}

func (db *memFakeDB) execs(table string) int {
	n := 0
	for _, entry := range db.log {
		if entry == "exec "+table {
			n++
		}
	}
	return n
}

// current is the newest visible version of every key, tombstones included.
func (db *memFakeDB) current() []membershipRow {
	type key struct {
		group string
		membershipKey
	}
	latest := map[key]memFakeVersion{}
	for _, v := range db.rows {
		k := key{v.row.Group, v.row.key()}
		if !v.ts.Before(latest[k].ts) {
			latest[k] = v
		}
	}
	out := make([]membershipRow, 0, len(latest))
	for _, v := range latest {
		out = append(out, v.row)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Group != b.Group {
			return a.Group < b.Group
		}
		if a.Sid != b.Sid {
			return a.Sid < b.Sid
		}
		return a.StartMS < b.StartMS
	})
	return out
}

func (db *memFakeDB) Exec(_ context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	switch {
	case strings.HasPrefix(sql, "INSERT INTO "+membershipTableQ+" (ts,grp,sid,start_ms,end_ms,weight,is_deleted)"):
		db.log = append(db.log, "exec "+membershipTableQ)
		lits := adjFakeRowLiterals(sql)
		if !db.quest || len(lits)*6 != len(args) {
			return pgconn.CommandTag{}, errors.New("membership insert: rows and arguments do not match")
		}
		for i, lit := range lits {
			a := args[i*6:]
			db.pendingRows = append(db.pendingRows, memFakeVersion{ts: a[0].(time.Time), row: membershipRow{
				Membership: Membership{Group: a[1].(string), Sid: a[2].(int32), StartMS: a[3].(int64), EndMS: a[4].(int64), Weight: a[5].(float64)},
				deleted:    strings.HasSuffix(strings.Trim(lit, "()"), ",true")}})
		}
	case strings.HasPrefix(sql, "INSERT INTO "+membershipSyncTableQ+" (ts,grp,source,through_ms,snapshot_ms,updated_ms,is_deleted)"):
		db.log = append(db.log, "exec "+membershipSyncTableQ)
		if !db.quest {
			return pgconn.CommandTag{}, errors.New("QuestDB statement on PostgreSQL: " + sql)
		}
		db.pendingMarks = append(db.pendingMarks, memFakeMark{ts: args[0].(time.Time), deleted: strings.HasSuffix(sql, ",true)"),
			state: MembershipSyncState{Group: args[1].(string), Source: args[2].(string), ThroughMS: args[3].(int64),
				SnapshotMS: args[4].(int64), UpdatedMS: args[5].(int64)}})
	case strings.HasPrefix(sql, "INSERT INTO "+membershipTablePg+" (grp, sid, start_ms, end_ms, weight)"):
		db.log = append(db.log, "exec "+membershipTablePg)
		if db.quest {
			return pgconn.CommandTag{}, errors.New("PostgreSQL statement on QuestDB: " + sql)
		}
		db.rows = append(db.rows, memFakeVersion{ts: db.nextTS(), row: membershipRow{Membership: Membership{
			Group: args[0].(string), Sid: args[1].(int32), StartMS: args[2].(int64), EndMS: args[3].(int64), Weight: args[4].(float64)}}})
	case strings.HasPrefix(sql, "DELETE FROM "+membershipTablePg+" WHERE grp = $1 AND sid = $2 AND start_ms = $3"):
		db.log = append(db.log, "exec "+membershipTablePg)
		db.rows = append(db.rows, memFakeVersion{ts: db.nextTS(), row: membershipRow{deleted: true, Membership: Membership{
			Group: args[0].(string), Sid: args[1].(int32), StartMS: args[2].(int64)}}})
	case strings.HasPrefix(sql, "INSERT INTO "+membershipSyncTablePg+" (grp, source, through_ms, snapshot_ms, updated_ms)"):
		db.log = append(db.log, "exec "+membershipSyncTablePg)
		db.marks = append(db.marks, memFakeMark{ts: db.nextTS(), state: MembershipSyncState{Group: args[0].(string),
			Source: args[1].(string), ThroughMS: args[2].(int64), SnapshotMS: args[3].(int64), UpdatedMS: args[4].(int64)}})
	default:
		return pgconn.CommandTag{}, errors.New("unexpected Exec: " + sql)
	}
	return pgconn.CommandTag{}, nil
}

var (
	memFakeGroupArg = regexp.MustCompile(`grp = \$(\d+)`)
	memFakeAtArg    = regexp.MustCompile(`start_ms <= \$(\d+)`)
	memFakeSidList  = regexp.MustCompile(`sid IN \(([\d,]+)\)`)
	memFakeGroupIn  = regexp.MustCompile(`grp IN \(([^)]+)\)`)
)

func (db *memFakeDB) Query(_ context.Context, sql string, args ...interface{}) (pgx.Rows, error) {
	if db.quest != strings.Contains(sql, "LATEST BY") {
		return nil, errors.New("query does not match the backend: " + sql)
	}
	if strings.HasPrefix(sql, "SELECT through_ms, snapshot_ms, updated_ms FROM") {
		var best *memFakeMark
		for i, mark := range db.marks {
			if mark.state.Group == args[0].(string) && mark.state.Source == args[1].(string) && (best == nil || !mark.ts.Before(best.ts)) {
				best = &db.marks[i]
			}
		}
		if best == nil || best.deleted {
			return newFakeRows(nil), nil
		}
		return newFakeRows([][]any{{best.state.ThroughMS, best.state.SnapshotMS, best.state.UpdatedMS}}), nil
	}
	table := membershipTablePg
	if db.quest {
		table = membershipTableQ
	}
	if !strings.Contains(sql, " FROM "+table) {
		return nil, errors.New("unexpected Query: " + sql)
	}
	keep := func(row membershipRow) bool {
		if row.deleted && (!db.quest || strings.Contains(sql, "coalesce(is_deleted, false) = false")) {
			return false
		}
		if m := memFakeGroupArg.FindStringSubmatch(sql); m != nil {
			n, _ := strconv.Atoi(m[1])
			if row.Group != args[n-1].(string) {
				return false
			}
		}
		if m := memFakeGroupIn.FindStringSubmatch(sql); m != nil && !strings.Contains(","+m[1]+",", ",'"+row.Group+"',") {
			return false
		}
		if m := memFakeSidList.FindStringSubmatch(sql); m != nil && !strings.Contains(","+m[1]+",", fmt.Sprintf(",%d,", row.Sid)) {
			return false
		}
		if m := memFakeAtArg.FindStringSubmatch(sql); m != nil {
			n, _ := strconv.Atoi(m[1])
			if !row.Covers(args[n-1].(int64)) {
				return false
			}
		}
		return true
	}
	var out [][]any
	seen := map[any]bool{}
	for _, row := range db.current() {
		if !keep(row) {
			continue
		}
		switch {
		case strings.HasPrefix(sql, "SELECT DISTINCT sid"):
			if !seen[row.Sid] {
				seen[row.Sid] = true
				out = append(out, []any{row.Sid})
			}
		case strings.HasPrefix(sql, "SELECT DISTINCT grp"):
			if !seen[row.Group] {
				seen[row.Group] = true
				out = append(out, []any{row.Group})
			}
		case db.quest:
			out = append(out, []any{row.Group, row.Sid, row.StartMS, row.EndMS, row.Weight, row.deleted})
		default:
			out = append(out, []any{row.Group, row.Sid, row.StartMS, row.EndMS, row.Weight})
		}
	}
	if strings.HasPrefix(sql, "SELECT DISTINCT sid") {
		sort.Slice(out, func(i, j int) bool { return out[i][0].(int32) < out[j][0].(int32) })
	}
	return newFakeRows(out), nil
}

func (db *memFakeDB) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	switch {
	case strings.HasPrefix(sql, "SELECT sequencerTxn, writerTxn, suspended"):
		table := args[0].(string)
		db.walProbes[table]++
		writer := int64(7)
		if db.walLag[table] != 0 {
			if db.walLag[table] > 0 {
				db.walLag[table]--
			}
			writer = 6
		}
		return fakeRow{vals: []any{int64(7), writer, db.walSuspended[table]}}
	case strings.HasPrefix(sql, "SELECT coalesce(cast(max(ts) as long), 0) FROM"):
		return fakeRow{vals: []any{int64(0)}}
	case strings.HasPrefix(sql, "SELECT max(ts) FROM "+membershipTableQ+" WHERE grp = $1"):
		db.rowProbes++
		if db.applyAfter >= 0 && db.rowProbes > db.applyAfter {
			db.rows, db.pendingRows = append(db.rows, db.pendingRows...), nil
		}
		var maxTS any
		for _, v := range db.rows {
			if v.row.Group == args[0].(string) && (maxTS == nil || v.ts.After(maxTS.(time.Time))) {
				maxTS = v.ts
			}
		}
		return fakeRow{vals: []any{maxTS}}
	case strings.HasPrefix(sql, "SELECT max(ts) FROM "+membershipSyncTableQ+" WHERE grp = $1"):
		db.markProbe++
		if !db.holdMarks && db.applyAfter >= 0 && db.markProbe > db.applyAfter {
			db.marks, db.pendingMarks = append(db.marks, db.pendingMarks...), nil
		}
		var maxTS any
		for _, v := range db.marks {
			if v.state.Group == args[0].(string) && (maxTS == nil || v.ts.After(maxTS.(time.Time))) {
				maxTS = v.ts
			}
		}
		return fakeRow{vals: []any{maxTS}}
	}
	return fakeRow{err: errors.New("unexpected QueryRow: " + sql)}
}

func (db *memFakeDB) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	panic("unexpected CopyFrom call")
}

// newMemTestQueries returns a query handle on a new fake database. waitChecks is the poll budget of every
// QuestDB wait.
func newMemTestQueries(t *testing.T, quest bool, waitChecks int) (*Queries, *memFakeDB) {
	t.Helper()
	installMetadataVersionTestRoot(t)
	installQuestWaitScript(t, waitChecks)
	installCompactWaitScript(t, waitChecks)
	previous := IsQuestDB
	IsQuestDB = quest
	t.Cleanup(func() { IsQuestDB = previous })
	db := newMemFakeDB(quest)
	identity := fmt.Sprintf("test:%s:%p:%d", t.Name(), db, time.Now().UnixNano())
	storage := &Storage{questDB: quest, identity: identity, testDB: db}
	t.Cleanup(func() { _ = os.RemoveAll(storage.ProcessLockRoot()) })
	return storage.NewQueries(db), db
}

func memBothBackends(t *testing.T, run func(t *testing.T, quest bool)) {
	t.Helper()
	t.Run("questdb", func(t *testing.T) { run(t, true) })
	t.Run("timescale", func(t *testing.T) { run(t, false) })
}
