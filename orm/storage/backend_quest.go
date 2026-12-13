package storage

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// questBackend is the QuestDB Backend. Versioned tables are append-only WAL tables read with LATEST BY; every
// write is asynchronous, so the operations that precede a dependent read wait for visibility through qdbx.
type QuestBackend struct {
	dialectBase
	S *Storage
}

// questVersionBatch bounds one versioned INSERT: far below the 65535 protocol limit for every spec.
const questVersionBatch = 1000

func (*QuestBackend) Kind() BackendKind { return BackendQuest }

func (*QuestBackend) ColumnType(c *ColSpec) string { return questType(c) }

func (b *QuestBackend) LatestPerKey(table string, keys []string, orderCol, where string) string {
	return "SELECT * FROM " + table + " LATEST BY " + strings.Join(keys, ", ") + where
}

func (b *QuestBackend) Table(spec *TableSpec) string { return spec.Quest }

func (b *QuestBackend) HasTombstone(*TableSpec) bool { return true }

func (b *QuestBackend) DDL(spec *TableSpec) []string { return []string{spec.questDDL(b)} }

func (b *QuestBackend) ReadLock(ctx context.Context, table string) (func(), error) {
	return b.S.LockCompactTableRead(ctx, table)
}

func (b *QuestBackend) BeginWrite(ctx context.Context, q *Queries, spec *TableSpec, what string) (func(), error) {
	release, err := b.S.LockCompactTableRead(ctx, spec.Quest)
	if err != nil {
		return nil, err
	}
	if err := WaitForQuestWalApplied(ctx, q, spec.Quest, what); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

func (b *QuestBackend) AwaitVersion(ctx context.Context, q *Queries, spec *TableSpec, scopeCol string, scope any, want time.Time) error {
	return WaitForQuestTimestampVisible(ctx, q, "SELECT max(ts) FROM "+spec.Quest+" WHERE "+scopeCol+" = $1", []any{scope}, want,
		func() error {
			return errs.NewMsg(core.ErrDbReadFail, "questdb row version not visible before timeout: table=%s %s=%v", spec.Quest, scopeCol, scope)
		})
}

func (b *QuestBackend) SelectCurrent(spec *TableSpec, cols []string, f CurrentFilter, tail string) (string, []any) {
	var args []any
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	keyConds := renderConds(f.Keys, arg)
	factConds := renderConds(f.Facts, arg)
	if !f.Tombstones {
		factConds = append([]string{"coalesce(is_deleted, false) = false"}, factConds...)
	}
	inner := b.LatestPerKey(spec.Quest, spec.KeyCols(), "ts", whereOf(keyConds))
	return "SELECT " + strings.Join(cols, ", ") + " FROM (" + inner + ")" + whereOf(factConds) + tail, args
}

// insertSQL renders the versioned INSERT of n rows of spec. ts is bound first, then every non-boolean column;
// boolean columns and is_deleted are written as literals, like the other metadata tables do. deleted holds the
// tombstone literal of each row; boolIdx lists the positions of boolean columns in spec order.
func (b *QuestBackend) InsertSQL(spec *TableSpec, rows [][]any, deleted []bool) (string, []any) {
	var sb strings.Builder
	sb.WriteString("INSERT INTO " + spec.Quest + " (ts")
	for i := range spec.Cols {
		sb.WriteByte(',')
		sb.WriteString(spec.Cols[i].Name)
	}
	sb.WriteString(",is_deleted) VALUES ")
	args := make([]any, 0, len(rows)*(len(spec.Cols)+1))
	var buf []byte
	for r, row := range rows {
		if r > 0 {
			sb.WriteByte(',')
		}
		buf = append(buf[:0], '(')
		buf = append(buf, '$')
		buf = strconv.AppendInt(buf, int64(len(args)+1), 10)
		args = append(args, nil) // ts, filled by the caller
		for c := range spec.Cols {
			buf = append(buf, ',')
			if spec.Cols[c].Type == ColBool {
				v, _ := row[c].(bool)
				buf = append(buf, BoolLit(v)...)
				continue
			}
			buf = append(buf, '$')
			buf = strconv.AppendInt(buf, int64(len(args)+1), 10)
			args = append(args, row[c])
		}
		buf = append(buf, ',')
		buf = append(buf, BoolLit(deleted[r])...)
		buf = append(buf, ')')
		sb.Write(buf)
	}
	return sb.String(), args
}

func (b *QuestBackend) AppendVersions(ctx context.Context, q *Queries, spec *TableSpec, rows [][]any, deleted []bool, opts AppendOpts) ([]time.Time, error) {
	first, err := q.ReserveMetadataVersions(ctx, spec.Quest, len(rows), opts.Floor)
	if err != nil {
		return nil, err
	}
	stride := 1
	for i := range spec.Cols {
		if spec.Cols[i].Type != ColBool {
			stride++
		}
	}
	stamps := make([]time.Time, len(rows))
	for off := 0; off < len(rows); off += questVersionBatch {
		end := min(off+questVersionBatch, len(rows))
		sqlText, args := b.InsertSQL(spec, rows[off:end], deleted[off:end])
		for i := 0; i < end-off; i++ {
			stamps[off+i] = first.Add(time.Duration(off+i) * time.Microsecond)
			args[i*stride] = stamps[off+i]
		}
		if _, err := q.DB.Exec(ctx, sqlText, args...); err != nil {
			return nil, err
		}
	}
	return stamps, nil
}

func (b *QuestBackend) BulkInsert(ctx context.Context, q *Queries, req *BulkInsert) (int64, error) {
	return b.S.questBulkInsert(ctx, q, req)
}
