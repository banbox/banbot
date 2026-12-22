package series

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type srangeQueryRecorder struct {
	sqls []string
	args [][]any
}

func (r *srangeQueryRecorder) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (r *srangeQueryRecorder) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	r.sqls, r.args = append(r.sqls, sql), append(r.args, args)
	return nil, errors.New("recorded")
}

func (r *srangeQueryRecorder) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	r.sqls, r.args = append(r.sqls, sql), append(r.args, args)
	return srangeZeroRow{}
}

func (r *srangeQueryRecorder) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, nil
}

type srangeZeroRow struct{}

func (srangeZeroRow) Scan(...any) error { return nil }

// The gap list of a symbol runs on both engines: TimescaleDB has neither LATEST BY nor sranges_q.
func TestFindSRangesSQLPerEngine(t *testing.T) {
	hasData := false
	for _, quest := range []bool{false, true} {
		db := &srangeQueryRecorder{}
		q := storagetest.TestQueries(t, db, quest)
		_, _, err := On(q).FindSRanges(context.Background(), FindSRangesArgs{Sid: 1, TimeFrame: "1h' OR '1'='1", Start: 1, Stop: 2, HasData: &hasData, Offset: 3, Limit: 5})
		if err == nil || len(db.sqls) != 2 {
			t.Fatalf("quest=%v: queries = %q, err = %v", quest, db.sqls, err)
		}
		for i, sql := range db.sqls {
			if got := strings.Contains(sql, "LATEST BY") && strings.Contains(sql, "sranges_q"); got != quest {
				t.Fatalf("quest=%v: versioned read = %v:\n%s", quest, got, sql)
			}
			if strings.Contains(sql, "'1'='1") {
				t.Fatalf("request text reached the SQL:\n%s", sql)
			}
			for n := range db.args[i] {
				if !strings.Contains(sql, fmt.Sprintf("$%d", n+1)) {
					t.Fatalf("quest=%v: argument %d is not bound:\n%s %#v", quest, n+1, sql, db.args[i])
				}
			}
		}
		if page := db.sqls[1]; quest != strings.Contains(page, "LIMIT 3, 8") {
			t.Fatalf("quest=%v: page clause:\n%s", quest, page)
		}
	}
}
