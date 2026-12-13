package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestBackendClassifyError(t *testing.T) {
	pg, quest := &PgBackend{}, &QuestBackend{}
	cases := []struct {
		name string
		b    interface{ ClassifyError(error) orm.ErrKind }
		err  error
		want orm.ErrKind
	}{
		{"pg no rows", pg, fmt.Errorf("scan: %w", pgx.ErrNoRows), orm.ErrNotFound},
		{"quest no rows", quest, pgx.ErrNoRows, orm.ErrNotFound},
		{"pg canceled", pg, fmt.Errorf("q: %w", context.Canceled), orm.ErrCanceled},
		{"quest deadline", quest, context.DeadlineExceeded, orm.ErrCanceled},
		{"pg unique", pg, &pgconn.PgError{Code: "23505"}, orm.ErrConflict},
		{"pg undefined table", pg, &pgconn.PgError{Code: "42P01"}, orm.ErrSchema},
		{"pg query canceled", pg, &pgconn.PgError{Code: "57014"}, orm.ErrCanceled},
		{"pg other sqlstate", pg, &pgconn.PgError{Code: "22012"}, 0},
		{"quest duplicate column", quest, errors.New("ERROR: Duplicate column [name=x]"), orm.ErrConflict},
		{"quest invalid column", quest, errors.New("Invalid column: x"), orm.ErrSchema},
		{"quest missing table", quest, errors.New("table does not exist [table=t]"), orm.ErrSchema},
		{"quest unrelated", quest, errors.New("boom"), 0},
		{"nil", pg, nil, 0},
	}
	for _, c := range cases {
		if got := c.b.ClassifyError(c.err); got != c.want {
			t.Errorf("%s: kind=%v want %v", c.name, got, c.want)
		}
	}
}

func TestNewDbErrTypedChain(t *testing.T) {
	src := &pgconn.PgError{Code: "23505", Message: "duplicate key"}
	e := NewDbErr(core.ErrDbExecFail, fmt.Errorf("insert: %w", src))
	if e.Code != core.ErrDbExecFail {
		t.Fatalf("code=%d", e.Code)
	}
	if !errors.Is(e, orm.ErrConflict) || errors.Is(e, orm.ErrNotFound) {
		t.Fatalf("kind sentinels wrong for %v", e)
	}
	var de *orm.DBError
	if !errors.As(e, &de) || de.Kind != orm.ErrConflict || de.Retry {
		t.Fatalf("DBError=%+v", de)
	}
	var pgErr *pgconn.PgError
	if !errors.As(e, &pgErr) || pgErr != src {
		t.Fatal("driver error must stay reachable through the chain")
	}
	if m := e.Message(); !strings.Contains(m, "insert") || !strings.Contains(m, "duplicate key") {
		t.Fatalf("message changed: %q", e.Message())
	}

	conn := NewDbErr(core.ErrDbReadFail, io.EOF)
	if conn.Code != core.ErrDbConnFail || !orm.IsRetryable(conn) || !errors.Is(conn, orm.ErrBackend) {
		t.Fatalf("transient failure: code=%d retry=%v", conn.Code, orm.IsRetryable(conn))
	}
	if again := NewDbErr(core.ErrDbExecFail, conn); again != conn {
		t.Fatal("an existing *errs.Error must be kept as is")
	}
	nf := NewDbErr(core.ErrDbReadFail, pgx.ErrNoRows)
	if !IsNotFound(nf) || !IsNotFound(pgx.ErrNoRows) || IsNotFound(errors.New("x")) {
		t.Fatal("IsNotFound")
	}
}

func TestNotVisibleErrKeepsCodeAndMessage(t *testing.T) {
	e := orm.NotVisibleErr("row not visible: sid=%d", 7)
	if e.Code != core.ErrDbReadFail || !IsNotVisible(e) || e.Message() != "row not visible: sid=7" {
		t.Fatalf("got %v code=%d", e.Message(), e.Code)
	}
	to := orm.NotVisibleTimeoutErr("window")
	var ee *errs.Error
	if !errors.As(to, &ee) || ee.Code != core.ErrTimeout || !errors.Is(to, orm.ErrNotVisible) || IsConflict(to) {
		t.Fatal("timeout variant")
	}
}
