package ormtest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func AssertExSymbolVisibilityTimeout(t *testing.T, n int64, err error) {
	t.Helper()
	var timeoutErr *errs.Error
	if n != 1 || err == nil || !errors.As(err, &timeoutErr) || timeoutErr.Code != core.ErrTimeout ||
		!strings.Contains(timeoutErr.Short(), "instrument rows not visible before timeout") {
		t.Fatalf("AddSymbols = (%d, %v), want one logical symbol and a visibility timeout", n, err)
	}
}

// These test doubles predate identity-keyed QueryRow calls. Keep their
// existing SID-oriented callbacks for the visibility/recovery tests while
// exposing the narrow canonical lookup used by AddSymbols.
func (*VisibilityDBStub) LookupQuestCanonicalExSymbol(context.Context, string, string) (*orm.Instrument, error) {
	return nil, nil
}

func (s *SidAllocDBStub) LookupQuestCanonicalExSymbol(_ context.Context, scope, symbol string) (*orm.Instrument, error) {
	key := orm.InstrumentKey(scope, symbol)
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if id, ok := s.Identities[key]; ok {
		if item, exists := s.Items[id]; exists {
			copyItem := item
			return &copyItem, nil
		}
	}
	for _, item := range s.Items {
		if orm.InstrumentKey(item.Scope, item.Symbol) == key {
			copyItem := item
			return &copyItem, nil
		}
	}
	return nil, nil
}

type CanonicalExSymbolQueryDBStub struct {
	Row  pgx.Row
	Sql  string
	Args []interface{}
}

func (s *CanonicalExSymbolQueryDBStub) Exec(context.Context, string, ...interface{}) (pgconn.CommandTag, error) {
	panic("unexpected Exec call")
}

func (s *CanonicalExSymbolQueryDBStub) Query(context.Context, string, ...interface{}) (pgx.Rows, error) {
	panic("unexpected Query call")
}

func (s *CanonicalExSymbolQueryDBStub) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	s.Sql = sql
	s.Args = append([]interface{}(nil), args...)
	return s.Row
}

func (s *CanonicalExSymbolQueryDBStub) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	panic("unexpected CopyFrom call")
}
