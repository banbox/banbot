package adjusttest

import (
	"context"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/storage"
)

func GetFactors(t *testing.T, q *storage.Queries, sid int32) []orm.AdjFactor {
	t.Helper()
	rows, err := adjust.On(q).GetAdjFactors(context.Background(), sid)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]orm.AdjFactor, 0, len(rows))
	for _, row := range rows {
		out = append(out, *row)
	}
	return out
}

func FactorLine(t *testing.T, q *storage.Queries, sid int32) *orm.FactorLine {
	t.Helper()
	line, err := adjust.On(q).GetFactorLine(context.Background(), sid)
	if err != nil {
		t.Fatal(err)
	}
	return line
}
