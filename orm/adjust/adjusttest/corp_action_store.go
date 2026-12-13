package adjusttest

import (
	"context"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/storage"
)

func ListActions(t *testing.T, q *storage.Queries, sid int32, startMS, endMS int64) []orm.CorpAction {
	t.Helper()
	items, err := adjust.On(q).ListCorpActions(context.Background(), sid, startMS, endMS)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]orm.CorpAction, 0, len(items))
	for _, item := range items {
		out = append(out, *item)
	}
	return out
}
