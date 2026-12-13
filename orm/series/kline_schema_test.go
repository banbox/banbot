package series

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestKlineProjectionSchemaPreservesPhysicalTypesAndNullability(t *testing.T) {
	for _, quest := range []bool{false, true} {
		kind, nullable := "bigint", false
		db := &storagetest.KlineSchemaDB{Rows: func() [][]any {
			if quest {
				return [][]any{{"sid", "INT", false, false}, {"ts", "TIMESTAMP", false, true}, {"integer", kind, false, false}, {"extra", "STRING", false, false}}
			}
			return [][]any{{"sid", "integer", false}, {"time", "bigint", false}, {"integer", kind, nullable}, {"extra", "text", true}}
		}}
		if quest {
			kind = "LONG"
		}
		q := storage.NewWithStorage(db, &storage.Storage{QuestDB: quest})
		first, err := On(q).ReadBarProjectionSchema(context.Background(), nil, "1m", []string{"integer"})
		if err != nil {
			t.Fatal(err)
		}
		if first.Table != "bar_crypto_1m" || len(first.Fields) != 3 || first.Fields[0].Name != "integer" || first.Fields[0].Nullability == "" {
			t.Fatalf("physical projected schema lost: %+v", first)
		}
		kind, nullable = "DOUBLE", true
		second, err := On(q).ReadBarProjectionSchema(context.Background(), nil, "1m", []string{"integer"})
		if err != nil || reflect.DeepEqual(first, second) {
			t.Fatalf("physical type change was invisible: %+v err=%v", second, err)
		}
		if !quest {
			if first.Fields[0].Nullability != "not-null" || second.Fields[0].Nullability != "nullable" {
				t.Fatal("PostgreSQL NOT NULL semantics were omitted")
			}
		}
		if _, err := On(q).ReadBarProjectionSchema(context.Background(), nil, "1m", []string{"missing"}); err == nil {
			t.Fatal("missing projected column admitted")
		}
	}
}

func TestKlineProjectionSchemaCancellationStopsActualMetadataSQL(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db := &storagetest.BlockedReaderDB{Entered: make(chan struct{}), Closed: make(chan struct{})}
	q := storage.NewWithStorage(db, &storage.Storage{})
	done := make(chan error, 1)
	go func() {
		_, err := On(q).ReadBarProjectionSchema(ctx, nil, "1m", []string{"integer"})
		done <- err
	}()
	select {
	case <-db.Entered:
	case <-time.After(time.Second):
		t.Fatal("metadata SQL not entered")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("metadata cancellation lost: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("metadata SQL outlived cancellation")
	}
}
