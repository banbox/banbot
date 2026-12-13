package series

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

func TestKlineReadContextCancelsBlockedSQLAndPreservesOwners(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db := &storagetest.BlockedReaderDB{Entered: make(chan struct{}), Closed: make(chan struct{})}
	storage := &ormStorage.Storage{}
	symbols := catalog.NewCatalogForVenue("fixture")
	original := catalog.On(ormStorage.NewWithStorage(db, storage)).WithSeriesCatalog(symbols).WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{Storage: storage, ClockValid: true, NowMS: 1704067380000, Backtest: true, NoDownload: true})
	original = original.WithExchange(&ormtest.MarketLoadArgsExchange{InfoX: &banexg.ExgInfo{ID: "fixture", MarketType: "linear"}})
	query := original.WithReadContext(ctx)
	if query.Store != storage || query.SymbolSrc != symbols || query.Options != original.Options || original.DB != db {
		t.Fatal("reader wrapper changed runtime identity or original query")
	}
	done := make(chan error, 1)
	go func() {
		_, err := On(query).Read(context.Background(), ReadRequest{Ins: &orm.Instrument{ID: 1, Symbol: "A", Scope: "fixture", Kind: orm.KindPerp}, TimeFrame: "1m", Fields: []string{"close"}, StartMS: 1704067200000, EndMS: 1704067380000, Limit: 2, WithUnfinished: false})
		done <- err
	}()
	select {
	case <-db.Entered:
	case err := <-done:
		t.Fatalf("query rejected before SQL: %v", err)
	case <-time.After(time.Second):
		t.Fatal("SQL read not entered")
	}
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("canceled SQL succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("blocked Kline query outlived canceled reader")
	}
	select {
	case <-db.Closed:
	case <-time.After(time.Second):
		t.Fatal("SQL reader did not exit")
	}
	if !errors.Is(db.Got.Err(), context.Canceled) {
		t.Fatal("SQL used an unrelated context")
	}
}
