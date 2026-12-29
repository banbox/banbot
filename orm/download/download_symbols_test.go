package download

import (
	"context"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

// A download without a catalog session (bulk downloads) records coverage and aggregates in the tables of the
// instrument's family, not the default one.
func TestDownloadRunResolvesItsInstrument(t *testing.T) {
	storage := storagetest.TestStorage(t, false)
	stock := &orm.Instrument{ID: 9, Asset: banexg.AssetStock, Kind: orm.KindSpot, Symbol: "600000.SH"}
	sess := storage.NewQueries(storage.Pool())
	run, release, err := openDownloadRun(context.Background(), sess, nil, stock, "1m", 1, 2, false, storagetest.TestKlineOptions(storage), nil)
	if release != nil {
		defer release()
	}
	if err != nil {
		t.Fatal(err)
	}
	if got := run.sess.SymbolByID(stock.ID); got != stock || run.sess.SymbolByID(stock.ID+1) != nil {
		t.Fatalf("session symbol = %v", got)
	}
}
