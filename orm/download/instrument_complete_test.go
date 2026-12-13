package download

import (
	"context"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
)

// The whole start-up of a back-test whose pool names a delisted instrument of a migrated database: the name
// resolves in the market, and the retired-member registration (back-tests that replay retired symbols) accepts
// it from its stored history without changing what the master holds.
func TestDelistedCarriedOverInstrumentResolvesForBacktest(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		db := ormtest.NewMemInstrumentDB(quest)
		ormtest.SeedLegacyMaster(db, ormtest.LegacyRow(3, "BTC/USDT:USDT", orm.KindPerp, 100, 0), ormtest.LegacyRow(8, "LUNA/USDT:USDT", orm.KindPerp, 100, 5000))
		run, err := catalogtest.SyncPerpRun(t, db, ormtest.BacktestCore(), ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
		if err != nil {
			t.Fatal(err)
		}
		cfg := &config.Config{TimeRange: &config.TimeTuple{StartMS: 1000, EndMS: 9000}}
		cfg.Pairs = []string{"LUNA/USDT:USDT", "BTC"}
		if resErr := run.Catalog.ResolveConfigSymbols(cfg); resErr != nil {
			t.Fatalf("ResolveConfigSymbols: %v", resErr)
		}
		if len(cfg.Pairs) != 2 || cfg.Pairs[0] != "LUNA/USDT:USDT" || cfg.Pairs[1] != "BTC/USDT:USDT" {
			t.Fatalf("resolved pairs = %v", cfg.Pairs)
		}
		storage.Attached[catalogHooks](run.Catalog.Storage()).KlineRangeLookup = func(_ *catalog.Catalog, sid int32, tf string) (int64, int64, error) {
			if sid == 8 && tf == "1h" {
				return 100, 5000, nil
			}
			return 0, 0, nil
		}
		writes := db.InsWrites
		skipped, ensErr := EnsureCurSymbolsSkippingUnavailable(context.Background(), run.Catalog, run.Venue, cfg.Pairs, cfg, "", ormtest.BacktestCore())
		if ensErr != nil || len(skipped) != 0 {
			t.Fatalf("retired registration = %v, %v", skipped, ensErr)
		}
		luna := run.Catalog.BySID(8)
		if luna.Quote != "USDT" || luna.DelistMs != 5000 || run.Catalog.MarketOf(luna) != run.Market || db.InsWrites != writes {
			t.Fatalf("LUNA after registration = %+v (%d more versions)", luna, db.InsWrites-writes)
		}
	})
}
