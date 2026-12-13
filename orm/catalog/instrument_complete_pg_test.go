package catalog

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	exgmarket "github.com/banbox/banbot/exg/market"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
)

// TestInstrumentCarryOverCompletionPostgresIntegration runs the exsymbol carry-over of the PostgreSQL migrations
// and the completion of its rows against a real PostgreSQL:
//
//	BANBOT_TEST_INTEGRATION=1 BANBOT_TEST_PG_URL='postgres:///postgres?host=/tmp' go test -run TestInstrumentCarryOverCompletionPostgresIntegration ./orm/
//
// Everything happens in one transaction inside a schema created for the test and is rolled back; no existing
// table is read or written.
func TestInstrumentCarryOverCompletionPostgresIntegration(t *testing.T) {
	testutil.RequireIntegration(t)
	url := os.Getenv("BANBOT_TEST_PG_URL")
	if url == "" {
		t.Skip("set BANBOT_TEST_PG_URL to run the PostgreSQL instrument completion test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close(context.Background())
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := tx.Rollback(context.Background()); err != nil {
			t.Errorf("rollback: %v", err)
		}
	}()
	schema := fmt.Sprintf("banbot_carry_test_%d", time.Now().UnixNano())
	exec := func(sql string) {
		t.Helper()
		if _, err := tx.Exec(ctx, sql); err != nil {
			t.Fatalf("%v\n%s", err, sql)
		}
	}
	exec(`CREATE SCHEMA ` + schema)
	exec(`SET LOCAL search_path TO ` + schema)
	// the catalog of the former schema: a listed perp, a delisted perp and a spot pair
	exec(`CREATE TABLE exsymbol (id int4 NOT NULL PRIMARY KEY, exchange varchar(50) NOT NULL, exg_real varchar(50) NOT NULL DEFAULT '',
market varchar(20) NOT NULL, symbol varchar(50) NOT NULL, combined boolean NOT NULL DEFAULT false, list_ms int8 NOT NULL DEFAULT 0,
delist_ms int8 NOT NULL DEFAULT 0, agg_rules text NOT NULL DEFAULT '')`)
	exec(`INSERT INTO exsymbol (id, exchange, market, symbol, list_ms, delist_ms, agg_rules) VALUES
(3, 'binance', 'linear', 'BTC/USDT:USDT', 1500000000000, 0, '{"volume":"sum"}'),
(8, 'binance', 'linear', 'LUNA/USDT:USDT', 1600000000000, 1652400000000, ''),
(9, 'binance', 'spot', 'ETH/BTC', 1400000000000, 0, '')`)
	var section string
	for _, part := range strings.Split(ormStorage.DdlPgMigrations, "-- version") {
		if body := strings.SplitN(part, "\n", 2); len(body) == 2 && strings.Contains(body[1], "CREATE TABLE IF NOT EXISTS public.instrument") {
			section = body[1]
		}
	}
	if section == "" {
		t.Fatal("no migration section creates the instrument master")
	}
	for _, stmt := range strings.Split(strings.ReplaceAll(section, "public.", ""), ";") {
		if strings.TrimSpace(stmt) != "" {
			exec(stmt)
		}
	}

	run := func(state *core.State, table ...*banexg.Market) (*Catalog, *exgmarket.MarketCtx, *MarketSyncReport) {
		t.Helper()
		venue := ormtest.NewMarketVenue("binance", banexg.MarketLinear, table...)
		venue.Offline = state.NetDisabled()
		markets := &exgmarket.Markets{}
		market := markets.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Quotes: []string{"USDT"}}, venue, venue)
		identity := fmt.Sprintf("test:%s:%d", t.Name(), time.Now().UnixNano())
		storage := &ormStorage.Storage{IdentityKey: identity, TestDB: tx}
		allocator := NewSIDAllocatorForStorage(identity, "")
		t.Cleanup(func() { _ = os.RemoveAll(allocator.SharedReservationRoot()) })
		catalog := NewCatalogWithStorage(storage, allocator, "")
		if err := BindExSymbolRecoveryDir(catalog, t.TempDir()); err != nil {
			t.Fatal(err)
		}
		catalog.BindMarkets(markets)
		reports, syncErr := catalog.SyncMarkets(ctx, markets, MarketSyncOptions{Core: state, NowMS: 9000})
		if syncErr != nil {
			t.Fatal(syncErr)
		}
		return catalog, market, reports[0]
	}
	count := func(sql string) int {
		t.Helper()
		var n int
		if err := tx.QueryRow(ctx, sql).Scan(&n); err != nil {
			t.Fatalf("%v\n%s", err, sql)
		}
		return n
	}

	// the carried-over rows have neither currencies nor facts
	if n := count(`SELECT count(*) FROM instrument WHERE quote = '' AND tick = 0`); n != 3 {
		t.Fatalf("carried-over rows without facts = %d, want 3", n)
	}
	catalog, market, report := run(ormtest.BacktestCore(), ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"),
		ormtest.CryptoPerpMarket("SOL/USDT:USDT", "SOL", "USDT"))
	if !report.Persisted || report.Completed != 2 || report.Added != 1 {
		t.Fatalf("report = %+v, want BTC and LUNA completed and SOL added", report)
	}
	items, resErr := catalog.ResolveNames([]string{"BTC/USDT:USDT", "LUNA/USDT:USDT", "SOL/USDT:USDT"}, nil)
	if resErr != nil || len(items) != 3 {
		t.Fatalf("ResolveNames = %v, %v", items, resErr)
	}
	btc, luna, sol := items[0], items[1], items[2]
	if btc.ID != 3 || btc.Quote != "USDT" || btc.Tick != 0.1 || btc.ListMs != 1500000000000 || btc.AggRules != `{"volume":"sum"}` {
		t.Fatalf("BTC = %+v", btc)
	}
	if luna.ID != 8 || luna.Base != "LUNA" || luna.Settle != "USDT" || luna.DelistMs != 1652400000000 || catalog.MarketOf(luna) != market {
		t.Fatalf("LUNA = %+v", luna)
	}
	if sol.ID <= 9 || sol.Tick != 0.1 {
		t.Fatalf("SOL = %+v, want a new sid above the carried-over ones", sol)
	}
	if n := count(`SELECT count(*) FROM instrument_ver WHERE sid IN (3, 8)`); n != 4 {
		t.Fatalf("versions of the completed rows = %d, want 4", n)
	}
	if n := count(`SELECT count(*) FROM instrument WHERE sid = 9 AND quote = ''`); n != 1 {
		t.Fatal("the spot row outside the market was touched")
	}
	if n := count(`SELECT count(*) FROM symbol_alias WHERE source = 'binance'`); n != 4 {
		t.Fatalf("aliases = %d, want 4", n)
	}

	// a later run reads the stored rows, offline and without a venue table, and writes nothing
	versions := count(`SELECT count(*) FROM instrument_ver`)
	offline, _, offReport := run(ormtest.OfflineCore())
	if offReport.Persisted || count(`SELECT count(*) FROM instrument_ver`) != versions {
		t.Fatalf("offline run wrote the master: %+v", offReport)
	}
	again, resErr := offline.ResolveNames([]string{"BTC/USDT:USDT", "LUNA/USDT:USDT", "SOL/USDT:USDT"}, nil)
	if resErr != nil || len(again) != 3 || again[0].Tick != 0.1 || again[1].DelistMs != 1652400000000 || !again[0].SameFacts(btc) {
		t.Fatalf("offline ResolveNames = %v, %v", again, resErr)
	}
}
