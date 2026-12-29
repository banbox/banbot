package storage

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormtest"
)

// The exsymbol carry-over keeps, of two rows that share (scope, symbol) across markets, the one whose market
// matches its symbol: a spot history must not be handed to a contract row written under the spot symbol.
func TestRealDBTimescaleExSymbolCarryOver(t *testing.T) {
	st, _ := RealDBOpen(t, ormtest.RealDBPgEnv, "timescale")
	ctx := context.Background()
	_, stmt, ok := strings.Cut(DdlPgMigrations, "INSERT INTO public.instrument (sid, symbol, scope, kind,")
	stmt, _, ok2 := strings.Cut(stmt, ";")
	if !ok || !ok2 {
		t.Fatal("carry-over statement not found")
	}
	tx, err := st.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	exchange := "carry" + ormtest.RealDBRunID()
	// the mislabelled linear row has the lower id, so plain id order would let it win
	if _, err = tx.Exec(ctx, `INSERT INTO public.exsymbol (id, exchange, exg_real, market, symbol, combined, list_ms, delist_ms)
VALUES (2000000001, $1, '', 'linear', 'XRP/USDT', false, 0, 0), (2000000002, $1, '', 'spot', 'XRP/USDT', false, 0, 0),
       (2000000003, $1, '', 'spot', 'ETH/USDT:USDT', false, 0, 0), (2000000004, $1, '', 'linear', 'ETH/USDT:USDT', false, 0, 0)`, exchange); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, "INSERT INTO public.instrument (sid, symbol, scope, kind,"+stmt); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, `SELECT symbol, sid, kind FROM public.instrument WHERE scope = $1 ORDER BY symbol`, exchange)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[string]string{}
	for rows.Next() {
		var symbol, kind string
		var sid int32
		if err = rows.Scan(&symbol, &sid, &kind); err != nil {
			t.Fatal(err)
		}
		got[symbol] = kind
		if (symbol == "XRP/USDT" && sid != 2000000002) || (symbol == "ETH/USDT:USDT" && sid != 2000000004) {
			t.Fatalf("%s carried sid %d", symbol, sid)
		}
	}
	if got["XRP/USDT"] != "spot" || got["ETH/USDT:USDT"] != "perp" {
		t.Fatalf("carried kinds = %v", got)
	}
}

// Upgraded databases get the sid sequence past every exsymbol id and can list the series without an instrument.
func TestRealDBTimescaleExSymbolOrphans(t *testing.T) {
	st, _ := RealDBOpen(t, ormtest.RealDBPgEnv, "timescale")
	ctx := context.Background()
	pool := st.Pool()
	sid := int32(1_900_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(10_000_000))
	exchange := "orphan" + ormtest.RealDBRunID()
	ormtest.PgExec(t, pool, `INSERT INTO public.exsymbol (id, exchange, exg_real, market, symbol, combined, list_ms, delist_ms)
VALUES ($1, $2, '', 'spot', 'XRP/USDT', false, 0, 0)`, sid, exchange)
	ormtest.PgExec(t, pool, `INSERT INTO public.sranges (sid, tbl, timeframe, start_ms, stop_ms, has_data)
VALUES ($1, 'bar_crypto_1m', '1m', 60000, 120000, true)`, sid)
	t.Cleanup(func() {
		ormtest.PgExec(t, pool, `DELETE FROM public.exsymbol WHERE id = $1`, sid)
		ormtest.PgExec(t, pool, `DELETE FROM public.sranges WHERE sid = $1`, sid)
	})
	// a sid whose instrument row is another market than the one its series were stored under
	moved := sid - 1
	ormtest.PgExec(t, pool, `INSERT INTO public.exsymbol (id, exchange, exg_real, market, symbol, combined, list_ms, delist_ms)
VALUES ($1, $2, '', 'linear', 'XRP/USDT', false, 0, 0)`, moved, exchange+"b")
	ormtest.PgExec(t, pool, `INSERT INTO public.instrument (sid, scope, symbol, ts, kind) VALUES ($1, $2, 'XRP/USDT', 1, 'spot')`,
		moved, exchange+"b")
	ormtest.PgExec(t, pool, `INSERT INTO public.sranges (sid, tbl, timeframe, start_ms, stop_ms, has_data)
VALUES ($1, 'bar_crypto_1m', '1m', 60000, 120000, true)`, moved)
	t.Cleanup(func() {
		ormtest.PgExec(t, pool, `DELETE FROM public.instrument WHERE sid = $1`, moved)
		ormtest.PgExec(t, pool, `DELETE FROM public.exsymbol WHERE id = $1`, moved)
		ormtest.PgExec(t, pool, `DELETE FROM public.sranges WHERE sid = $1`, moved)
	})
	orphans, err := orphanExSymbols(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(orphans, fmt.Sprintf("%d spot XRP/USDT", sid)) {
		t.Fatalf("orphans = %v", orphans)
	}
	if !slices.Contains(orphans, fmt.Sprintf("%d linear XRP/USDT -> now spot XRP/USDT", moved)) {
		t.Fatalf("moved sid not reported: %v", orphans)
	}
	_, step, ok := strings.Cut(DdlPgMigrations, "-- version 16\n")
	if !ok {
		t.Fatal("step 16 not found")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, stmt := range splitPgStatements(step) {
		if _, err = tx.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	var next int64
	if err = tx.QueryRow(ctx, `SELECT nextval('public.instrument_sid_seq')`).Scan(&next); err != nil {
		t.Fatal(err)
	}
	if next <= int64(sid) {
		t.Fatalf("next sid %d is not past the exsymbol id %d", next, sid)
	}
}
