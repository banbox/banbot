package storage

import (
	"context"
	"strings"
	"testing"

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
