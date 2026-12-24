package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
)

func writeScaleLedger(t *testing.T, rows map[string][]string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ledger.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(executionSchema); err != nil {
		t.Fatal(err)
	}
	for table, payloads := range rows {
		for n, payload := range payloads {
			var err error
			switch table {
			case "exec_position":
				_, err = db.Exec("INSERT INTO exec_position VALUES('a',?,?)", n, payload)
			case "exec_lot":
				_, err = db.Exec("INSERT INTO exec_lot VALUES('a','s',?,?,?)", n, n, payload) // row 0 is a closed lot
			}
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	return path
}

func scalePayload(id, currency, scale string) string {
	return `{"Instrument":{"ID":"` + id + `","SettlementCurrency":"` + currency + `","MoneyScale":` + scale + `,"QuantityStep":"1"}}`
}

func TestReadMoneyScales(t *testing.T) {
	ctx := context.Background()
	for _, path := range []string{"", filepath.Join(t.TempDir(), "absent.db")} {
		if got, err := ReadMoneyScales(ctx, path); err != nil || !got.Empty() {
			t.Fatal(path, got, err)
		}
	}
	// a closed lot of another scale does not override the position of the instrument, and raises the currency
	path := writeScaleLedger(t, map[string][]string{
		"exec_position": {scalePayload("x", "USDT", "8")},
		"exec_lot":      {scalePayload("x", "USDT", "16"), scalePayload("y", "BTC", "0")},
	})
	got, err := ReadMoneyScales(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	var wire MoneyScales
	if err := json.Unmarshal(body, &wire); err != nil {
		t.Fatal(err)
	}
	for _, m := range []MoneyScales{got, wire} {
		for _, want := range []struct {
			id, currency string
			scale        int32
		}{{"x", "USDT", 8}, {"new", "USDT", 16}, {"y", "BTC", 0}, {"new", "BTC", 0}} {
			if scale, ok := m.Lookup(want.id, want.currency); !ok || scale != want.scale {
				t.Fatal(want, scale, ok)
			}
		}
		if _, ok := m.Lookup("new", "USD"); ok {
			t.Fatal("unknown currency is not pinned")
		}
	}

	for name, rows := range map[string]map[string][]string{
		"two open scales": {"exec_position": {scalePayload("x", "USDT", "8")}, "exec_lot": {"{}", scalePayload("x", "USDT", "10")}},
		"out of range":    {"exec_position": {scalePayload("x", "USDT", "19")}},
	} {
		if _, err := ReadMoneyScales(ctx, writeScaleLedger(t, rows)); err == nil || !strings.Contains(err.Error(), "money_scale") {
			t.Fatal(name, err)
		}
	}
}
