package entry

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// The ledger, the robot journal and the order database of one robot move together, never while it runs, and nothing
// of another robot moves.
func TestStartNewLedger(t *testing.T) {
	data := t.TempDir()
	write := func(rel, body string) {
		t.Helper()
		path := filepath.Join(data, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for hash, account := range map[string]string{"aa": "bot1", "bb": "bot12"} {
		dir := filepath.Join(data, "execution", hash)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		s, err := store.OpenStore(filepath.Join(dir, "ledger.db"), ledger.AccountKey{VenueSessionIdentity: "binance/linear/dry_run", Account: account, SettlementDomain: "USDT"})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		write("execution/robots/ts-"+hash+".json", `{"Account":{"Account":"`+account+`"}}`)
	}
	write("orders_bot1.db", "x")
	write("orders_bot1.db-wal", "x")
	write("orders_bot12.db", "x")
	ctx := context.Background()
	exists := func(rel string) bool { _, err := os.Stat(filepath.Join(data, rel)); return err == nil }

	release, err := store.AcquireStoreLease("ts-aa.json", filepath.Join(data, "execution", "robots"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := StartNewLedger(ctx, data, "bot1", false, false); !errors.Is(err, ErrNewLedgerRunning) {
		t.Fatalf("running robot: %v", err)
	}
	if !exists("execution/aa/ledger.db") || !exists("orders_bot1.db") {
		t.Fatal("something moved beside a running robot")
	}
	if err := release(); err != nil {
		t.Fatal(err)
	}
	report, err := StartNewLedger(ctx, data, "bot1", false, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{"execution/aa/ledger.db", "execution/robots/ts-aa.json", "orders_bot1.db", "orders_bot1.db-wal"} {
		if exists(rel) {
			t.Errorf("%s was left behind", rel)
		}
		if _, err := os.Stat(filepath.Join(report.Archive, rel)); err != nil {
			t.Errorf("%s is not in the archive: %v", rel, err)
		}
	}
	for _, rel := range []string{"execution/bb/ledger.db", "execution/robots/ts-bb.json", "orders_bot12.db"} {
		if !exists(rel) {
			t.Errorf("another robot's %s moved", rel)
		}
	}
}

// A ledger with an open position or a working order is not set aside without force; a dry run lists them.
func TestStartNewLedgerRefusesOpenHoldings(t *testing.T) {
	data := t.TempDir()
	ctx := context.Background()
	dir := filepath.Join(data, "execution", "aa")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	key := ledger.AccountKey{VenueSessionIdentity: "binance/linear/dry_run", Account: "bot1", SettlementDomain: "USDT"}
	s, err := store.OpenStore(filepath.Join(dir, "ledger.db"), key)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	seedHolding(t, filepath.Join(dir, "ledger.db"))
	report, err := StartNewLedger(ctx, data, "bot1", true, false)
	if err != nil || len(report.Unmanaged) == 0 {
		t.Fatalf("dry run: %v %+v", err, report)
	}
	report, err = StartNewLedger(ctx, data, "bot1", false, false)
	if !errors.Is(err, ErrNewLedgerOpen) || len(report.Unmanaged) == 0 {
		t.Fatalf("open ledger moved: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "ledger.db")); err != nil {
		t.Fatal(err)
	}
	if report, err = StartNewLedger(ctx, data, "bot1", false, true); err != nil || report.Archive == "" || len(report.Unmanaged) == 0 {
		t.Fatalf("forced: %v %+v", err, report)
	}
}

// seedHolding writes one open lot row into the ledger file at path.
func seedHolding(t *testing.T, path string) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	one := dnum.NewFromInt(1)
	body, err := json.Marshal(ledger.VirtualLot{Strategy: "trend", ID: "l1", SignedSteps: -3, Instrument: ledger.Instrument{ID: "BTC", QuantityStep: one, ContractSize: one}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO exec_lot(account,strategy,id,quantity,payload) VALUES('k','trend','l1',-3,?)", string(body)); err != nil {
		t.Fatal(err)
	}
}
