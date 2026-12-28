package entry

import (
	"context"
	"database/sql"
	"slices"
	"testing"
)

// The pre-check names what would refuse a stored ledger at start and writes nothing.
func TestCheckLedgers(t *testing.T) {
	r := newScaleRun(t, "USDT", 8)
	unit := r.unit(r.exchange.symbols()[0], r.scales())
	binding, err := r.start(unit)
	if err != nil {
		t.Fatal(err)
	}
	r.trade(binding, unit, "open", 100)
	if err := binding.Shutdown(); err != nil {
		t.Fatal(err)
	}
	path := hubLedgerPath(r.root, r.key)
	check := func(codes ...string) {
		t.Helper()
		report, err := checkLedgers(context.Background(), r.root, "", r.newVenue())
		if err != nil || len(report.Ledgers) != 1 {
			t.Fatal(err, report)
		}
		one := report.Ledgers[0]
		var got []string
		for _, problem := range one.Problems {
			got = append(got, problem.Code)
		}
		if one.Path != path || one.Account != "default" || one.Env != "dry_run" || !slices.Equal(got, codes) ||
			report.Refused != (len(codes) > 0) || len(one.Unchecked) != 0 {
			t.Fatalf("want %v, got %+v", codes, one)
		}
	}
	check()
	if other, err := checkLedgers(context.Background(), r.root, "someone", r.newVenue()); err != nil || len(other.Ledgers) != 0 {
		t.Fatal(err, other)
	}
	edit := func(statement string) {
		t.Helper()
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if _, err := db.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	// a booking with the venue's contract size on top of base units
	edit(`UPDATE exec_position SET payload=replace(payload,'"ContractSize":"1"','"ContractSize":"0.01"')`)
	check(LedgerOldContractUnits)
	// open records of one instrument at two money scales
	edit(`UPDATE exec_position SET payload=replace(payload,'"ContractSize":"0.01"','"ContractSize":"1"')`)
	edit(`UPDATE exec_lot SET payload=replace(payload,'"MoneyScale":8','"MoneyScale":6') WHERE quantity<>0`)
	check2, err := checkLedgers(context.Background(), path, "", r.newVenue())
	if err != nil || !check2.Refused || check2.Ledgers[0].Problems[0].Code != LedgerMoneyScaleConflict {
		t.Fatalf("%v %+v", err, check2)
	}
}

// An oversized ledger is reported with what fills it; size alone refuses nothing.
func TestCheckLedgersReportsSize(t *testing.T) {
	r := newScaleRun(t, "USDT", 8)
	unit := r.unit(r.exchange.symbols()[0], r.scales())
	binding, err := r.start(unit)
	if err != nil {
		t.Fatal(err)
	}
	r.trade(binding, unit, "open", 100)
	if err := binding.Shutdown(); err != nil {
		t.Fatal(err)
	}
	one := func() LedgerReport {
		t.Helper()
		report, err := checkLedgers(context.Background(), r.root, "", r.newVenue())
		if err != nil || len(report.Ledgers) != 1 || report.Refused {
			t.Fatal(err, report)
		}
		return report.Ledgers[0]
	}
	if small := one(); small.SizeBytes <= 0 || small.Oversized || len(small.Tables) != 0 {
		t.Fatalf("%+v", small)
	}
	previous := ledgerOversizeBytes
	ledgerOversizeBytes = 1
	t.Cleanup(func() { ledgerOversizeBytes = previous })
	big := one()
	if !big.Oversized || len(big.Tables) == 0 || len(big.Tables) > ledgerTopTables {
		t.Fatalf("%+v", big)
	}
	for i, table := range big.Tables {
		if table.Bytes <= 0 || i > 0 && table.Bytes > big.Tables[i-1].Bytes || table.Name == "exec_plan" && table.Rows == 0 {
			t.Fatalf("%+v", big.Tables)
		}
	}
}
