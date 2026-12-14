package tool

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/cli/cmdkit"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
	"github.com/spf13/cobra"
)

// TestReferenceRowsPayloadGolden pins the JSON shape of the row-level reference reads.
func TestReferenceRowsPayloadGolden(t *testing.T) {
	w := 0.04
	payloads := map[string]any{
		"fin_rows": FinRowsPayload{SchemaVersion: 1, Backend: "questdb", FinRowsPage: &readmodel.FinRowsPage{Statement: "income", Table: "fin_income", Sid: 7, Symbol: "600519.SH", AsOfMS: 30,
			Items: []readmodel.FinRowItem{{PeriodEndMS: 10, Period: "quarter", Currency: "CNY", PublishedMS: 20, Values: map[string]float64{"net_income": 2, "revenue": 10}}}, Next: "v1.20.10.quarter"}},
		"constituents": ConstituentsPayload{SchemaVersion: 1, Backend: "timescale", ConstituentsPage: &readmodel.ConstituentsPage{Group: "index:000300.SH", AtMS: 5, Total: 2,
			Items: []readmodel.Constituent{{Sid: 7, Symbol: "600519.SH", StartMS: 1, Weight: &w}, {Sid: 8, Symbol: "000001.SZ"}}}},
		"yield_curve": YieldCurvePayload{SchemaVersion: 1, Backend: "questdb", YieldCurvePage: &readmodel.YieldCurvePage{Sid: 9, Symbol: "YC:src:CURVE", Tenors: []string{"1M", "10Y"},
			Items: []readmodel.YieldCurvePoint{{TimeMS: 100, AvailableMS: 200, Tenors: map[string]float64{"10Y": 0.03}}}}},
		"empty_pages": []any{
			FinRowsPayload{SchemaVersion: 1, Backend: "questdb", FinRowsPage: &readmodel.FinRowsPage{Statement: "income", Table: "fin_income", Items: []readmodel.FinRowItem{}}},
			ConstituentsPayload{SchemaVersion: 1, Backend: "questdb", ConstituentsPage: &readmodel.ConstituentsPage{Group: "flag:x", Items: []readmodel.Constituent{}}},
			YieldCurvePayload{SchemaVersion: 1, Backend: "questdb", YieldCurvePage: &readmodel.YieldCurvePage{Tenors: []string{}, Items: []readmodel.YieldCurvePoint{}}},
		},
	}
	raw, err := json.MarshalIndent(cmdkit.NormalizeEmptyCollections(payloads), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	path := filepath.Join("testdata", "reference_rows_payloads.golden.json")
	if *updateGolden {
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != string(raw) {
		t.Fatalf("the reference rows JSON shape changed; review and run go test ./cli/tool -run TestReferenceRowsPayloadGolden -update\n%s", raw)
	}
}

func TestReferenceRowsArguments(t *testing.T) {
	for name, cmd := range map[string]*cobra.Command{"fin-rows": NewFinRows(), "constituents": NewConstituents(), "yield-curve": NewYieldCurve()} {
		if e := runJSON(t, cmd, []string{"--json"}); e.Error == nil || e.Error.Code != "invalid_arguments" {
			t.Errorf("%s without its key: %+v", name, e.Error)
		}
	}
}

func TestRealDBQuestReferenceRowsCommands(t *testing.T) {
	realDBReferenceRowsCommands(t, ormtest.RealDBQuestEnv, "questdb")
}

func TestRealDBTimescaleReferenceRowsCommands(t *testing.T) {
	realDBReferenceRowsCommands(t, ormtest.RealDBPgEnv, "timescale")
}

func realDBReferenceRowsCommands(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	seed := readmodeltest.Seed(ctx, t, st, dataDir)
	stock := seed.Sids["600519.SH"]
	q, conn, err := st.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Release)
	pub := ormtest.FinTestMS(2020, 4, 28)
	if _, kerr := fin.On(q).SaveFinReports(ctx, fin.FinIncome, stock, []*fin.FinRow{
		{PubMS: pub, PeriodEnd: ormtest.FinQuarterEnd(2020, 1), Period: fin.FinPeriodQuarter, Currency: "CNY", Items: map[string]float64{banexg.FinRevenue: 10}},
	}, pub+1); kerr != nil {
		t.Fatal(kerr)
	}
	group := "index:W22C" + strings.ToUpper(ormtest.RealDBRunID())
	if kerr := refdata.On(q).SaveMemberships(ctx, []*refdata.Membership{{Group: group, Sid: stock, StartMS: 1000}}); kerr != nil {
		t.Fatal(kerr)
	}
	cfgPath := filepath.Join(t.TempDir(), "config.yml")
	if err := os.WriteFile(cfgPath, []byte(fmt.Sprintf("database:\n  url: %q\n  db_type: %s\n", os.Getenv(env), dbType)), 0o600); err != nil {
		t.Fatal(err)
	}
	conf := []string{"--json", "--no-default", "--config", cfgPath}
	var rows FinRowsPayload
	for i := 0; ; i++ {
		e := runJSON(t, NewFinRows(), append([]string{"--statement", "income", "--sid", fmt.Sprint(stock), "--as-of-ms", fmt.Sprint(pub)}, conf...))
		if e.Error != nil || e.exit != "" {
			t.Fatalf("fin-rows: %+v exit %q", e.Error, e.exit)
		}
		rows = FinRowsPayload{}
		if err := json.Unmarshal(e.Data, &rows); err != nil {
			t.Fatal(err)
		}
		if len(rows.Items) == 1 || i > 100 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if rows.SchemaVersion != 1 || rows.Backend != dbType || len(rows.Items) != 1 || rows.Items[0].PublishedMS != pub || rows.Items[0].Values[banexg.FinRevenue] != 10 {
		t.Fatalf("fin-rows payload = %+v", rows)
	}
	e := runJSON(t, NewConstituents(), append([]string{"--group", group, "--at-ms", "2000"}, conf...))
	var members ConstituentsPayload
	if e.Error != nil {
		t.Fatalf("constituents: %+v", e.Error)
	}
	if err := json.Unmarshal(e.Data, &members); err != nil || members.Backend != dbType || len(members.Items) != 1 || members.Items[0].Sid != stock {
		t.Fatalf("constituents payload = %+v err=%v", members, err)
	}
	if e = runJSON(t, NewConstituents(), append([]string{"--group", "index:NOPE"}, conf...)); e.Error == nil || e.Error.Code != "not_found" {
		t.Fatalf("unknown group: %+v", e.Error)
	}
	if e = runJSON(t, NewConstituents(), append([]string{"--group", "000300.SH"}, conf...)); e.Error == nil || e.Error.Code != "invalid_arguments" {
		t.Fatalf("bare group: %+v", e.Error)
	}
	if e = runJSON(t, NewYieldCurve(), append([]string{"--sid", "2000000000"}, conf...)); e.Error == nil || e.Error.Code != "not_found" {
		t.Fatalf("unknown curve: %+v", e.Error)
	}
	if e = runJSON(t, NewYieldCurve(), append([]string{"--sid", fmt.Sprint(stock)}, conf...)); e.Error == nil || e.Error.Code != "invalid_arguments" {
		t.Fatalf("stock as curve: %+v", e.Error)
	}
}
