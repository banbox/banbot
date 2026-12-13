package finputs

import (
	"context"
	"fmt"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"

	"github.com/banbox/banbot/factor/core/coretest"
	"github.com/banbox/banbot/orm/fin"
)

func TestFinStoreAtomicSwapAndLoader(t *testing.T) {
	at := func(hours float64) int64 { return coretest.FinBase + int64(hours*float64(coretest.FinHour)) }
	rows := []*fin.FinRow{coretest.FinRow(at(0.5), coretest.FinDate(2023, 3, 31), map[string]float64{"net_income": 1})}
	calls := 0
	var seen []fin.FinLoadOptions
	loader := FinLoaderFunc(func(_ context.Context, opts fin.FinLoadOptions) (map[int32]*fin.FinTimeline, error) {
		calls++
		seen = append(seen, opts)
		out := map[int32]*fin.FinTimeline{}
		for _, sid := range opts.Sids {
			if sid == 1 {
				out[sid] = coretest.MustTimeline(t, sid, opts.Statement, opts.Period, opts.Fields, rows)
			}
		}
		return out, nil
	})
	plan, err := fcore.New().
		Add("price", fcore.Field("prices", "close", "1h")).
		Add("net", fcore.Fin(fin.FinIncome, "", "net_income", "1h", 0)).
		Add("pe", fcore.Fin(fin.FinValuation, "", "pe_ttm", "1h", 90*86_400_000)).
		Compile()
	if err != nil {
		t.Fatal(err)
	}
	specs := plan.FinInputs()
	if len(specs) != 2 || specs[0].Source != "fin_income" || specs[1].Source != "fin_valuation" || specs[1].MaxAge != 90*86_400_000 {
		t.Fatalf("specs: %+v", specs)
	}
	store := NewFinStore(loader, specs[:1], []int32{2, 1, 1}, FinWindow{FromMS: at(0)})
	snapshots := coretest.FinSnapshots(t, []int32{1, 2}, 6)
	incomePlan, _ := fcore.New().Add("price", fcore.Field("prices", "close", "1h")).Add("net", fcore.Fin(fin.FinIncome, "", "net_income", "1h", 0)).Compile()
	session, _ := fcore.NewSession(incomePlan)
	session.SetSideInputs(fcore.SideInputs{Fin: store})
	frame, err := session.Evaluate(snapshots[0])
	if err != nil {
		t.Fatal(err)
	}
	if got := frame.Values["net"][1]; got.Validity != fcore.Missing {
		t.Fatalf("an empty store has no reports: %v", got)
	}
	if err = store.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || fmt.Sprint(seen[0].Sids) != "[1 2]" || seen[0].Statement != fin.FinIncome || fmt.Sprint(seen[0].Fields) != "[net_income]" {
		t.Fatalf("one loader call per view with distinct sorted sids: %d %+v", calls, seen)
	}
	frame, _ = session.Evaluate(snapshots[1])
	if got := frame.Values["net"][1]; got.Validity != fcore.Valid || got.Value != 1 {
		t.Fatalf("after reload: %v", got)
	}
	frame, _ = session.Evaluate(snapshots[2])
	if calls != 1 {
		t.Fatal("evaluations must not reach the loader")
	}
	// A report arrives: the next reload swaps the set and later grids see it from its publication time on.
	rows = append(rows, coretest.FinRow(at(4.5), coretest.FinDate(2023, 6, 30), map[string]float64{"net_income": 2}))
	before := store.FinSet()
	if err = store.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.FinSet() == before || store.FinSet().Identity() == before.Identity() {
		t.Fatal("reload must publish a new set")
	}
	for i, want := range []float64{1, 2, 2} {
		frame, err = session.Evaluate(snapshots[3+i])
		if err != nil {
			t.Fatal(err)
		}
		if got := frame.Values["net"][1]; got.Validity != fcore.Valid || got.Value != want {
			t.Fatalf("grid %d after swap: %v want %v", 4+i, got, want)
		}
	}
	if session.SideInputs().Identity() != "fin="+store.FinSourceIdentity() {
		t.Fatal("side input identity names the store")
	}
}
