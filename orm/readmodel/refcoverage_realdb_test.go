package readmodel_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

func TestRealDBQuestReferenceCoverage(t *testing.T) {
	realDBReferenceCoverage(t, ormtest.RealDBQuestEnv, "questdb")
}

func TestRealDBTimescaleReferenceCoverage(t *testing.T) {
	realDBReferenceCoverage(t, ormtest.RealDBPgEnv, "timescale")
}

// realDBReferenceCoverage writes fundamentals, index constituents and FX rates of a run-unique instrument,
// group and pair through the write paths of the runtime and reads their coverage back through the storage handle
// and the direct read-only connection. The tables are shared with other runs, so only the own rows are checked.
func realDBReferenceCoverage(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	seed := readmodeltest.Seed(ctx, t, st, dataDir)
	stock := seed.Sids["600519.SH"]
	q, conn, err := st.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Release)
	run := strings.ToUpper(ormtest.RealDBRunID())

	// fundamentals: two published periods of one statement
	q1, q2 := ormtest.FinQuarterEnd(2020, 1), ormtest.FinQuarterEnd(2020, 2)
	pub1, pub2 := ormtest.FinTestMS(2020, 4, 28), ormtest.FinTestMS(2020, 8, 27)
	if _, kerr := fin.On(q).SaveFinReports(ctx, fin.FinIncome, stock, []*fin.FinRow{
		{PubMS: pub1, PeriodEnd: q1, Period: fin.FinPeriodQuarter, Currency: "CNY", Items: map[string]float64{banexg.FinRevenue: 10}},
		{PubMS: pub2, PeriodEnd: q2, Period: fin.FinPeriodQuarter, Currency: "CNY", Items: map[string]float64{banexg.FinRevenue: 11}},
	}, ormtest.FinTestMS(2020, 9, 1)); kerr != nil {
		t.Fatal(kerr)
	}
	// index constituents: two intervals, one open, and a synchronisation watermark
	group := "index:W20" + run
	const day = int64(86_400_000)
	if kerr := refdata.On(q).SaveMemberships(ctx, []*refdata.Membership{
		{Group: group, Sid: stock, StartMS: 10 * day, EndMS: 70 * day, Weight: 0.04},
		{Group: group, Sid: stock + 1, StartMS: 20 * day, Weight: 0.02},
	}); kerr != nil {
		t.Fatal(kerr)
	}
	if kerr := refdata.On(q).SetMembershipSync(ctx, &refdata.MembershipSyncState{Group: group, Source: "src" + run, ThroughMS: 90 * day, SnapshotMS: 80 * day}, false); kerr != nil {
		t.Fatal(kerr)
	}
	// FX: three daily rates of a run-unique pair
	pair := refdata.FXInstrument("A"+run, "B"+run)
	if err := seed.Catalog.EnsureInstruments(ctx, []*orm.Instrument{pair}); err != nil {
		t.Fatal(err)
	}
	pairIns := seed.Catalog.Get(orm.ScopeCustom, pair.Symbol)
	d0 := int64(19_000) * day
	store := series.NewSeriesStore(series.NewSeriesRepo(st))
	var recs []*orm.DataRecord
	for i := int64(0); i < 3; i++ {
		recs = append(recs, &orm.DataRecord{Sid: pairIns.ID, TimeMS: d0 + i*day, EndMS: d0 + (i+1)*day, Closed: true, Values: map[string]any{refdata.FieldFXRate: 1.1 + float64(i)/10}})
	}
	if err := store.WriteBatch(ctx, refdata.NewFXRateSeriesInfo(), pairIns, recs); err != nil {
		t.Fatal(err)
	}

	check := func(t *testing.T, r *readmodel.Reader) {
		t.Helper()
		eventually(t, "fundamentals", func() error {
			cov, err := r.FinCoverage(ctx)
			if err != nil {
				return err
			}
			if len(cov) != len(fin.FinStatements()) {
				return fmt.Errorf("%d statements", len(cov))
			}
			for _, c := range cov {
				if c.Statement == fin.FinIncome && (c.Instruments < 1 || c.Rows < 2 || c.FirstPeriodEnd > q1 || c.LastPeriodEnd < q2 || c.LastPublishedMs < pub2) {
					return fmt.Errorf("income summary %+v", c)
				}
			}
			page, err := r.FinInstrumentCoverage(ctx, readmodel.InstrumentCoverageQuery{Statement: fin.FinIncome, Cursor: fmt.Sprintf("v1.%d", stock-1), Limit: 1})
			if err != nil {
				return err
			}
			if len(page.Items) != 1 || page.Items[0].Sid != stock || page.Items[0].Symbol != "600519.SH" || page.Items[0].Rows != 2 ||
				page.Items[0].FirstMs != q1 || page.Items[0].LastMs != q2 || page.Items[0].LastPublishedMs != pub2 || page.Total < 1 {
				return fmt.Errorf("income page %+v", page)
			}
			return nil
		})
		eventually(t, "membership", func() error {
			var found *readmodel.GroupCoverage
			cursor := ""
			for {
				page, err := r.MembershipCoverage(ctx, cursor, readmodel.MaxLimit)
				if err != nil {
					return err
				}
				for i := range page.Items {
					if page.Items[i].Group == group {
						found = &page.Items[i]
					}
				}
				if page.Next == "" {
					break
				}
				cursor = page.Next
			}
			want := readmodel.GroupCoverage{Group: group, Intervals: 2, Current: 1, MinStartMs: 10 * day, MaxEndMs: 70 * day, ThroughMs: 90 * day, SnapshotMs: 80 * day}
			if found == nil || *found != want {
				return fmt.Errorf("group = %+v, want %+v", found, want)
			}
			return nil
		})
		eventually(t, "fx", func() error {
			var found *readmodel.InstrumentCoverage
			cursor := ""
			for {
				page, err := r.FXCoverage(ctx, readmodel.InstrumentCoverageQuery{Cursor: cursor, Limit: readmodel.MaxLimit})
				if err != nil {
					return err
				}
				for i := range page.Items {
					if page.Items[i].Sid == pairIns.ID {
						found = &page.Items[i]
					}
				}
				if page.Next == "" {
					break
				}
				cursor = page.Next
			}
			if found == nil || found.Symbol != pair.Symbol || found.Rows != 3 || found.FirstMs != d0 || found.LastMs != d0+2*day {
				return fmt.Errorf("pair = %+v", found)
			}
			return nil
		})
		cov, err := r.ReferenceCoverage(ctx, readmodel.ReferenceCoverageQuery{FXPairs: true, Limit: 5})
		if err != nil || cov.FXPairs < 1 || cov.Pairs == nil || cov.Instruments != nil || len(cov.Fundamentals) != len(fin.FinStatements()) || cov.Membership == nil {
			t.Fatalf("reference coverage = %+v err=%v", cov, err)
		}
		if _, err := r.FinInstrumentCoverage(ctx, readmodel.InstrumentCoverageQuery{Statement: "nope"}); err == nil {
			t.Fatal("unknown statement accepted")
		}
		if _, err := r.FXCoverage(ctx, readmodel.InstrumentCoverageQuery{Limit: readmodel.MaxLimit + 1}); err == nil {
			t.Fatal("over-limit page accepted")
		}
	}
	t.Run("storage handle", func(t *testing.T) { check(t, readmodel.On(q)) })
	t.Run("direct connection", func(t *testing.T) {
		r, closeFn, err := readmodel.Connect(ctx, readmodel.ConnectOptions{URL: os.Getenv(env), DBType: dbType, DataDir: dataDir})
		if err != nil {
			t.Fatal(err)
		}
		defer closeFn()
		check(t, r)
	})
}
