package readmodel_test

import (
	"context"
	"errors"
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

func TestRealDBQuestReferenceRows(t *testing.T) {
	realDBReferenceRows(t, ormtest.RealDBQuestEnv, "questdb")
}

func TestRealDBTimescaleReferenceRows(t *testing.T) {
	realDBReferenceRows(t, ormtest.RealDBPgEnv, "timescale")
}

// realDBReferenceRows writes fundamentals, constituents and a yield curve through the runtime write paths and reads
// them back row by row, paged in the database, through the storage handle and the direct read-only connection.
func realDBReferenceRows(t *testing.T, env, dbType string) {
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
	const day = int64(86_400_000)

	// fundamentals: three versions, the last one restates the first quarter after the second was published
	q1, q2 := ormtest.FinQuarterEnd(2020, 1), ormtest.FinQuarterEnd(2020, 2)
	pub1, pub2, pub3 := ormtest.FinTestMS(2020, 4, 28), ormtest.FinTestMS(2020, 8, 27), ormtest.FinTestMS(2020, 10, 9)
	if _, kerr := fin.On(q).SaveFinReports(ctx, fin.FinIncome, stock, []*fin.FinRow{
		{PubMS: pub1, PeriodEnd: q1, Period: fin.FinPeriodQuarter, Currency: "CNY", Items: map[string]float64{banexg.FinRevenue: 10, banexg.FinNetIncome: 2}},
		{PubMS: pub2, PeriodEnd: q2, Period: fin.FinPeriodQuarter, Currency: "CNY", Items: map[string]float64{banexg.FinRevenue: 11}},
		{PubMS: pub3, PeriodEnd: q1, Period: fin.FinPeriodQuarter, Currency: "CNY", Items: map[string]float64{banexg.FinRevenue: 9}},
	}, ormtest.FinTestMS(2020, 10, 10)); kerr != nil {
		t.Fatal(kerr)
	}
	// constituents
	group := "index:W22" + run
	if kerr := refdata.On(q).SaveMemberships(ctx, []*refdata.Membership{
		{Group: group, Sid: stock, StartMS: 10 * day, EndMS: 70 * day, Weight: 0.04},
		{Group: group, Sid: stock + 1, StartMS: 20 * day, Weight: 0.02},
		{Group: group, Sid: stock + 1, StartMS: 5 * day, EndMS: 8 * day},
	}); kerr != nil {
		t.Fatal(kerr)
	}
	// yield curve of a run-unique curve instrument
	curve := refdata.YieldCurveInstrument("src"+run, "CURVE", "CNY")
	if err := seed.Catalog.EnsureInstruments(ctx, []*orm.Instrument{curve}); err != nil {
		t.Fatal(err)
	}
	curveIns := seed.Catalog.Get(orm.ScopeCustom, curve.Symbol)
	d0 := int64(19_000) * day
	var recs []*orm.DataRecord
	for i := int64(0); i < 3; i++ {
		recs = append(recs, &orm.DataRecord{Sid: curveIns.ID, TimeMS: d0 + i*day, EndMS: d0 + (i+1)*day, Closed: true, Values: map[string]any{
			"y10y": 0.03 + float64(i)/1000, refdata.FieldCurveTenors: fmt.Sprintf(`{"10Y":%v,"15Y":0.0%d}`, 0.03+float64(i)/1000, i+1)}})
	}
	if err := series.NewSeriesStore(series.NewSeriesRepo(st)).WriteBatch(ctx, refdata.NewYieldCurveSeriesInfo(), curveIns, recs); err != nil {
		t.Fatal(err)
	}

	check := func(t *testing.T, r *readmodel.Reader) {
		t.Helper()
		eventually(t, "fin rows", func() error {
			page, err := r.FinRows(ctx, readmodel.FinRowsQuery{Statement: fin.FinIncome, Sid: stock, Limit: 2})
			if err != nil {
				return err
			}
			if len(page.Items) != 2 || page.Next == "" || page.Symbol != "600519.SH" || page.Items[0].PublishedMS != pub1 || page.Items[0].PeriodEndMS != q1 ||
				page.Items[0].Values[banexg.FinRevenue] != 10 || page.Items[0].Values[banexg.FinNetIncome] != 2 || page.Items[1].PublishedMS != pub2 {
				return fmt.Errorf("first page %+v", page)
			}
			if _, has := page.Items[1].Values[banexg.FinNetIncome]; has {
				return fmt.Errorf("an unpublished figure must be absent: %+v", page.Items[1].Values)
			}
			next, err := r.FinRows(ctx, readmodel.FinRowsQuery{Statement: fin.FinIncome, Sid: stock, Limit: 2, Cursor: page.Next})
			if err != nil {
				return err
			}
			if len(next.Items) != 1 || next.Next != "" || next.Items[0].PublishedMS != pub3 || next.Items[0].PeriodEndMS != q1 || next.Items[0].Values[banexg.FinRevenue] != 9 {
				return fmt.Errorf("second page %+v", next)
			}
			// point in time: as of the second publication the restatement is not visible
			asOf, err := r.FinRows(ctx, readmodel.FinRowsQuery{Statement: fin.FinIncome, Sid: stock, AsOfMS: pub2})
			if err != nil || len(asOf.Items) != 2 || asOf.AsOfMS != pub2 || asOf.Items[1].PublishedMS != pub2 {
				return fmt.Errorf("as of %d: %+v err=%v", pub2, asOf, err)
			}
			before, err := r.FinRows(ctx, readmodel.FinRowsQuery{Statement: fin.FinIncome, Sid: stock, AsOfMS: pub1 - 1})
			if err != nil || len(before.Items) != 0 {
				return fmt.Errorf("before the first publication: %+v err=%v", before, err)
			}
			byEnd, err := r.FinRows(ctx, readmodel.FinRowsQuery{Statement: fin.FinIncome, Sid: stock, EndFromMS: q2, Fields: []string{banexg.FinRevenue}, Period: fin.FinPeriodQuarter})
			if err != nil || len(byEnd.Items) != 1 || byEnd.Items[0].PeriodEndMS != q2 {
				return fmt.Errorf("period end window: %+v err=%v", byEnd, err)
			}
			return nil
		})
		for _, bad := range []readmodel.FinRowsQuery{
			{Statement: "nope", Sid: stock}, {Statement: fin.FinIncome}, {Statement: fin.FinIncome, Sid: stock, Period: "report"},
			{Statement: fin.FinIncome, Sid: stock, AsOfMS: 5, PubToMS: 9}, {Statement: fin.FinIncome, Sid: stock, Cursor: "garbage"},
			{Statement: fin.FinIncome, Sid: stock, Limit: readmodel.MaxLimit + 1},
		} {
			if _, err := r.FinRows(ctx, bad); !errors.Is(err, readmodel.ErrArgument) {
				t.Fatalf("%+v: err = %v", bad, err)
			}
		}
		eventually(t, "constituents", func() error {
			at, err := r.Constituents(ctx, readmodel.ConstituentsQuery{Group: group, AtMS: 30 * day})
			if err != nil {
				return err
			}
			if at == nil || at.Total != 2 || len(at.Items) != 2 || at.Items[0].Sid != stock || at.Items[0].Symbol != "600519.SH" || at.Items[0].Weight == nil ||
				*at.Items[0].Weight != 0.04 || at.Items[1].Sid != stock+1 || at.Items[1].StartMS != 20*day || at.Items[1].EndMS != 0 {
				return fmt.Errorf("members at 30d: %+v", at)
			}
			late, err := r.Constituents(ctx, readmodel.ConstituentsQuery{Group: group, AtMS: 70 * day}) // [start, end): removed at 70d
			if err != nil || late == nil || len(late.Items) != 1 || late.Items[0].Sid != stock+1 {
				return fmt.Errorf("members at 70d: %+v err=%v", late, err)
			}
			all, err := r.Constituents(ctx, readmodel.ConstituentsQuery{Group: group, Limit: 2})
			if err != nil || all == nil || all.Total != 3 || len(all.Items) != 2 || all.Next == "" {
				return fmt.Errorf("history page: %+v err=%v", all, err)
			}
			rest, err := r.Constituents(ctx, readmodel.ConstituentsQuery{Group: group, Limit: 2, Cursor: all.Next})
			if err != nil || rest == nil || len(rest.Items) != 1 || rest.Next != "" || rest.Items[0].Sid != stock+1 {
				return fmt.Errorf("history rest: %+v err=%v", rest, err)
			}
			return nil
		})
		if missing, err := r.Constituents(ctx, readmodel.ConstituentsQuery{Group: "index:NOPE" + run}); err != nil || missing != nil {
			t.Fatalf("an unknown group must read as nil, got %+v err=%v", missing, err)
		}
		if _, err := r.Constituents(ctx, readmodel.ConstituentsQuery{Group: "000300.SH"}); !errors.Is(err, readmodel.ErrArgument) {
			t.Fatalf("a bare code is not a canonical group id: %v", err)
		}
		eventually(t, "yield curve", func() error {
			page, err := r.YieldCurve(ctx, readmodel.YieldCurveQuery{Sid: curveIns.ID, Limit: 2})
			if err != nil {
				return err
			}
			if page == nil || len(page.Items) != 2 || page.Next == "" || page.Items[0].TimeMS != d0 || page.Items[0].AvailableMS != d0+day ||
				page.Items[0].Tenors["10Y"] != 0.03 || page.Items[0].Tenors["15Y"] != 0.01 {
				return fmt.Errorf("first page %+v", page)
			}
			next, err := r.YieldCurve(ctx, readmodel.YieldCurveQuery{Sid: curveIns.ID, Limit: 2, Cursor: page.Next})
			if err != nil || len(next.Items) != 1 || next.Items[0].TimeMS != d0+2*day || next.Next != "" {
				return fmt.Errorf("second page %+v err=%v", next, err)
			}
			return nil
		})
		if _, err := r.YieldCurve(ctx, readmodel.YieldCurveQuery{Sid: stock}); !errors.Is(err, readmodel.ErrArgument) {
			t.Fatalf("a stock is not a yield curve: %v", err)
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
