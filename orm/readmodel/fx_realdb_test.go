package readmodel_test

import (
	"context"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestRealDBQuestFXRead(t *testing.T) { realDBFXRead(t, ormtest.RealDBQuestEnv, "questdb") }

func TestRealDBTimescaleFXRead(t *testing.T) { realDBFXRead(t, ormtest.RealDBPgEnv, "timescale") }

// realDBFXRead stores the daily rates of run-unique currency pairs and reads them back raw and as the engine
// converts: the answers must equal those of the engine's own provider (refdata.FXRates over the store loader).
func realDBFXRead(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	seed := readmodeltest.Seed(ctx, t, st, dataDir)
	q, conn, err := st.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Release)
	run := strings.ToUpper(ormtest.RealDBRunID())
	x, y, z, w := "X"+run, "Y"+run, "Z"+run, "W"+run
	const day = int64(86_400_000)
	d0 := int64(19_000) * day
	store := series.NewSeriesStore(series.NewSeriesRepo(st))
	write := func(base, quote string, rates ...float64) {
		t.Helper()
		pair := refdata.FXInstrument(base, quote)
		if err := seed.Catalog.EnsureInstruments(ctx, []*orm.Instrument{pair}); err != nil {
			t.Fatal(err)
		}
		ins := seed.Catalog.Get(orm.ScopeCustom, pair.Symbol)
		var recs []*orm.DataRecord
		for i, rate := range rates {
			ts := d0 + int64(i)*day
			recs = append(recs, &orm.DataRecord{Sid: ins.ID, TimeMS: ts, EndMS: ts + day, Closed: true, Values: map[string]any{refdata.FieldFXRate: rate}})
		}
		if err := store.WriteBatch(ctx, refdata.NewFXRateSeriesInfo(), ins, recs); err != nil {
			t.Fatal(err)
		}
	}
	write(x, y, 2, 2.5, 4) // X/Y
	write(z, y, 10, 20)    // Z/Y

	check := func(t *testing.T, r *readmodel.Reader) {
		t.Helper()
		var page *readmodel.FXRatesPage
		for _, pair := range [][2]string{{x, y}, {z, y}} { // QuestDB WAL: wait until every written row is visible
			want := map[string]int{x: 3, z: 2}[pair[0]]
			eventually(t, "rows of "+pair[0], func() error {
				got, err := r.ReadFXRates(ctx, readmodel.FXRatesQuery{Base: pair[0], Quote: pair[1]})
				if err != nil || len(got.Items) != want {
					return fmt.Errorf("rows %+v %v", got, err)
				}
				return nil
			})
		}
		eventually(t, "raw rows", func() error {
			var err error
			if page, err = r.ReadFXRates(ctx, readmodel.FXRatesQuery{Base: x, Quote: y, Limit: 2}); err != nil {
				return err
			}
			if len(page.Items) != 2 || page.Next == "" {
				return fmt.Errorf("raw page %+v", page)
			}
			return nil
		})
		if !page.Stored || page.InverseStored || page.Pair != x+"/"+y || page.Items[0].TimeMs != d0 || page.Items[0].KnownMs != d0+day ||
			page.Items[0].Rate != 2 || !page.Items[0].Usable || page.Items[1].Rate != 2.5 {
			t.Fatalf("raw page = %+v", page)
		}
		rest, err := r.ReadFXRates(ctx, readmodel.FXRatesQuery{Base: x, Quote: y, Limit: 2, Cursor: page.Next})
		if err != nil || len(rest.Items) != 1 || rest.Items[0].Rate != 4 || rest.Next != "" {
			t.Fatalf("second page = %+v %v", rest, err)
		}
		win, err := r.ReadFXRates(ctx, readmodel.FXRatesQuery{Base: x, Quote: y, StartMs: d0 + day, EndMs: d0 + 2*day})
		if err != nil || len(win.Items) != 1 || win.Items[0].Rate != 2.5 {
			t.Fatalf("window = %+v %v", win, err)
		}
		inv, err := r.ReadFXRates(ctx, readmodel.FXRatesQuery{Base: y, Quote: x})
		if err != nil || inv.Stored || !inv.InverseStored || len(inv.Items) != 0 {
			t.Fatalf("inverse pair = %+v %v", inv, err)
		}
		none, err := r.ReadFXRates(ctx, readmodel.FXRatesQuery{Base: w, Quote: y})
		if err != nil || none.Stored || none.InverseStored || len(none.Items) != 0 || none.Items == nil {
			t.Fatalf("unknown pair = %+v %v", none, err)
		}

		// as the engine converts: a day's close is usable from the end of the day, weekends and holidays carry the
		// last close forward, the inverse of a stored pair converts, and a missing pair goes through the base
		times := []int64{d0 + day - 1, d0 + day, d0 + day + 5, d0 + 2*day, d0 + 3*day, d0 + 30*day}
		for _, c := range []struct {
			from, to string
			via      string
			source   string
		}{{x, y, "", readmodel.FXSourceStored}, {y, x, "", readmodel.FXSourceStored}, {x, z, y, readmodel.FXSourceStored},
			{x, z, "", readmodel.FXSourceUnavailable}, {x, w, y, readmodel.FXSourceUnavailable}} {
			got, err := r.ReadFXQuotes(ctx, readmodel.FXQuotesQuery{From: c.from, To: c.to, AtMs: times, Base: c.via})
			if err != nil || len(got.Items) != len(times) {
				t.Fatalf("%s/%s quotes = %+v %v", c.from, c.to, got, err)
			}
			ref := refdata.NewFXRates(ctx, refdata.FXOptions{Base: c.via, Loader: refdata.NewFXStoreLoader(store, seed.Catalog, refdata.FXStoreOptions{})})
			for i, item := range got.Items {
				want, ok := ref.Rate(c.from, c.to, times[i])
				if item.OK != ok || ok && math.Abs(*item.Rate-want) > 1e-12 || !ok && item.Rate != nil {
					t.Fatalf("%s/%s at %d: read %+v, engine %v %v", c.from, c.to, times[i], item, want, ok)
				}
				if ok != (item.Source == readmodel.FXSourceStored) || item.Legs == nil {
					t.Fatalf("%s/%s at %d: source %+v", c.from, c.to, times[i], item)
				}
			}
		}
		direct, _ := r.ReadFXQuotes(ctx, readmodel.FXQuotesQuery{From: x, To: y, AtMs: times})
		if direct.Items[0].OK || *direct.Items[1].Rate != 2 || *direct.Items[2].Rate != 2 || *direct.Items[3].Rate != 2.5 || *direct.Items[5].Rate != 4 {
			t.Fatalf("direct quotes = %+v", direct.Items)
		}
		if l := direct.Items[1].Legs; len(l) != 1 || l[0].Pair != x+"/"+y || l[0].Inverse || l[0].KnownMS != d0+day {
			t.Fatalf("direct legs = %+v", l)
		}
		back, _ := r.ReadFXQuotes(ctx, readmodel.FXQuotesQuery{From: y, To: x, AtMs: times})
		if l := back.Items[3].Legs; *back.Items[3].Rate != 0.4 || len(l) != 1 || !l[0].Inverse || l[0].Stored != 2.5 {
			t.Fatalf("inverse quote = %+v", back.Items[3])
		}
		tri, _ := r.ReadFXQuotes(ctx, readmodel.FXQuotesQuery{From: x, To: z, AtMs: times, Base: y})
		if l := tri.Items[3].Legs; math.Abs(*tri.Items[3].Rate-2.5/20) > 1e-12 || len(l) != 2 || l[0].Pair != x+"/"+y || l[1].Pair != z+"/"+y || !l[1].Inverse {
			t.Fatalf("triangulated quote = %+v", tri.Items[3])
		}
		fixed, _ := r.ReadFXQuotes(ctx, readmodel.FXQuotesQuery{From: y, To: x, AtMs: times[:1], Fixed: map[string]float64{x + "/" + y: 8}})
		if fixed.Items[0].Source != readmodel.FXSourceFixed || *fixed.Items[0].Rate != 0.125 {
			t.Fatalf("fixed quote = %+v", fixed.Items[0])
		}
		same, _ := r.ReadFXQuotes(ctx, readmodel.FXQuotesQuery{From: x, To: x, AtMs: times[:1]})
		if same.Items[0].Source != readmodel.FXSourceIdentity || *same.Items[0].Rate != 1 {
			t.Fatalf("identity quote = %+v", same.Items[0])
		}
		// a grid is paged by the database-free time cursor
		g1, err := r.ReadFXQuotes(ctx, readmodel.FXQuotesQuery{From: x, To: y, StartMs: d0, EndMs: d0 + 5*day, Limit: 3})
		if err != nil || len(g1.Items) != 3 || g1.Next == "" {
			t.Fatalf("grid page = %+v %v", g1, err)
		}
		g2, err := r.ReadFXQuotes(ctx, readmodel.FXQuotesQuery{From: x, To: y, StartMs: d0, EndMs: d0 + 5*day, Limit: 3, Cursor: g1.Next})
		if err != nil || len(g2.Items) != 2 || g2.Next != "" || g2.Items[0].AtMs != d0+3*day {
			t.Fatalf("grid page 2 = %+v %v", g2, err)
		}
		for _, bad := range []readmodel.FXQuotesQuery{{From: x}, {From: x, To: y}, {From: x, To: y, AtMs: times, StartMs: 1, EndMs: 2}, {From: x, To: y, AtMs: times, Limit: readmodel.MaxFXLimit + 1}} {
			if _, err := r.ReadFXQuotes(ctx, bad); err == nil {
				t.Fatalf("bad query %+v accepted", bad)
			}
		}
		if _, err := r.ReadFXRates(ctx, readmodel.FXRatesQuery{Base: x, Quote: y, Limit: readmodel.MaxFXLimit + 1}); err == nil {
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
