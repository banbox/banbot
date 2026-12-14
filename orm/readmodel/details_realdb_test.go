package readmodel_test

import (
	"context"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestRealDBQuestReadDetails(t *testing.T) {
	realDBReadDetails(t, ormtest.RealDBQuestEnv, "questdb")
}

func TestRealDBTimescaleReadDetails(t *testing.T) {
	realDBReadDetails(t, ormtest.RealDBPgEnv, "timescale")
}

// realDBReadDetails covers the keyed and pushed-down reads, the venue names and the schema status on a real
// database, through a writing handle and the direct read-only connection.
func realDBReadDetails(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	seed := readmodeltest.Seed(ctx, t, st, dataDir)
	q, conn, err := st.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Release)
	check := func(t *testing.T, r *readmodel.Reader) { checkReadDetails(ctx, t, r, seed) }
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

func checkReadDetails(ctx context.Context, t *testing.T, r *readmodel.Reader, seed *readmodeltest.Seeded) {
	t.Helper()
	stock := seed.Sids["600519.SH"]

	// pushed-down filters give what the in-memory filters of the contract give
	eventually(t, "instruments", func() error {
		all, err := r.SearchInstruments(ctx, readmodel.InstrumentQuery{Scopes: []string{seed.Scope}})
		if err != nil || all.Total != len(seed.Sids) {
			return errTotal(all, err)
		}
		return nil
	})
	byAsset, err := r.SearchInstruments(ctx, readmodel.InstrumentQuery{Scopes: []string{seed.Scope, "no-such-scope"}, Assets: []string{"stock", "etf"}})
	if err != nil || byAsset.Total == 0 {
		t.Fatalf("scope+asset search = %+v err=%v", byAsset, err)
	}
	for _, it := range byAsset.Items {
		if it.Scope != seed.Scope || it.Asset != "stock" && it.Asset != "etf" {
			t.Fatalf("filter leaked %+v", it)
		}
	}
	byKind, err := r.SearchInstruments(ctx, readmodel.InstrumentQuery{Scopes: []string{seed.Scope}, Kinds: []string{"option"}})
	if err != nil || byKind.Total != 1 || byKind.Items[0].Kind != "option" {
		t.Fatalf("kind search = %+v err=%v", byKind, err)
	}
	if none, err := r.SearchInstruments(ctx, readmodel.InstrumentQuery{Scopes: []string{"no-such-scope"}}); err != nil || none.Total != 0 {
		t.Fatalf("unknown scope = %+v err=%v", none, err)
	}

	// the original venue name: the alias source, in the search items and in the detail
	detail, err := r.GetInstrument(ctx, stock)
	if err != nil || detail == nil || len(detail.Aliases) != 1 || !slices.Equal(detail.Venues, []string{detail.Aliases[0].Source}) {
		t.Fatalf("detail venues = %+v err=%v", detail, err)
	}
	page, err := r.SearchInstruments(ctx, readmodel.InstrumentQuery{Scopes: []string{seed.Scope}})
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range page.Items {
		want := []string{}
		if it.Sid == stock {
			want = detail.Venues
		}
		if !slices.Equal(it.Venues, want) || it.Venues == nil {
			t.Fatalf("%s venues = %#v, want %v", it.Symbol, it.Venues, want)
		}
	}

	// scope summaries are counted by the database and agree with the instrument list
	scopes, err := r.ListScopes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(scopes, func(s readmodel.ScopeSummary) bool { return s.Scope == seed.Scope })
	if i < 0 || scopes[i].Instruments != len(seed.Sids) {
		t.Fatalf("scopes = %+v", scopes)
	}
	perAsset := map[string]int{}
	total := 0
	for _, it := range page.Items {
		perAsset[it.Asset]++
		total++
	}
	if total != scopes[i].Instruments || len(perAsset) != len(scopes[i].Assets) {
		t.Fatalf("assets = %v, want %v", scopes[i].Assets, perAsset)
	}
	for asset, n := range perAsset {
		if scopes[i].Assets[asset] != n {
			t.Fatalf("assets = %v, want %v", scopes[i].Assets, perAsset)
		}
	}

	// the schema status says the database is at the version of this binary
	status, err := r.SchemaStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wantTarget := storage.ExpectedSchemaVersion(r.Backend() == readmodel.BackendQuestDB)
	if status.CurrentVersion != wantTarget || status.TargetVersion != wantTarget || !status.UpToDate || status.PendingVersions == nil || len(status.PendingVersions) != 0 ||
		status.Backend != r.Backend() || status.SchemaVersion != readmodel.SchemaVersion {
		t.Fatalf("schema status = %+v, want version %d", status, wantTarget)
	}
}

func errTotal(page *readmodel.InstrumentPage, err error) error {
	if err != nil {
		return err
	}
	return &totalError{page.Total}
}

type totalError struct{ total int }

func (e *totalError) Error() string { return "not all instruments are visible yet" }
