package readmodel_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestRealDBQuestReadModel(t *testing.T) {
	realDBReadModel(t, ormtest.RealDBQuestEnv, "questdb")
}

func TestRealDBTimescaleReadModel(t *testing.T) {
	realDBReadModel(t, ormtest.RealDBPgEnv, "timescale")
}

// realDBReadModel seeds a run-unique scope through the write paths of the runtime, then reads it back through
// the read model twice: with the handle of the writing storage and with the direct read-only connection the
// CLI uses. Both must give the same answers on both backends.
func realDBReadModel(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	seed := readmodeltest.Seed(ctx, t, st, dataDir)

	q, conn, err := st.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Release)
	check := func(t *testing.T, r *readmodel.Reader) {
		t.Helper()
		if want := map[string]string{"questdb": readmodel.BackendQuestDB, "timescale": readmodel.BackendTimescale}[dbType]; r.Backend() != want {
			t.Fatalf("backend = %s, want %s", r.Backend(), want)
		}
		checkInstruments(ctx, t, r, seed)
		checkCoverage(ctx, t, r, seed)
		checkCalendar(ctx, t, r, seed)
		checkSIDs(ctx, t, r, seed)
		checkTableColumns(ctx, t, r)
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

// TestRealDBConnectIsReadOnly: the direct session refuses writes with orm.ErrReadOnly, on both backends.
func TestRealDBConnectIsReadOnly(t *testing.T) {
	for _, c := range []struct{ env, dbType string }{{ormtest.RealDBQuestEnv, "questdb"}, {ormtest.RealDBPgEnv, "timescale"}} {
		t.Run(c.dbType, func(t *testing.T) {
			_, dataDir := storagetest.RealDBOpen(t, c.env, c.dbType)
			ctx := context.Background()
			r, closeFn, err := readmodel.Connect(ctx, readmodel.ConnectOptions{URL: os.Getenv(c.env), DBType: c.dbType, DataDir: dataDir})
			if err != nil {
				t.Fatal(err)
			}
			defer closeFn()
			if !r.Queries().Storage().ReadOnly() {
				t.Fatal("reader storage is not read-only")
			}
			for _, sql := range []string{`CREATE TABLE readmodel_must_not_exist (a int)`, `DELETE FROM schema_migrations`} {
				if _, err := r.Queries().DB.Exec(ctx, sql); !errors.Is(err, orm.ErrReadOnly) {
					t.Fatalf("%q through the reader: err = %v, want orm.ErrReadOnly", sql, err)
				}
			}
		})
	}
}

// TestConnectUnreachableDoesNotLeakOrStart: an unreachable server is database_unavailable without the URL.
func TestConnectUnreachableDoesNotLeakOrStart(t *testing.T) {
	for _, dbType := range []string{"questdb", "timescale", ""} {
		_, _, err := readmodel.Connect(context.Background(), readmodel.ConnectOptions{URL: "postgres://u:secretpw@127.0.0.1:1/d", DBType: dbType, DataDir: t.TempDir()})
		var ce *readmodel.ConnectError
		if !errors.As(err, &ce) || ce.Code != "database_unavailable" || strings.Contains(ce.Message, "secretpw") {
			t.Errorf("db_type %q: error = %#v", dbType, err)
		}
	}
}

func TestConnectRejectsBadOptions(t *testing.T) {
	for name, opts := range map[string]readmodel.ConnectOptions{
		"empty url":    {},
		"bad url":      {URL: "://"},
		"unknown type": {URL: "postgres://u:p@h:5432/d", DBType: "mysql"},
	} {
		_, _, err := readmodel.Connect(context.Background(), opts)
		var ce *readmodel.ConnectError
		if !errors.As(err, &ce) || ce.Code != "invalid_config" || strings.Contains(ce.Message, "u:p") {
			t.Errorf("%s: error = %#v", name, err)
		}
	}
}

// eventually retries a read until it holds: QuestDB applies WAL writes asynchronously.
func eventually(t *testing.T, what string, check func() error) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var err error
	for {
		if err = check(); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %v", what, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func checkInstruments(ctx context.Context, t *testing.T, r *readmodel.Reader, seed *readmodeltest.Seeded) {
	t.Helper()
	all, err := r.SearchInstruments(ctx, readmodel.InstrumentQuery{Scopes: []string{seed.Scope}})
	if err != nil {
		t.Fatal(err)
	}
	if all.Total != len(seed.Sids) || len(all.Items) != len(seed.Sids) || all.Next != "" {
		t.Fatalf("scope search: total %d items %d next %q, want %d", all.Total, len(all.Items), all.Next, len(seed.Sids))
	}
	if !slices.IsSortedFunc(all.Items, func(a, b readmodel.Instrument) int { return int(a.Sid) - int(b.Sid) }) {
		t.Fatalf("items are not ordered by sid: %+v", all.Items)
	}
	// pagination walks every instrument exactly once
	var walked []int32
	cursor := ""
	for pages := 0; ; pages++ {
		page, err := r.SearchInstruments(ctx, readmodel.InstrumentQuery{Scopes: []string{seed.Scope}, Cursor: cursor, Limit: 2})
		if err != nil {
			t.Fatal(err)
		}
		if page.Total != len(seed.Sids) || len(page.Items) > 2 || pages > len(seed.Sids) {
			t.Fatalf("page %d: %+v", pages, page)
		}
		for _, it := range page.Items {
			walked = append(walked, it.Sid)
		}
		if cursor = page.Next; cursor == "" {
			break
		}
	}
	if len(walked) != len(seed.Sids) {
		t.Fatalf("pagination walked %v, want %d instruments", walked, len(seed.Sids))
	}
	stock := seed.Sids["600519.SH"]
	for name, q := range map[string]readmodel.InstrumentQuery{
		"asset":    {Scopes: []string{seed.Scope}, Assets: []string{"stock"}, Keyword: "6005"},
		"kind":     {Scopes: []string{seed.Scope}, Kinds: []string{orm.KindSpot}, Assets: []string{"stock"}, Keyword: "519"},
		"keyword":  {Scopes: []string{seed.Scope}, Keyword: "rAw"},
		"name zh":  {Scopes: []string{seed.Scope}, Keyword: "茅台"},         // the user name
		"name en":  {Scopes: []string{seed.Scope}, Keyword: "moutai alt"}, // a name of another venue still matches
		"name old": {Scopes: []string{seed.Scope}, Keyword: "贵州"},         // so does a name the reader does not choose
	} {
		page, err := r.SearchInstruments(ctx, q)
		if err != nil || page.Total == 0 || !slices.ContainsFunc(page.Items, func(i readmodel.Instrument) bool { return i.Sid == stock }) {
			t.Fatalf("%s search: %+v err=%v, want sid %d", name, page, err, stock)
		}
	}
	market, err := readmodel.NewMarketFilter("rm", &config.MarketConfig{Venue: seed.Scope, Asset: []string{"stock"}})
	if err != nil {
		t.Fatal(err)
	}
	byMarket, err := r.SearchInstruments(ctx, readmodel.InstrumentQuery{Market: market})
	if err != nil || byMarket.Total == 0 {
		t.Fatalf("market search: %+v err=%v", byMarket, err)
	}
	for _, it := range byMarket.Items {
		if it.Scope != seed.Scope || it.Asset != "stock" {
			t.Fatalf("market filter leaked %+v", it)
		}
	}
	detail, err := r.GetInstrument(ctx, stock)
	if err != nil || detail == nil || detail.Symbol != "600519.SH" || detail.CalendarID != seed.CalendarID || len(detail.Aliases) != 1 {
		t.Fatalf("detail = %+v err=%v", detail, err)
	}
	// Venues: the alias source finds the instrument whatever its scope; the scope venue finds its own instruments;
	// both filters apply together; an unknown venue finds nothing.
	srcVenue := detail.Aliases[0].Source
	for name, c := range map[string]struct {
		q    readmodel.InstrumentQuery
		want int
	}{
		"alias source":  {readmodel.InstrumentQuery{Venues: []string{srcVenue}}, 1},
		"scope venue":   {readmodel.InstrumentQuery{Venues: []string{seed.Scope}}, len(seed.Sids)},
		"both venues":   {readmodel.InstrumentQuery{Venues: []string{srcVenue, seed.Scope}}, len(seed.Sids)},
		"venue + asset": {readmodel.InstrumentQuery{Venues: []string{seed.Scope}, Assets: []string{"stock"}, Scopes: []string{seed.Scope}}, -1},
		"unknown":       {readmodel.InstrumentQuery{Venues: []string{"nosuchvenue"}}, 0},
	} {
		page, err := r.SearchInstruments(ctx, c.q)
		if err != nil || c.want >= 0 && page.Total != c.want || c.want < 0 && page.Total == 0 {
			t.Fatalf("venues %s: %+v err=%v, want %d", name, page, err, c.want)
		}
	}
	inMarket, err := r.InMarket(ctx, market, stock, 2_000_000_000)
	if err != nil || !inMarket[stock] || inMarket[2_000_000_000] {
		t.Fatalf("InMarket = %v err=%v", inMarket, err)
	}
	wantNames := []readmodel.Name{{Lang: "en", Name: seed.Names["en"][0], Source: seed.Names["en"][1]},
		{Lang: "zh", Name: seed.Names["zh"][0], Source: seed.Names["zh"][1]}}
	if !slices.Equal(detail.Names, wantNames) {
		t.Fatalf("detail names = %+v, want %+v", detail.Names, wantNames)
	}
	for _, it := range all.Items { // search items carry the same chosen names; instruments without names carry []
		want := []readmodel.Name{}
		if it.Sid == stock {
			want = wantNames
		}
		if !slices.Equal(it.Names, want) || it.Names == nil {
			t.Fatalf("%s names = %#v, want %v", it.Symbol, it.Names, want)
		}
	}
	if none, err := r.SearchInstruments(ctx, readmodel.InstrumentQuery{Scopes: []string{seed.Scope}, Keyword: "no-such-name-xyz"}); err != nil || none.Total != 0 {
		t.Fatalf("a keyword that matches nothing: %+v err=%v", none, err)
	}
	if missing, err := r.GetInstrument(ctx, 2_000_000_000); err != nil || missing != nil {
		t.Fatalf("unknown sid = %+v err=%v", missing, err)
	}
	if _, err := r.SearchInstruments(ctx, readmodel.InstrumentQuery{Cursor: "bogus"}); err == nil || !strings.Contains(err.Error(), "invalid cursor") {
		t.Fatalf("bogus cursor error = %v", err)
	}
	scopes, err := r.ListScopes(ctx)
	if err != nil || !slices.ContainsFunc(scopes, func(s readmodel.ScopeSummary) bool { return s.Scope == seed.Scope && s.Instruments == len(seed.Sids) }) {
		t.Fatalf("scopes = %+v err=%v", scopes, err)
	}
}

func checkCoverage(ctx context.Context, t *testing.T, r *readmodel.Reader, seed *readmodeltest.Seeded) {
	t.Helper()
	stock := seed.Sids["600519.SH"]
	eventually(t, "coverage", func() error {
		page, err := r.ListCoverage(ctx, readmodel.RangeQuery{Sid: stock})
		if err != nil {
			return err
		}
		want := []readmodel.Coverage{
			{Sid: stock, Table: "bar_stock_1d", Source: "kline", Timeframe: "1d", HasData: true, StartMs: 1_000_000, StopMs: 5_000_000, Segments: 1},
			{Sid: stock, Table: "bar_stock_1d", Source: "kline", Timeframe: "1d", HasData: false, StartMs: 5_000_000, StopMs: 6_000_000, Segments: 1},
			{Sid: stock, Table: "bar_stock_1h", Source: "kline", Timeframe: "1h", HasData: true, StartMs: 0, StopMs: 3_600_000, Segments: 1},
		}
		if !slices.Equal(page.Items, want) || page.Total != 3 {
			return fmt.Errorf("coverage = %+v total %d", page.Items, page.Total)
		}
		return nil
	})
	hasData := true
	page, err := r.ListCoverage(ctx, readmodel.RangeQuery{Sid: stock, Timeframe: "1d", HasData: &hasData})
	if err != nil || len(page.Items) != 1 || page.Items[0].StopMs != 5_000_000 {
		t.Fatalf("filtered coverage = %+v err=%v", page, err)
	}
	paged, err := r.ListCoverage(ctx, readmodel.RangeQuery{Sid: stock, Limit: 2})
	if err != nil || len(paged.Items) != 2 || paged.Next == "" {
		t.Fatalf("paged coverage = %+v err=%v", paged, err)
	}
	rest, err := r.ListCoverage(ctx, readmodel.RangeQuery{Sid: stock, Limit: 2, Cursor: paged.Next})
	if err != nil || len(rest.Items) != 1 || rest.Next != "" {
		t.Fatalf("second coverage page = %+v err=%v", rest, err)
	}
	segs, err := r.ListSegments(ctx, stock, "bar_stock_1d", "")
	if err != nil || len(segs) != 2 || segs[0].StartMs != 1_000_000 || segs[1].HasData {
		t.Fatalf("segments = %+v err=%v", segs, err)
	}
}

func checkCalendar(ctx context.Context, t *testing.T, r *readmodel.Reader, seed *readmodeltest.Seeded) {
	t.Helper()
	eventually(t, "calendar", func() error {
		info, err := r.GetCalendar(ctx, seed.CalendarID)
		if err != nil || info == nil {
			return fmt.Errorf("calendar = %+v err=%v", info, err)
		}
		if info.TZ != "Asia/Shanghai" || info.FromDay != 20260105 || info.ToDay != 20260109 {
			return fmt.Errorf("coverage = %+v", info)
		}
		return nil
	})
	list, err := r.ListCalendars(ctx)
	if err != nil || !slices.ContainsFunc(list, func(c readmodel.CalendarInfo) bool { return c.ID == seed.CalendarID }) {
		t.Fatalf("calendars = %+v err=%v", list, err)
	}
	days, err := r.CalendarDays(ctx, seed.CalendarID, 20260105, 20260109)
	if err != nil || len(days) != 3 {
		t.Fatalf("days = %+v err=%v", days, err)
	}
	if days[0].Date != 20260105 || days[2].Date != 20260108 || len(days[0].Sessions) != 1 ||
		days[0].Sessions[0].Kind != calendar.KindRegular || days[0].Sessions[0].EndMs-days[0].Sessions[0].StartMs != 3_600_000 {
		t.Fatalf("day payload = %+v", days)
	}
	if info, err := r.GetCalendar(ctx, "nope"+seed.CalendarID); err != nil || info != nil {
		t.Fatalf("unknown calendar = %+v err=%v", info, err)
	}
}

func checkSIDs(ctx context.Context, t *testing.T, r *readmodel.Reader, seed *readmodeltest.Seeded) {
	t.Helper()
	mapping, err := r.ExportSIDs(ctx, seed.Scope)
	if err != nil || mapping.Count != len(seed.Sids) || mapping.Source != readmodel.SIDSourceInstrument {
		t.Fatalf("export = %+v err=%v", mapping, err)
	}
	for _, e := range mapping.Items {
		if e.Scope != seed.Scope || seed.Sids[e.Symbol] != e.Sid {
			t.Fatalf("entry %+v, want sid %d", e, seed.Sids[e.Symbol])
		}
	}
	res, err := r.VerifySIDs(ctx, mapping.Items)
	if err != nil || !res.OK || res.Matched != len(seed.Sids) || res.Extra != 0 {
		t.Fatalf("verify own export = %+v err=%v", res, err)
	}
	changed := slices.Clone(mapping.Items)
	changed[0].Sid += 1_000_000
	changed = append(changed, readmodel.SIDEntry{Scope: seed.Scope, Symbol: "NOPE", Sid: changed[1].Sid})
	res, err = r.VerifySIDs(ctx, changed)
	if err != nil || res.OK || len(res.Conflicts) != 1 || len(res.Missing) != 1 || len(res.Taken) != 1 {
		t.Fatalf("verify changed = %+v err=%v", res, err)
	}
}

// checkTableColumns proves the contract against the live schema: every logical column of every table exists in
// the physical table of the backend.
func checkTableColumns(ctx context.Context, t *testing.T, r *readmodel.Reader) {
	t.Helper()
	quest := r.Backend() == readmodel.BackendQuestDB
	for _, tb := range readmodel.Tables() {
		name := tb.Timescale
		query := `SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = $1`
		if quest {
			name = tb.QuestDB
			query = `SELECT "column" FROM table_columns('` + strings.ReplaceAll(name, "'", "") + `')`
		}
		var args []any
		if !quest {
			args = append(args, name)
		}
		rows, err := r.Queries().DB.Query(ctx, query, args...)
		if err != nil {
			t.Fatalf("%s columns: %v", name, err)
		}
		have := map[string]bool{}
		for rows.Next() {
			var col string
			if err := rows.Scan(&col); err != nil {
				t.Fatal(err)
			}
			have[col] = true
		}
		rows.Close()
		if len(have) == 0 {
			// the fx series table is created with the first rate; every other table by the schema steps
			if tb.Name != readmodel.TableFXRate {
				t.Errorf("table %s does not exist on %s", name, r.Backend())
			}
			continue
		}
		for _, col := range tb.Columns {
			if !have[col.Name] {
				t.Errorf("%s lacks the contract column %s", name, col.Name)
			}
		}
	}
}
