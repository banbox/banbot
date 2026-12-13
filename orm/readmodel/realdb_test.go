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

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/exg/calendarsync"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/calendarstore"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestRealDBQuestReadModel(t *testing.T) {
	realDBReadModel(t, ormtest.RealDBQuestEnv, "questdb")
}

func TestRealDBTimescaleReadModel(t *testing.T) {
	realDBReadModel(t, ormtest.RealDBPgEnv, "timescale")
}

type seeded struct {
	scope, calendarID string
	sids              map[string]int32 // symbol -> sid
}

// realDBReadModel seeds a run-unique scope through the write paths of the runtime, then reads it back through
// the read model twice: with the handle of the writing storage and with the direct read-only connection the
// CLI uses. Both must give the same answers on both backends.
func realDBReadModel(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	seed := seedRun(ctx, t, st, dataDir)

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

// TestRealDBTimescaleConnectIsReadOnly: the direct session refuses writes, whatever the caller does.
func TestRealDBTimescaleConnectIsReadOnly(t *testing.T) {
	_, dataDir := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescale")
	ctx := context.Background()
	r, closeFn, err := readmodel.Connect(ctx, readmodel.ConnectOptions{URL: os.Getenv(ormtest.RealDBPgEnv), DBType: "timescale", DataDir: dataDir})
	if err != nil {
		t.Fatal(err)
	}
	defer closeFn()
	if _, err := r.Queries().DB.Exec(ctx, `CREATE TABLE readmodel_must_not_exist (a int)`); err == nil {
		t.Fatal("a write through the read-only session succeeded")
	}
}

func TestConnectRejectsBadOptions(t *testing.T) {
	for name, opts := range map[string]readmodel.ConnectOptions{
		"empty url":    {},
		"bad url":      {URL: "://"},
		"unknown type": {URL: "postgres://u:p@h:5432/d", DBType: "mysql"},
		"odd port":     {URL: "postgres://u:p@h:1234/d"},
	} {
		_, _, err := readmodel.Connect(context.Background(), opts)
		var ce *readmodel.ConnectError
		if !errors.As(err, &ce) || ce.Code != "invalid_config" || strings.Contains(ce.Message, "u:p") {
			t.Errorf("%s: error = %#v", name, err)
		}
	}
}

func seedRun(ctx context.Context, t *testing.T, st *storage.Storage, dataDir string) *seeded {
	t.Helper()
	run := ormtest.RealDBRunID()
	seed := &seeded{scope: "rm" + run, calendarID: "cal" + run, sids: map[string]int32{}}
	allocator := catalog.NewSIDAllocatorForStorage(st.Identity(), dataDir)
	cat := catalog.NewCatalogWithStorage(st, allocator, seed.scope)
	if err := catalog.BindExSymbolRecoveryDir(cat, dataDir); err != nil {
		t.Fatal(err)
	}
	wq, conn, err := cat.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()

	var adds []*orm.Instrument
	for _, fx := range ormtest.InstrumentFixtures() {
		ins, err := orm.NewInstrument(fx.Venue, fx.Info, fx.Market)
		if err != nil {
			t.Fatal(err)
		}
		ins.Scope = seed.scope
		if ins.Symbol == "600519.SH" {
			ins.CalendarID = seed.calendarID
		}
		adds = append(adds, ins)
	}
	if err := cat.EnsureInstruments(ctx, adds); err != nil {
		t.Fatalf("EnsureInstruments: %v", err)
	}
	for _, ins := range adds {
		seed.sids[ins.Symbol] = cat.Get(seed.scope, ins.Symbol).ID
	}
	stock := seed.sids["600519.SH"]
	cq := catalog.On(wq).WithCatalog(cat)
	if err := cq.SaveAliases(ctx, []*orm.SymbolAlias{{Sid: stock, Source: "src" + run, RawID: "RAW" + run, StartMs: 0}}); err != nil {
		t.Fatalf("SaveAliases: %v", err)
	}

	sq := series.On(wq)
	for _, span := range []struct {
		table, tf   string
		start, stop int64
		has         bool
	}{{"bar_stock_1d", "1d", 1_000_000, 5_000_000, true}, {"bar_stock_1d", "1d", 5_000_000, 6_000_000, false}, {"bar_stock_1h", "1h", 0, 3_600_000, true}} {
		if err := sq.UpdateSRanges(ctx, stock, span.table, span.tf, span.start, span.stop, span.has); err != nil {
			t.Fatalf("UpdateSRanges: %v", err)
		}
	}

	day := func(date int32, startMs int64) calendar.Day {
		return calendar.Day{Date: date, Sessions: []calendar.Session{{Kind: calendar.KindRegular, Start: startMs, End: startMs + 3_600_000}}}
	}
	base := time.Date(2026, 1, 5, 1, 30, 0, 0, time.UTC).UnixMilli()
	_, saveErr := calendarstore.On(wq).SaveCalendar(ctx, &calendarsync.CalendarUpdate{
		ID: seed.calendarID, TZ: "Asia/Shanghai", Source: calendarsync.CalendarSourceProvider, From: 20260105, To: 20260109,
		Days: []calendar.Day{day(20260105, base), day(20260106, base+86_400_000), day(20260108, base+3*86_400_000)},
	})
	if saveErr != nil {
		t.Fatalf("SaveCalendar: %v", saveErr)
	}
	return seed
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

func checkInstruments(ctx context.Context, t *testing.T, r *readmodel.Reader, seed *seeded) {
	t.Helper()
	all, err := r.SearchInstruments(ctx, readmodel.InstrumentQuery{Scopes: []string{seed.scope}})
	if err != nil {
		t.Fatal(err)
	}
	if all.Total != len(seed.sids) || len(all.Items) != len(seed.sids) || all.Next != "" {
		t.Fatalf("scope search: total %d items %d next %q, want %d", all.Total, len(all.Items), all.Next, len(seed.sids))
	}
	if !slices.IsSortedFunc(all.Items, func(a, b readmodel.Instrument) int { return int(a.Sid) - int(b.Sid) }) {
		t.Fatalf("items are not ordered by sid: %+v", all.Items)
	}
	// pagination walks every instrument exactly once
	var walked []int32
	cursor := ""
	for pages := 0; ; pages++ {
		page, err := r.SearchInstruments(ctx, readmodel.InstrumentQuery{Scopes: []string{seed.scope}, Cursor: cursor, Limit: 2})
		if err != nil {
			t.Fatal(err)
		}
		if page.Total != len(seed.sids) || len(page.Items) > 2 || pages > len(seed.sids) {
			t.Fatalf("page %d: %+v", pages, page)
		}
		for _, it := range page.Items {
			walked = append(walked, it.Sid)
		}
		if cursor = page.Next; cursor == "" {
			break
		}
	}
	if len(walked) != len(seed.sids) {
		t.Fatalf("pagination walked %v, want %d instruments", walked, len(seed.sids))
	}
	stock := seed.sids["600519.SH"]
	for name, q := range map[string]readmodel.InstrumentQuery{
		"asset":   {Scopes: []string{seed.scope}, Assets: []string{"stock"}, Keyword: "6005"},
		"kind":    {Scopes: []string{seed.scope}, Kinds: []string{orm.KindSpot}, Assets: []string{"stock"}, Keyword: "519"},
		"keyword": {Scopes: []string{seed.scope}, Keyword: "rAw"},
	} {
		page, err := r.SearchInstruments(ctx, q)
		if err != nil || page.Total == 0 || !slices.ContainsFunc(page.Items, func(i readmodel.Instrument) bool { return i.Sid == stock }) {
			t.Fatalf("%s search: %+v err=%v, want sid %d", name, page, err, stock)
		}
	}
	market, err := readmodel.NewMarketFilter("rm", &config.MarketConfig{Venue: seed.scope, Asset: []string{"stock"}})
	if err != nil {
		t.Fatal(err)
	}
	byMarket, err := r.SearchInstruments(ctx, readmodel.InstrumentQuery{Market: market})
	if err != nil || byMarket.Total == 0 {
		t.Fatalf("market search: %+v err=%v", byMarket, err)
	}
	for _, it := range byMarket.Items {
		if it.Scope != seed.scope || it.Asset != "stock" {
			t.Fatalf("market filter leaked %+v", it)
		}
	}
	detail, err := r.GetInstrument(ctx, stock)
	if err != nil || detail == nil || detail.Symbol != "600519.SH" || detail.CalendarID != seed.calendarID || len(detail.Aliases) != 1 {
		t.Fatalf("detail = %+v err=%v", detail, err)
	}
	if missing, err := r.GetInstrument(ctx, 2_000_000_000); err != nil || missing != nil {
		t.Fatalf("unknown sid = %+v err=%v", missing, err)
	}
	if _, err := r.SearchInstruments(ctx, readmodel.InstrumentQuery{Cursor: "bogus"}); err == nil || !strings.Contains(err.Error(), "invalid cursor") {
		t.Fatalf("bogus cursor error = %v", err)
	}
	scopes, err := r.ListScopes(ctx)
	if err != nil || !slices.ContainsFunc(scopes, func(s readmodel.ScopeSummary) bool { return s.Scope == seed.scope && s.Instruments == len(seed.sids) }) {
		t.Fatalf("scopes = %+v err=%v", scopes, err)
	}
}

func checkCoverage(ctx context.Context, t *testing.T, r *readmodel.Reader, seed *seeded) {
	t.Helper()
	stock := seed.sids["600519.SH"]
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

func checkCalendar(ctx context.Context, t *testing.T, r *readmodel.Reader, seed *seeded) {
	t.Helper()
	eventually(t, "calendar", func() error {
		info, err := r.GetCalendar(ctx, seed.calendarID)
		if err != nil || info == nil {
			return fmt.Errorf("calendar = %+v err=%v", info, err)
		}
		if info.TZ != "Asia/Shanghai" || info.FromDay != 20260105 || info.ToDay != 20260109 {
			return fmt.Errorf("coverage = %+v", info)
		}
		return nil
	})
	list, err := r.ListCalendars(ctx)
	if err != nil || !slices.ContainsFunc(list, func(c readmodel.CalendarInfo) bool { return c.ID == seed.calendarID }) {
		t.Fatalf("calendars = %+v err=%v", list, err)
	}
	days, err := r.CalendarDays(ctx, seed.calendarID, 20260105, 20260109)
	if err != nil || len(days) != 3 {
		t.Fatalf("days = %+v err=%v", days, err)
	}
	if days[0].Date != 20260105 || days[2].Date != 20260108 || len(days[0].Sessions) != 1 ||
		days[0].Sessions[0].Kind != calendar.KindRegular || days[0].Sessions[0].EndMs-days[0].Sessions[0].StartMs != 3_600_000 {
		t.Fatalf("day payload = %+v", days)
	}
	if info, err := r.GetCalendar(ctx, "nope"+seed.calendarID); err != nil || info != nil {
		t.Fatalf("unknown calendar = %+v err=%v", info, err)
	}
}

func checkSIDs(ctx context.Context, t *testing.T, r *readmodel.Reader, seed *seeded) {
	t.Helper()
	mapping, err := r.ExportSIDs(ctx, seed.scope)
	if err != nil || mapping.Count != len(seed.sids) || mapping.Source != readmodel.SIDSourceInstrument {
		t.Fatalf("export = %+v err=%v", mapping, err)
	}
	for _, e := range mapping.Items {
		if e.Scope != seed.scope || seed.sids[e.Symbol] != e.Sid {
			t.Fatalf("entry %+v, want sid %d", e, seed.sids[e.Symbol])
		}
	}
	res, err := r.VerifySIDs(ctx, mapping.Items)
	if err != nil || !res.OK || res.Matched != len(seed.sids) || res.Extra != 0 {
		t.Fatalf("verify own export = %+v err=%v", res, err)
	}
	changed := slices.Clone(mapping.Items)
	changed[0].Sid += 1_000_000
	changed = append(changed, readmodel.SIDEntry{Scope: seed.scope, Symbol: "NOPE", Sid: changed[1].Sid})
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
