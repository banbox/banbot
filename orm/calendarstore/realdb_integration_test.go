package calendarstore

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/exg/calendarsync"

	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestRealDBQuestSchema(t *testing.T) {
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	ctx := context.Background()
	tables := storagetest.RealDBQuestTables(t, storage)
	for _, name := range []string{ormStorage.InstrumentTableQ, "symbol_alias_q", calendarDayTableQuest, calendarCovTableQuest} {
		state, ok := tables[name]
		if !ok || !state[0] || !state[1] {
			t.Fatalf("%s: exists=%v wal/dedup=%v, want a WAL table with DEDUP UPSERT KEYS", name, ok, state)
		}
	}
	if _, ok := tables["calendars_q"]; ok {
		t.Fatal("calendars_q survived migration version 7")
	}
	// the migrations ran on the server, not only in a fake
	var version *int64
	want := ormtest.RealDBLatestVersion(ormStorage.DdlQdbMigrations)
	deadline := time.Now().Add(storage.Visibility().Read().Timeout)
	for {
		if err := storage.Pool().QueryRow(ctx, `SELECT max(version) FROM schema_migrations`).Scan(&version); err != nil {
			t.Fatal(err)
		}
		if (version != nil && *version >= want) || time.Now().After(deadline) {
			break
		}
		time.Sleep(storage.Visibility().Read().Interval)
	}
	if version == nil || *version != want {
		t.Fatalf("schema_migrations version = %v, want %d", version, want)
	}
	// a second start finds nothing to do and leaves the schema alone
	if err := storage.RunQdbMigrations(ctx); err != nil {
		t.Fatalf("second migration run: %v", err)
	}
	var count int64
	if err := storage.Pool().QueryRow(ctx, `SELECT count() FROM schema_migrations WHERE version = $1`, want).Scan(&count); err != nil || count != 1 {
		t.Fatalf("version %d recorded %d times (err=%v), want once", want, count, err)
	}
}

func TestRealDBQuestCalendarRoundTrip(t *testing.T) {
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBCalendarRoundTrip(t, storage)
}

func TestRealDBTimescaleCalendarRoundTrip(t *testing.T) {
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescale")
	realDBCalendarRoundTrip(t, storage)
}

func realDBCalendarRoundTrip(t *testing.T, storage *ormStorage.Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	store := NewCalendarStore(storage)
	id := "RDB" + strings.ToUpper(ormtest.RealDBRunID())
	if cov, err := store.GetCalendarCoverage(ctx, id); err != nil || cov != nil {
		t.Fatalf("coverage of an unknown calendar = %+v err=%v", cov, err)
	}
	first := ormtest.CalendarTestUpdate(20240101, 20240105, 20240102, 20240103, 20240104, 20240105)
	first.ID = id
	cov, err := store.SaveCalendar(ctx, first)
	if err != nil {
		t.Fatalf("SaveCalendar: %v", err)
	}
	if cov.ID != id || cov.From != 20240101 || cov.To != 20240105 || cov.TZ != first.TZ || cov.UpdatedMS == 0 {
		t.Fatalf("coverage = %+v", cov)
	}
	again, err := store.SaveCalendar(ctx, first)
	if err != nil || again.UpdatedMS != cov.UpdatedMS {
		t.Fatalf("repeated save rewrote the calendar: %+v then %+v err=%v", cov, again, err)
	}
	days, err := store.GetCalendarDays(ctx, id, 20240101, 20240131)
	if err != nil || len(days) != 4 {
		t.Fatalf("days = %+v err=%v", days, err)
	}
	for i, day := range days {
		if want := first.Days[i]; !reflect.DeepEqual(day, want) {
			t.Fatalf("day %d changed in the database\n got  %+v\n want %+v", i, day, want)
		}
	}
	// a correction removes a day and extends the range
	fixed := ormtest.CalendarTestUpdate(20240101, 20240107, 20240102, 20240104, 20240105)
	fixed.ID = id
	if _, err := store.SaveCalendar(ctx, fixed); err != nil {
		t.Fatalf("SaveCalendar (correction): %v", err)
	}
	cal, loaded, err := store.LoadCalendar(ctx, id)
	if err != nil || cal == nil || loaded.From != 20240101 || loaded.To != 20240107 {
		t.Fatalf("loaded = %+v err=%v", loaded, err)
	}
	if _, ok := cal.Day(20240103); ok {
		t.Fatal("removed day is still read")
	}
	if got := cal.Days(20240101, 20240107); len(got) != 3 {
		t.Fatalf("days after the correction = %+v", got)
	}
	list, err := store.ListCalendarCoverage(ctx)
	if err != nil || !slices.ContainsFunc(list, func(c *calendarsync.CalendarCoverage) bool { return c.ID == id && c.To == 20240107 }) {
		t.Fatalf("list misses %s: err=%v", id, err)
	}
}
