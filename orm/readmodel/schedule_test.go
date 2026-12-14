package readmodel_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/exg/calendarsync"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestParseSchedule(t *testing.T) {
	tpl := calendarsync.CalendarTemplateJSON("Asia/Shanghai", []calendar.Template{
		{Kind: calendar.KindRegular, Start: 780, End: 900}, {Kind: calendar.KindRegular, Start: 570, End: 690},
		{Kind: calendar.KindNight, Days: 0b0111110, Start: 1260, End: 1590}, {Kind: calendar.KindOpenAuc, Start: 555, End: 570},
	})
	sc, err := readmodel.ParseSchedule(tpl)
	if err != nil || sc == nil {
		t.Fatalf("schedule = %+v err=%v", sc, err)
	}
	if sc.TZ != "Asia/Shanghai" || len(sc.Sessions) != 3 {
		t.Fatalf("schedule = %+v", sc)
	}
	mon5 := []int{1, 2, 3, 4, 5}
	night := sc.Sessions[2]
	if night.Kind != "night" || night.Start != "21:00" || night.End != "02:30" || !night.NextDay || night.EndMin != 1590 || !reflect.DeepEqual(night.Weekdays, mon5) {
		t.Errorf("night = %+v", night)
	}
	if s := sc.Sessions[1]; s.Start != "09:30" || s.End != "11:30" || s.NextDay || !reflect.DeepEqual(s.Weekdays, mon5) {
		t.Errorf("zero mask must expand to Monday-Friday: %+v", s)
	}
	if len(sc.Breaks) != 1 || sc.Breaks[0].Kind != "break" || sc.Breaks[0].Start != "11:30" || sc.Breaks[0].End != "13:00" {
		t.Errorf("breaks = %+v", sc.Breaks)
	}
	// Sunday-only mask (bit 0) and Saturday (bit 6).
	sc, _ = readmodel.ParseSchedule(`{"tz":"UTC","sessions":[{"kind":"regular","days":65,"start":60,"end":120}]}`)
	if !reflect.DeepEqual(sc.Sessions[0].Weekdays, []int{0, 6}) || len(sc.Breaks) != 0 || sc.Breaks == nil {
		t.Errorf("mask 65: %+v", sc)
	}
	if sc, err := readmodel.ParseSchedule(""); sc != nil || err != nil {
		t.Errorf("empty template = %+v err=%v", sc, err)
	}
	if _, err := readmodel.ParseSchedule("{"); err == nil {
		t.Errorf("bad json accepted")
	}
}

func TestProfileOf(t *testing.T) {
	v, err := readmodel.ProfileOf("cn_stock")
	if err != nil || v == nil || v.Timezone != "Asia/Shanghai" || v.Description == "" || v.Sessions[0].Kind != "default" {
		t.Fatalf("view = %+v err=%v", v, err)
	}
	raw, _ := json.Marshal(v)
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	for _, k := range []string{"name", "description", "timezone", "sessions"} {
		if _, ok := m[k]; !ok {
			t.Errorf("field %s missing in %s", k, raw)
		}
	}
	if v, err := readmodel.ProfileOf("no_such_profile"); v != nil || err != nil {
		t.Errorf("unknown profile = %+v err=%v", v, err)
	}
}

func TestRealDBQuestTemplateCalendar(t *testing.T) {
	realDBTemplateCalendar(t, ormtest.RealDBQuestEnv, "questdb")
}

func TestRealDBTimescaleTemplateCalendar(t *testing.T) {
	realDBTemplateCalendar(t, ormtest.RealDBPgEnv, "timescale")
}

func realDBTemplateCalendar(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	id := readmodeltest.SeedTemplateCalendar(ctx, t, st)
	r, closeFn, err := readmodel.Connect(ctx, readmodel.ConnectOptions{URL: os.Getenv(env), DBType: dbType, DataDir: dataDir})
	if err != nil {
		t.Fatal(err)
	}
	defer closeFn()
	eventually(t, "template calendar", func() error {
		info, err := r.GetCalendar(ctx, id)
		if err != nil || info == nil {
			return fmt.Errorf("calendar = %+v err=%v", info, err)
		}
		sc := info.Schedule
		if sc == nil || sc.TZ != "Asia/Shanghai" || len(sc.Sessions) != 2 || len(sc.Breaks) != 1 || sc.Breaks[0].Start != "11:30" || sc.Breaks[0].End != "13:00" {
			return fmt.Errorf("schedule = %+v", sc)
		}
		days, err := r.CalendarDays(ctx, id, 20260105, 20260109)
		if err != nil || len(days) != 5 {
			return fmt.Errorf("days = %d err=%v", len(days), err)
		}
		if b := days[0].Breaks; len(b) != 1 || b[0].Kind != "break" || b[0].EndMs-b[0].StartMs != 90*60_000 {
			return fmt.Errorf("day breaks = %+v", b)
		}
		return nil
	})
}
