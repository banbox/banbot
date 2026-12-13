package calendarstore

import (
	"testing"

	"github.com/banbox/banbot/orm/storage"
)

func TestQuestInsertSQLWritesBooleansAsLiterals(t *testing.T) {
	b := &storage.QuestBackend{}
	rows := [][]any{{"cal", int32(1), "[]", true}, {"cal", int32(2), "[1]", false}}
	sql, args := b.InsertSQL(CalendarDaySpec, rows, []bool{false, true})
	want := "INSERT INTO calendar_day_q (ts,calendar_id,trading_day,sessions,half_day,is_deleted) VALUES " +
		"($1,$2,$3,$4,true,false),($5,$6,$7,$8,false,true)"
	if sql != want {
		t.Fatalf("insert:\n%s", sql)
	}
	if len(args) != 8 || args[1] != "cal" || args[6] != int32(2) {
		t.Fatalf("args %v", args)
	}
}
