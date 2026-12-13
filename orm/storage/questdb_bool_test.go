package storage

import (
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

// A bound true must reach QuestDB as "true": it reads PostgreSQL's "t" as false (see questBoolCodec).
func TestQuestBoolCodecSpellsBoundBooleans(t *testing.T) {
	m := pgtype.NewMap()
	useQuestBoolCodec(m)
	yes := true
	var null *bool
	for _, tc := range []struct {
		value any
		want  string
		null  bool
	}{
		{true, "true", false}, {false, "false", false}, {&yes, "true", false},
		{pgtype.Bool{Bool: true, Valid: true}, "true", false}, {null, "", true}, {pgtype.Bool{}, "", true},
	} {
		// oid 0 is what the exec mode of the QuestDB pool passes: the type comes from the Go value
		got, err := m.Encode(0, pgtype.TextFormatCode, tc.value, []byte{})
		if err != nil || (got == nil) != tc.null || string(got) != tc.want {
			t.Fatalf("text encoding of %#v = %q (nil=%v) err=%v, want %q (nil=%v)", tc.value, got, got == nil, err, tc.want, tc.null)
		}
	}
	if got, err := m.Encode(pgtype.BoolOID, pgtype.BinaryFormatCode, true, nil); err != nil || len(got) != 1 || got[0] != 1 {
		t.Fatalf("binary encoding of true = %v err=%v", got, err)
	}
	var back bool
	if err := m.Scan(pgtype.BoolOID, pgtype.TextFormatCode, []byte("t"), &back); err != nil || !back {
		t.Fatalf("decoding t = %v err=%v", back, err)
	}
}
