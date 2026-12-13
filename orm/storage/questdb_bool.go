package storage

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// questBoolCodec spells bound booleans "true"/"false" in the text format. pgx writes PostgreSQL's "t"/"f",
// and QuestDB reads a text parameter "t" as false without an error: in the exec mode its pool runs in, every
// bound Go true was stored as false. Decoding and the binary format are those of pgtype.BoolCodec.
type questBoolCodec struct {
	pgtype.BoolCodec
}

func (c questBoolCodec) PlanEncode(m *pgtype.Map, oid uint32, format int16, value any) pgtype.EncodePlan {
	plan := c.BoolCodec.PlanEncode(m, oid, format, value)
	if plan == nil || format != pgtype.TextFormatCode {
		return plan
	}
	return questBoolTextPlan{plan}
}

type questBoolTextPlan struct {
	inner pgtype.EncodePlan
}

func (p questBoolTextPlan) Encode(value any, buf []byte) ([]byte, error) {
	out, err := p.inner.Encode(value, nil)
	if err != nil || out == nil { // nil = SQL NULL
		return nil, err
	}
	if len(out) == 1 && out[0] == 't' {
		return append(buf, "true"...), nil
	}
	return append(buf, "false"...), nil
}

// registerQuestBoolCodec installs questBoolCodec on a new QuestDB connection.
func registerQuestBoolCodec(_ context.Context, conn *pgx.Conn) error {
	useQuestBoolCodec(conn.TypeMap())
	return nil
}

func useQuestBoolCodec(m *pgtype.Map) {
	m.RegisterType(&pgtype.Type{Name: "bool", OID: pgtype.BoolOID, Codec: questBoolCodec{}})
	// The exec mode sends no parameter OIDs, so the type is found from the Go value. Without these the lookup
	// falls through to pgx's shared default map and its own bool codec.
	m.RegisterDefaultPgType(false, "bool")
	m.RegisterDefaultPgType(pgtype.Bool{}, "bool")
}

// UseQuestBoolCodec installs the QuestDB boolean spelling on a direct connection opened outside the pool (the
// read-only readers). Without it a bound true reaches QuestDB as false.
func UseQuestBoolCodec(conn *pgx.Conn) { useQuestBoolCodec(conn.TypeMap()) }
