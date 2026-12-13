package ormtest

import (
	"context"
	"strings"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
)

func barFamilyTestInstrument(sid int32, asset, kind string) *orm.Instrument {
	return &orm.Instrument{ID: sid, Scope: "T", Asset: asset, Kind: kind, Symbol: "S" + asset + kind, Base: "S", Quote: "Q"}
}

var BarFamilyTestIns = map[string]*orm.Instrument{
	orm.BarFamilyCrypto: barFamilyTestInstrument(11, banexg.AssetCrypto, orm.KindSpot),
	orm.BarFamilyStock:  barFamilyTestInstrument(12, banexg.AssetStock, orm.KindSpot),
	orm.BarFamilyFuture: barFamilyTestInstrument(13, banexg.AssetFuture, orm.KindFuture),
	orm.BarFamilyFX:     barFamilyTestInstrument(14, banexg.AssetForex, orm.KindSpot),
}

// barDelDB records which tables DelKLines reads on top of the in-memory QuestDB double.
type BarDelDB struct {
	*MemQuestBarDB
	Read []string
}

func (db *BarDelDB) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if strings.HasPrefix(sql, `SELECT "sid", count(*) FROM `) {
		db.Read = append(db.Read, unquoteIdent(strings.Fields(sql)[4]))
	}
	return db.MemQuestBarDB.Query(ctx, sql, args...)
}

func (db *BarDelDB) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	panic("unexpected CopyFrom")
}
