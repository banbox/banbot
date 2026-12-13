package ormtest

import "github.com/banbox/banbot/orm"

// barSchemaWant is the expected physical shape of every family table: the columns after (sid, ts|time) with
// their QuestDB type and PostgreSQL definition, and per stored timeframe the QuestDB partition unit, the
// TimescaleDB chunk interval and the compression delay in days.
var BarSchemaWant = map[string]struct {
	Quest []string
	Pg    []string
	Parts map[string][3]any
}{
	orm.BarFamilyCrypto: {
		Quest: []string{"open double", "high double", "low double", "close double", "volume double", "quote double", "buy_volume double", "trade_num long"},
		Pg: []string{`"open" float8 NOT NULL`, `"high" float8 NOT NULL`, `"low" float8 NOT NULL`, `"close" float8 NOT NULL`, `"volume" float8 NOT NULL`,
			`"quote" float8 NOT NULL DEFAULT 0`, `"buy_volume" float8 NOT NULL DEFAULT 0`, `"trade_num" int8 NOT NULL DEFAULT 0`},
		Parts: map[string][3]any{"1m": {"WEEK", 60, 60}, "5m": {"MONTH", 90, 60}, "15m": {"MONTH", 365, 90}, "1h": {"YEAR", 730, 180}, "1d": {"YEAR", 1095, 1095}},
	},
	orm.BarFamilyStock: {
		Quest: []string{"open double", "high double", "low double", "close double", "volume double", "amount double", "pre_close double", "limit_up double", "limit_down double"},
		Pg: []string{`"open" float8 NOT NULL`, `"high" float8 NOT NULL`, `"low" float8 NOT NULL`, `"close" float8 NOT NULL`, `"volume" float8 NOT NULL`,
			`"amount" float8`, `"pre_close" float8`, `"limit_up" float8`, `"limit_down" float8`},
		Parts: map[string][3]any{"1m": {"WEEK", 30, 60}, "5m": {"MONTH", 90, 60}, "15m": {"MONTH", 365, 90}, "1h": {"YEAR", 730, 180}, "1d": {"YEAR", 1095, 1095}},
	},
	orm.BarFamilyFuture: {
		Quest: []string{"open double", "high double", "low double", "close double", "volume double", "amount double", "oi double", "settle double", "pre_settle double"},
		Pg: []string{`"open" float8 NOT NULL`, `"high" float8 NOT NULL`, `"low" float8 NOT NULL`, `"close" float8 NOT NULL`, `"volume" float8 NOT NULL`,
			`"amount" float8`, `"oi" float8`, `"settle" float8`, `"pre_settle" float8`},
		Parts: map[string][3]any{"1m": {"MONTH", 90, 60}, "5m": {"MONTH", 365, 60}, "15m": {"YEAR", 730, 90}, "1h": {"YEAR", 1095, 180}, "1d": {"YEAR", 3650, 1095}},
	},
	orm.BarFamilyBond: {
		Quest: []string{"open double", "high double", "low double", "close double", "volume double", "amount double", "pre_close double", "limit_up double", "limit_down double", "yield double", "accrued double"},
		Pg: []string{`"open" float8 NOT NULL`, `"high" float8 NOT NULL`, `"low" float8 NOT NULL`, `"close" float8 NOT NULL`, `"volume" float8 NOT NULL`,
			`"amount" float8`, `"pre_close" float8`, `"limit_up" float8`, `"limit_down" float8`, `"yield" float8`, `"accrued" float8`},
		Parts: map[string][3]any{"1m": {"MONTH", 90, 60}, "5m": {"YEAR", 365, 60}, "15m": {"YEAR", 730, 90}, "1h": {"YEAR", 1095, 180}, "1d": {"YEAR", 3650, 1095}},
	},
	orm.BarFamilyFX: {
		Quest: []string{"open double", "high double", "low double", "close double", "volume double"},
		Pg:    []string{`"open" float8 NOT NULL`, `"high" float8 NOT NULL`, `"low" float8 NOT NULL`, `"close" float8 NOT NULL`, `"volume" float8 NOT NULL`},
		Parts: map[string][3]any{"1m": {"MONTH", 90, 60}, "5m": {"YEAR", 365, 60}, "15m": {"YEAR", 730, 90}, "1h": {"YEAR", 1095, 180}, "1d": {"YEAR", 3650, 1095}},
	},
}
