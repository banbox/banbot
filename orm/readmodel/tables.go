package readmodel

import (
	"slices"
	"strings"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/fin"
)

// Column is one logical column of a stored table.
type Column struct {
	Name string `json:"name"`
	// Type is the logical type: int, long, double, bool, string, symbol (low-cardinality text) or json.
	Type string `json:"type"`
	// Key marks the columns of the logical row key.
	Key bool `json:"key,omitempty"`
}

// Table is the contract of one stored dataset: where it lives on each backend and the columns a reader can rely
// on. The physical tables may carry more columns (QuestDB version columns, indexes) which are not part of the
// contract.
type Table struct {
	Name        string   `json:"name"` // logical name, stable
	Description string   `json:"description"`
	Timescale   string   `json:"timescale"` // table on TimescaleDB
	QuestDB     string   `json:"questdb"`   // table on QuestDB
	Columns     []Column `json:"columns"`
	// Versioned tells that QuestDB keeps every version of a key as a row: read the newest version per key and skip
	// rows with is_deleted = true. TimescaleDB holds one row per key.
	Versioned bool `json:"versioned"`
	// Notes states how a reader must interpret the table (units, time columns, key semantics).
	Notes string `json:"notes"`
}

// Table names of the read-model contract.
const (
	TableInstrument     = "instrument"
	TableAlias          = "symbol_alias"
	TableInstrumentName = "instrument_name"
	TableSRanges        = "sranges"
	TableCalendarDay    = "calendar_day"
	TableCalendarCov    = "calendar_coverage"
	TableMembership     = "membership"
	TableMembershipSync = "membership_sync"
	TableFXRate         = "fx_rate"
)

func cols(spec ...string) []Column {
	out := make([]Column, 0, len(spec))
	for _, item := range spec {
		name, typ, _ := strings.Cut(item, ":")
		key := strings.HasSuffix(typ, "*")
		out = append(out, Column{Name: name, Type: strings.TrimSuffix(typ, "*"), Key: key})
	}
	return out
}

// Tables returns the stable table contract: instruments, aliases and display names, coverage, calendars, the four fundamentals
// statements, group memberships and FX rates. The result is a fresh copy.
func Tables() []Table {
	out := []Table{
		{Name: TableInstrument, Timescale: "instrument", QuestDB: "instrument_q", Versioned: true,
			Description: "Current version of every instrument; identity is (scope, symbol), sid is the stable key.",
			Columns: cols("sid:int*", "symbol:symbol", "scope:symbol", "asset:symbol", "kind:symbol", "inverse:bool",
				"product:symbol", "base:symbol", "quote:symbol", "settle:symbol", "multiplier:double", "tick:double",
				"tick_ladder:json", "lot:double", "min_qty:double", "fractional:bool", "margin_rate:double",
				"max_leverage:double", "maker:double", "taker:double", "list_ms:long", "delist_ms:long", "expiry:long",
				"strike:double", "opt_type:symbol", "underlying_sid:int", "calendar_id:symbol", "tz:symbol",
				"status:symbol", "rule_overrides:json", "combined:bool", "agg_rules:json", "rules:json", "fees:json",
				"margin:json"),
			Notes: "Times ending in _ms and expiry are UTC milliseconds. A version column ts exists on both backends " +
				"(UTC microseconds on TimescaleDB, TIMESTAMP on QuestDB) and is not part of the contract."},
		{Name: TableAlias, Timescale: "symbol_alias", QuestDB: "symbol_alias_q", Versioned: true,
			Description: "Ids other sources use for an instrument.",
			Columns:     cols("source:symbol*", "raw_id:string*", "start_ms:long*", "sid:int", "end_ms:long"),
			Notes:       "end_ms 0 = open ended."},
		{Name: TableInstrumentName, Timescale: "instrument_name", QuestDB: "instrument_name_q", Versioned: true,
			Description: "Display names of instruments by language and source.",
			Columns:     cols("sid:int*", "lang:symbol*", "source:symbol*", "name:string", "updated_ms:long"),
			Notes: "lang is a language tag (zh, en, zh-HK, ko); source is the venue id that reported the name or user. " +
				"A user name wins over a venue name of the same language; a language never falls back to another. " +
				"The table is absent in a database that never ran a version that creates it: read that as no names."},
		{Name: TableSRanges, Timescale: "sranges", QuestDB: "sranges_q", Versioned: true,
			Description: "Coverage map: the spans of (sid, table, timeframe) that were fetched, with or without data.",
			Columns:     cols("sid:int*", "tbl:symbol*", "timeframe:symbol*", "start_ms:long*", "stop_ms:long", "has_data:bool"),
			Notes:       "Spans are [start_ms, stop_ms) in UTC milliseconds; tbl is the physical table the data lives in."},
		{Name: TableCalendarDay, Timescale: "calendar_day", QuestDB: "calendar_day_q", Versioned: true,
			Description: "Trading days of a calendar with their sessions.",
			Columns:     cols("calendar_id:symbol*", "trading_day:int*", "sessions:json", "half_day:bool"),
			Notes: "trading_day is YYYYMMDD in the calendar's zone; sessions is a JSON array of [kind,start_ms,end_ms]; " +
				"use the readmodel calendar queries for decoded sessions."},
		{Name: TableCalendarCov, Timescale: "calendar_cov", QuestDB: "calendar_cov_q", Versioned: true,
			Description: "Day range each calendar is complete for.",
			Columns:     cols("calendar_id:symbol*", "tz:symbol", "from_day:int", "to_day:int", "source:symbol", "template:json", "updated_ms:long"),
			Notes:       "A date inside from_day..to_day without a calendar_day row is a non-trading day."},
		{Name: TableMembership, Timescale: "membership", QuestDB: "membership_q", Versioned: true,
			Description: "Group memberships over time (index constituents, sectors, flags).",
			Columns:     cols("grp:symbol*", "sid:int*", "start_ms:long*", "end_ms:long", "weight:double"),
			Notes: "grp is \"<kind>:<id>\" (index:000300.SH, sector:..., flag:...); end_ms 0 = still a member; " +
				"start_ms 0 = member before the history of the source; weight 0 = unknown."},
		{Name: TableMembershipSync, Timescale: "membership_sync", QuestDB: "membership_sync_q", Versioned: true,
			Description: "How far each group's history was synchronised.",
			Columns:     cols("grp:symbol*", "source:symbol*", "through_ms:long", "snapshot_ms:long", "updated_ms:long")},
		{Name: TableFXRate, Timescale: "fx_rate_1d", QuestDB: "fx_rate_1d",
			Description: "Daily FX rates: one unit of base costs rate units of quote, keyed by the custom instrument BASE/QUOTE.",
			Columns:     cols("sid:int*", "ts:timestamp*", "end_ms:long", "rate:double"),
			Notes: "A rate is usable from end_ms on. Read it as the series fx_rate (timeframe 1d); ts is the start of the " +
				"day (UTC microseconds on TimescaleDB, TIMESTAMP on QuestDB)."},
	}
	for _, statement := range fin.FinStatements() {
		out = append(out, finTable(statement))
	}
	return out
}

func finTable(statement string) Table {
	columns := cols("sid:int*", "ts:timestamp*", "end_ms:long", "period_end:long*", "period:symbol*", "currency:symbol")
	for _, field := range fin.FinStdFields(statement) {
		columns = append(columns, Column{Name: field, Type: "double"})
	}
	columns = append(columns, Column{Name: fin.FinColExtra, Type: "json"})
	name := fin.FinTable(statement)
	return Table{
		Name: name, Timescale: name, QuestDB: name, Columns: columns,
		Description: "Published fundamentals of the " + statement + " statement, one append-only row per published version of a fiscal period.",
		Notes: "ts is the publication time (nothing is visible before it); a restatement is a new row with a later ts. " +
			"period_end is the fiscal period end in UTC ms; period is annual, quarter, ttm or daily. Standard fields are " +
			"in the banexg fin_dict units; every other published figure is a key of the extra JSON object.",
	}
}

// instrumentColumns are the columns of orm.InstrumentColumns without the version time, for drift tests.
func instrumentColumns() []string {
	var out []string
	for _, c := range strings.Split(orm.InstrumentColumns, ",") {
		if c = strings.TrimSpace(c); c != "ts" {
			out = append(out, c)
		}
	}
	return slices.Clone(out)
}
