package fin

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
)

// Fundamentals are stored as four wide, append-only event series, one per statement:
//
//	fin_income, fin_balance, fin_cashflow, fin_valuation
//
// A row is one published version of one fiscal period of one instrument:
//
//		sid, ts (= publication time), end_ms (= ts + 1), period_end, period, currency, <standard fields>, extra
//
//	  - ts is when the figures became public (banexg FinReport.PubTime). Nothing is visible before it, so "what was
//	    known at T" is every row with ts <= T, and the current figures of a fiscal period are its row with the
//	    greatest ts <= T. A revision or restatement is a NEW row with a later ts; stored rows are never rewritten.
//	  - period_end is the fiscal period end (unix ms); period is annual, quarter, ttm or daily (valuation snapshots).
//	  - The standard fields are the banexg fin_dict names (FinStdFields), in the dictionary's units and signs.
//	  - extra holds every other figure the source published, keyed by the source's field name in the source's unit,
//	    as one JSON object. They are not columns: a vendor statement has 100-200 sparse line items whose names and
//	    units differ per vendor, a QuestDB WAL table applies every ADD COLUMN as a serialized structural
//	    transaction and keeps one file per column and partition, and a TimescaleDB hypertable would need the ALTER
//	    on every chunk (and has a hard column limit). Readers flatten extra into the row's values, so a long-tail
//	    field is read exactly like a column (FinRow.Items, DataSeries.Values); batch reads extract it in SQL.
//
// The logical key is (sid, ts, period_end, period): QuestDB DEDUP UPSERT KEYS, TimescaleDB primary key. A company
// can publish several periods at the same instant (the annual report and the first quarter), and a restatement
// of an old period shares its period_end with the original, so neither (sid, ts) nor (sid, period_end) is a key.
const (
	FinIncome    = banexg.FinIncome
	FinBalance   = banexg.FinBalance
	FinCashflow  = banexg.FinCashflow
	FinValuation = banexg.FinValuation

	FinPeriodAnnual  = "annual"
	FinPeriodQuarter = "quarter"
	FinPeriodTTM     = "ttm"
	FinPeriodDaily   = "daily"
	// FinPeriodReport selects the fiscal reports as published: annual and quarter rows together, one per period
	// end (the quarter row wins when a source publishes both for the same period end). It is a read view, never
	// a stored value.
	FinPeriodReport = "report"

	SeriesSourceFinIncome    = "fin_income"
	SeriesSourceFinBalance   = "fin_balance"
	SeriesSourceFinCashflow  = "fin_cashflow"
	SeriesSourceFinValuation = "fin_valuation"

	// FinTimeFrame is the timeframe of the fundamentals series: irregular events.
	FinTimeFrame = "event"

	// Columns every fundamentals table has besides sid/ts/end_ms.
	FinColPeriodEnd = "period_end"
	FinColPeriod    = "period"
	FinColCurrency  = "currency"
	FinColExtra     = "extra"
	// FinColPubMS is the key under which readers expose the publication time in Values (it is the ts column).
	FinColPubMS = "pub_ms"
)

var finStatements = []string{FinIncome, FinBalance, FinCashflow, FinValuation}

var finStdFields = map[string][]string{
	FinIncome: {
		banexg.FinRevenue, banexg.FinCostOfRevenue, banexg.FinGrossProfit, banexg.FinOperatingExp, banexg.FinRDExpense,
		banexg.FinSGAExpense, banexg.FinOperatingIncome, banexg.FinInterestExpense, banexg.FinPretaxIncome,
		banexg.FinIncomeTax, banexg.FinNetIncomeTotal, banexg.FinNetIncome, banexg.FinEBIT, banexg.FinEBITDA,
		banexg.FinEPSBasic, banexg.FinEPSDiluted,
	},
	FinBalance: {
		banexg.FinTotalAssets, banexg.FinCurrentAssets, banexg.FinCash, banexg.FinReceivables, banexg.FinInventory,
		banexg.FinFixedAssets, banexg.FinGoodwill, banexg.FinIntangibles, banexg.FinTotalLiabilities,
		banexg.FinCurrentLiab, banexg.FinPayables, banexg.FinShortDebt, banexg.FinLongDebt, banexg.FinTotalEquity,
		banexg.FinEquity, banexg.FinMinorityInterest, banexg.FinRetainedEarnings,
	},
	FinCashflow: {
		banexg.FinCashFromOps, banexg.FinCashFromInvesting, banexg.FinCashFromFinancing, banexg.FinCapex,
		banexg.FinDividendsPaid, banexg.FinDepreciation, banexg.FinFreeCashFlow, banexg.FinNetChangeInCash,
	},
	FinValuation: {
		banexg.FinMarketCap, banexg.FinFloatMarketCap, banexg.FinSharesTotal, banexg.FinSharesFloat, banexg.FinPE,
		banexg.FinPETTM, banexg.FinPEForward, banexg.FinPB, banexg.FinPS, banexg.FinPSTTM, banexg.FinDividendYield,
		banexg.FinTurnoverRate, banexg.FinEnterpriseVal, banexg.FinEVToEBITDA, banexg.FinROE, banexg.FinROA,
	},
}

var finStdFieldSets = func() map[string]map[string]int {
	out := make(map[string]map[string]int, len(finStdFields))
	for statement, fields := range finStdFields {
		set := make(map[string]int, len(fields))
		for i, name := range fields {
			set[name] = i
		}
		out[statement] = set
	}
	return out
}()

// finReserved are the names a figure can never use: they are the fixed columns and reader keys.
var finReserved = map[string]bool{
	"sid": true, "ts": true, "end_ms": true, FinColPeriodEnd: true, FinColPeriod: true, FinColCurrency: true,
	FinColExtra: true, FinColPubMS: true,
}

// FinStatements lists the statements that have a fundamentals table.
func FinStatements() []string { return slices.Clone(finStatements) }

// IsFinStatement reports whether statement names a fundamentals table.
func IsFinStatement(statement string) bool { return finStdFields[statement] != nil }

// FinStdFields lists the standard (column) fields of a statement, in column order.
func FinStdFields(statement string) []string { return slices.Clone(finStdFields[statement]) }

// IsFinStdField reports whether field is a standard column of the statement.
func IsFinStdField(statement, field string) bool {
	_, ok := finStdFieldSets[statement][field]
	return ok
}

// FinTable is the table (and series source) name of a statement, "" for an unknown statement.
func FinTable(statement string) string {
	if !IsFinStatement(statement) {
		return ""
	}
	return "fin_" + statement
}

// FinStatementOfTable is the inverse of FinTable.
func FinStatementOfTable(table string) (string, bool) {
	statement, ok := strings.CutPrefix(table, "fin_")
	if !ok || !IsFinStatement(statement) {
		return "", false
	}
	return statement, true
}

// FinPeriods lists the stored period kinds of a statement: flow statements have annual, quarter and derived ttm
// rows, the balance sheet is point-in-time (no ttm), valuation snapshots are daily.
func FinPeriods(statement string) []string {
	switch statement {
	case FinIncome, FinCashflow:
		return []string{FinPeriodQuarter, FinPeriodAnnual, FinPeriodTTM}
	case FinBalance:
		return []string{FinPeriodQuarter, FinPeriodAnnual}
	case FinValuation:
		return []string{FinPeriodDaily}
	}
	return nil
}

// FinDefaultPeriod is the read view used when none is named: the latest published fiscal report for statements,
// the daily snapshot for valuation.
func FinDefaultPeriod(statement string) string {
	if statement == FinValuation {
		return FinPeriodDaily
	}
	return FinPeriodReport
}

// finViewPeriods resolves a read view to the stored period kinds it covers.
func finViewPeriods(statement, period string) ([]string, error) {
	if !IsFinStatement(statement) {
		return nil, fmt.Errorf("unknown fundamentals statement %q", statement)
	}
	if period == "" {
		period = FinDefaultPeriod(statement)
	}
	if period == FinPeriodReport {
		if statement == FinValuation {
			return nil, fmt.Errorf("valuation snapshots have no fiscal reports, use period %q", FinPeriodDaily)
		}
		return []string{FinPeriodQuarter, FinPeriodAnnual}, nil
	}
	if !slices.Contains(FinPeriods(statement), period) {
		return nil, fmt.Errorf("statement %q has no %q rows, use one of %v or %q", statement, period, FinPeriods(statement), FinPeriodReport)
	}
	return []string{period}, nil
}

// FinSource is the subscription source of a statement view: the table name, with ".<period>" appended for a view
// other than the default one ("fin_income" = latest published report, "fin_income.ttm" = latest TTM).
func FinSource(statement, period string) string {
	table := FinTable(statement)
	if table == "" || period == "" || period == FinDefaultPeriod(statement) {
		return table
	}
	return table + "." + period
}

// ParseFinSource splits a subscription source built by FinSource. period is never empty on success.
func ParseFinSource(source string) (statement, period string, ok bool) {
	table, period, _ := strings.Cut(source, ".")
	statement, ok = FinStatementOfTable(table)
	if !ok {
		return "", "", false
	}
	if period == "" {
		period = FinDefaultPeriod(statement)
	}
	if _, err := finViewPeriods(statement, period); err != nil {
		return "", "", false
	}
	return statement, period, true
}

// IsFinSource reports whether a subscription source names a fundamentals view.
func IsFinSource(source string) bool {
	if !strings.HasPrefix(source, "fin_") {
		return false
	}
	_, _, ok := ParseFinSource(source)
	return ok
}

// FinSeriesInfo describes a fundamentals table in the series vocabulary (source name, event timeframe, columns
// and their types): schema tools and diagnostics list it like any other series. Rows are written by
// SaveFinReports and read by the fundamentals readers (ReadFinSeries, LoadFinTimelines, FinAsOf), not by the
// generic SeriesStore, whose key is (sid, ts): here several rows of an instrument can share a publication time.
func FinSeriesInfo(statement string) *orm.SeriesInfo {
	std := finStdFields[statement]
	if std == nil {
		return nil
	}
	fields := make([]orm.SeriesField, 0, len(std)+4)
	fields = append(fields,
		orm.SeriesField{Name: FinColPeriodEnd, Type: "int"},
		orm.SeriesField{Name: FinColPeriod, Type: "string"},
		orm.SeriesField{Name: FinColCurrency, Type: "string"},
	)
	for _, name := range std {
		fields = append(fields, orm.SeriesField{Name: name, Type: "float"})
	}
	fields = append(fields, orm.SeriesField{Name: FinColExtra, Type: "json"})
	info := orm.NewSeriesInfo(FinTable(statement), FinTimeFrame, fields)
	info.Binding.Table = FinTable(statement)
	return info
}

// questFinTableDDL is the QuestDB table of a statement. period and currency are symbols (a handful of values);
// extra is VARCHAR so json_extract can read it. Statements hold a few rows per instrument and year and valuation
// one per instrument and day, so yearly partitions stay in the low millions of rows.
func questFinTableDDL(statement string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s (sid INT, ts TIMESTAMP, end_ms LONG, period_end LONG, period SYMBOL, currency SYMBOL",
		FinTable(statement))
	for _, name := range finStdFields[statement] {
		fmt.Fprintf(&b, ", %s DOUBLE", storage.QuoteIdent(name))
	}
	b.WriteString(", extra VARCHAR) timestamp(ts) PARTITION BY YEAR WAL DEDUP UPSERT KEYS(ts, sid, period_end, period)")
	return b.String()
}

// pgFinTableDDL is the PostgreSQL table of a statement. The primary key leads with (sid, ts): it is both the
// revision key and the index of every as-of read ("latest rows of a sid with ts <= T").
func pgFinTableDDL(statement string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s (sid INT NOT NULL, ts BIGINT NOT NULL, end_ms BIGINT NOT NULL, period_end BIGINT NOT NULL, period TEXT NOT NULL, currency TEXT NOT NULL DEFAULT ''",
		FinTable(statement))
	for _, name := range finStdFields[statement] {
		fmt.Fprintf(&b, ", %s DOUBLE PRECISION", storage.QuoteIdent(name))
	}
	fmt.Fprintf(&b, ", extra JSONB, CONSTRAINT %s_pkey PRIMARY KEY (sid, ts, period_end, period))", FinTable(statement))
	return b.String()
}

// finPgChunkMS is the hypertable chunk interval of a statement: valuation is dense (a row per instrument and
// day), statements are sparse.
func finPgChunkMS(statement string) int64 {
	const dayMS = int64(86400000)
	if statement == FinValuation {
		return 365 * dayMS
	}
	return 5 * 365 * dayMS
}

func ensureQuestFinTables(ctx context.Context, db storage.QuestExecer) error {
	for _, statement := range finStatements {
		if _, err := db.Exec(ctx, questFinTableDDL(statement)); err != nil {
			return fmt.Errorf("create %s: %w", FinTable(statement), err)
		}
	}
	return nil
}

func ensurePgFinTables(ctx context.Context, db storage.PgSchemaDB) error {
	timescale, err := storage.PgTimescaleInstalled(ctx, db)
	if err != nil {
		return err
	}
	for _, statement := range finStatements {
		table := FinTable(statement)
		if _, err := db.Exec(ctx, pgFinTableDDL(statement)); err != nil {
			return fmt.Errorf("create %s: %w", table, err)
		}
		// "latest version of each period of a sid" and "everything published in a time window" (panel
		// invalidation, incremental loads) both need an index that does not lead with ts.
		if _, err := db.Exec(ctx, fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s_ts_idx ON %s (ts)", table, table)); err != nil {
			return fmt.Errorf("index %s: %w", table, err)
		}
		if !timescale {
			continue
		}
		if _, err := db.Exec(ctx, fmt.Sprintf(
			"SELECT create_hypertable('%s', by_range('ts', %d::bigint), if_not_exists => TRUE, migrate_data => TRUE)",
			table, finPgChunkMS(statement))); err != nil {
			return fmt.Errorf("hypertable %s: %w", table, err)
		}
	}
	return nil
}

// SchemaStep is the schema step of the fundamentals tables; the composition root passes it to EnsureSchema.
func SchemaStep() storage.RefSchemaStep {
	return storage.RefSchemaStep{Name: "fundamentals", Quest: ensureQuestFinTables, Pg: ensurePgFinTables}
}
