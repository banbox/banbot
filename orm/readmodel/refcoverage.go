package readmodel

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/orm/storage"
)

// FXTable is the table of the daily FX rate series (the same name on both backends).
const FXTable = "fx_rate_1d"

// FinStatementCoverage summarises one fundamentals statement table. The counts and extremes are aggregated by the
// database; a table that does not exist (a database that never created it) is an empty summary.
type FinStatementCoverage struct {
	Statement       string `json:"statement"` // income, balance, cashflow, valuation
	Table           string `json:"table"`
	Instruments     int64  `json:"instruments"` // instruments with at least one row
	Rows            int64  `json:"rows"`
	FirstPeriodEnd  int64  `json:"first_period_end_ms"` // earliest fiscal period end, UTC ms (0 when empty)
	LastPeriodEnd   int64  `json:"last_period_end_ms"`
	LastPublishedMs int64  `json:"last_published_ms"` // newest publication time, UTC ms
}

// InstrumentCoverage is the stored range of one instrument in a fundamentals or FX table.
type InstrumentCoverage struct {
	Sid     int32  `json:"sid"`
	Symbol  string `json:"symbol"` // for FX the pair BASE/QUOTE
	Rows    int64  `json:"rows"`
	FirstMs int64  `json:"first_ms"` // fundamentals: first fiscal period end; FX: first day start
	LastMs  int64  `json:"last_ms"`  // fundamentals: last fiscal period end; FX: last day start
	// LastPublishedMs is the newest publication time of a fundamentals row (0 for FX).
	LastPublishedMs int64 `json:"last_published_ms"`
}

// InstrumentCoveragePage is one page of per-instrument coverage, ordered by sid.
type InstrumentCoveragePage struct {
	Table string               `json:"table"`
	Total int64                `json:"total"` // instruments with rows
	Items []InstrumentCoverage `json:"items"`
	Next  string               `json:"next"`
}

// InstrumentCoverageQuery pages the per-instrument coverage; Limit defaults to DefaultLimit and is at most MaxLimit.
type InstrumentCoverageQuery struct {
	Statement string // fundamentals statement; ignored by FXCoverage
	Cursor    string
	Limit     int
}

// GroupCoverage is what is stored for one membership group (index constituents, sectors, flags).
type GroupCoverage struct {
	Group      string `json:"group"`
	Intervals  int64  `json:"intervals"` // stored membership intervals
	Current    int64  `json:"current"`   // intervals still open
	MinStartMs int64  `json:"min_start_ms"`
	MaxEndMs   int64  `json:"max_end_ms"`
	ThroughMs  int64  `json:"through_ms"`  // synchronised through, newest over all sources (0 = never)
	SnapshotMs int64  `json:"snapshot_ms"` // newest source snapshot
}

// GroupCoveragePage is one page of group coverage, ordered by group.
type GroupCoveragePage struct {
	Total int             `json:"total"`
	Items []GroupCoverage `json:"items"`
	Next  string          `json:"next"`
}

func (r *Reader) pageLimit(limit int) (int, error) {
	if limit == 0 {
		return DefaultLimit, nil
	}
	if limit < 0 || limit > MaxLimit {
		return 0, argError("limit must be between 1 and %d", MaxLimit)
	}
	return limit, nil
}

func (r *Reader) isMissingTable(err error) bool { return storage.KindOf(err) == orm.ErrSchema }

// FinCoverage summarises every fundamentals statement table: how many instruments and rows are stored and over
// which fiscal periods and publication times. One aggregate query per table.
func (r *Reader) FinCoverage(ctx context.Context) ([]FinStatementCoverage, error) {
	out := make([]FinStatementCoverage, 0, len(fin.FinStatements()))
	for _, statement := range fin.FinStatements() {
		table := fin.FinTable(statement)
		c := FinStatementCoverage{Statement: statement, Table: table}
		var first, last *int64
		err := r.q.DB.QueryRow(ctx, "SELECT count(*), min(period_end), max(period_end) FROM "+table).Scan(&c.Rows, &first, &last)
		if err != nil {
			if r.isMissingTable(err) {
				out = append(out, c)
				continue
			}
			return nil, fmt.Errorf("readmodel: %s coverage: %w", table, err)
		}
		c.FirstPeriodEnd, c.LastPeriodEnd = deref(first), deref(last)
		if c.Rows > 0 {
			dest, ms := r.q.Backend().TimeScan()
			if err := r.q.DB.QueryRow(ctx, "SELECT max(ts) FROM "+table).Scan(dest); err != nil {
				return nil, fmt.Errorf("readmodel: %s publication: %w", table, err)
			}
			c.LastPublishedMs = ms()
			if err := r.q.DB.QueryRow(ctx, "SELECT count(*) FROM (SELECT DISTINCT sid FROM "+table+")").Scan(&c.Instruments); err != nil {
				return nil, fmt.Errorf("readmodel: %s instruments: %w", table, err)
			}
		}
		out = append(out, c)
	}
	return out, nil
}

func deref(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}

// FinInstrumentCoverage lists, per instrument, the stored rows of one fundamentals statement with the range of
// fiscal periods and the newest publication, keyed by sid and paged. The grouping runs in the database.
func (r *Reader) FinInstrumentCoverage(ctx context.Context, q InstrumentCoverageQuery) (*InstrumentCoveragePage, error) {
	if !fin.IsFinStatement(q.Statement) {
		return nil, argError("unknown statement %q, want one of %s", q.Statement, strings.Join(fin.FinStatements(), ", "))
	}
	return r.instrumentCoverage(ctx, fin.FinTable(q.Statement), "period_end", true, q)
}

// FXCoverage lists, per currency pair (the custom instrument BASE/QUOTE), the stored daily rates and their range.
func (r *Reader) FXCoverage(ctx context.Context, q InstrumentCoverageQuery) (*InstrumentCoveragePage, error) {
	return r.instrumentCoverage(ctx, FXTable, "ts", false, q)
}

func (r *Reader) instrumentCoverage(ctx context.Context, table, rangeCol string, fund bool, q InstrumentCoverageQuery) (*InstrumentCoveragePage, error) {
	after, err := parseCursor(q.Cursor)
	if err != nil {
		return nil, err
	}
	limit, err := r.pageLimit(q.Limit)
	if err != nil {
		return nil, err
	}
	page := &InstrumentCoveragePage{Table: table, Items: []InstrumentCoverage{}}
	if err := r.q.DB.QueryRow(ctx, "SELECT count(*) FROM (SELECT DISTINCT sid FROM "+table+")").Scan(&page.Total); err != nil {
		if r.isMissingTable(err) {
			return page, nil
		}
		return nil, fmt.Errorf("readmodel: %s coverage: %w", table, err)
	}
	pubCol := "max(ts)"
	if !fund {
		pubCol = "min(ts)"
	}
	sqlText := fmt.Sprintf("SELECT sid, count(*), min(%s), max(%s), %s FROM %s WHERE sid > $1 GROUP BY sid ORDER BY sid LIMIT %d",
		rangeCol, rangeCol, pubCol, table, limit+1)
	rows, err := r.q.DB.Query(ctx, sqlText, after)
	if err != nil {
		return nil, fmt.Errorf("readmodel: %s coverage: %w", table, err)
	}
	be := r.q.Backend()
	for rows.Next() {
		var c InstrumentCoverage
		if fund {
			var first, last *int64
			pubDest, pubMs := be.TimeScan()
			if err = rows.Scan(&c.Sid, &c.Rows, &first, &last, pubDest); err != nil {
				break
			}
			c.FirstMs, c.LastMs, c.LastPublishedMs = deref(first), deref(last), pubMs()
		} else {
			firstDest, firstMs := be.TimeScan()
			lastDest, lastMs := be.TimeScan()
			unusedDest, _ := be.TimeScan()
			if err = rows.Scan(&c.Sid, &c.Rows, firstDest, lastDest, unusedDest); err != nil {
				break
			}
			c.FirstMs, c.LastMs = firstMs(), lastMs()
		}
		page.Items = append(page.Items, c)
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return nil, fmt.Errorf("readmodel: %s coverage: %w", table, err)
	}
	if len(page.Items) > limit {
		page.Items = page.Items[:limit]
		page.Next = cursorPrefix + strconv.Itoa(int(page.Items[limit-1].Sid))
	}
	sids := make([]int32, len(page.Items))
	for i := range page.Items {
		sids[i] = page.Items[i].Sid
	}
	names, err := r.symbolsOf(ctx, sids)
	if err != nil {
		return nil, err
	}
	for i := range page.Items {
		page.Items[i].Symbol = names[page.Items[i].Sid]
	}
	return page, nil
}

// MembershipCoverage lists the stored membership groups with their interval counts and synchronisation
// watermarks, ordered by group and paged. The grouping runs in the database over the current versions.
func (r *Reader) MembershipCoverage(ctx context.Context, cursor string, limit int) (*GroupCoveragePage, error) {
	limit, err := r.pageLimit(limit)
	if err != nil {
		return nil, err
	}
	var after string
	if cursor != "" {
		var ok bool
		if after, ok = strings.CutPrefix(cursor, cursorPrefix); !ok {
			return nil, argError("invalid cursor")
		}
	}
	all, kerr := refdata.On(r.q).MembershipCoverages(ctx)
	if kerr != nil {
		if r.isMissingTable(kerr) {
			return &GroupCoveragePage{Items: []GroupCoverage{}}, nil
		}
		return nil, fmt.Errorf("readmodel: membership coverage: %w", kerr)
	}
	page := &GroupCoveragePage{Total: len(all), Items: []GroupCoverage{}}
	start := 0
	for cursor != "" && start < len(all) && all[start].Group <= after {
		start++
	}
	for _, c := range all[start:] {
		if len(page.Items) == limit {
			page.Next = cursorPrefix + page.Items[limit-1].Group
			break
		}
		page.Items = append(page.Items, GroupCoverage{Group: c.Group, Intervals: c.Intervals, Current: c.Current,
			MinStartMs: c.MinStartMS, MaxEndMs: c.MaxEndMS, ThroughMs: c.ThroughMS, SnapshotMs: c.SnapshotMS})
	}
	return page, nil
}

// symbolsOf names the instruments by sid with one keyed read.
func (r *Reader) symbolsOf(ctx context.Context, sids []int32) (map[int32]string, error) {
	out := make(map[int32]string, len(sids))
	if len(sids) == 0 {
		return out, nil
	}
	inss, err := catalog.On(r.q).ListInstrumentsByIDs(ctx, sids)
	if err != nil {
		return nil, fmt.Errorf("readmodel: load instruments: %w", err)
	}
	for _, ins := range inss {
		out[ins.ID] = ins.Symbol
	}
	return out, nil
}

// ReferenceCoverage is what a database stores of the reference data that markets depend on: fundamentals,
// group memberships (index constituents) and FX rates. Every part is aggregated by the database.
type ReferenceCoverage struct {
	Fundamentals []FinStatementCoverage `json:"fundamentals"`
	Membership   *GroupCoveragePage     `json:"membership"`
	FXPairs      int64                  `json:"fx_pairs"` // currency pairs with rates
	// Instruments is the per-instrument page of one statement (ReferenceCoverageQuery.Statement) and Pairs the
	// per-pair page of FX (FXPairs); each is null unless asked for.
	Instruments *InstrumentCoveragePage `json:"instruments"`
	Pairs       *InstrumentCoveragePage `json:"pairs"`
}

// ReferenceCoverageQuery chooses the optional per-instrument pages of ReferenceCoverage.
type ReferenceCoverageQuery struct {
	Statement string // list the instruments of this fundamentals statement
	FXPairs   bool   // list the stored currency pairs
	Cursor    string
	Limit     int
}

// ReferenceCoverage reads the summaries of fundamentals, memberships and FX, plus the per-instrument page asked
// for in q. Summaries are small (a row per statement or group); the pages are keyed by sid.
func (r *Reader) ReferenceCoverage(ctx context.Context, q ReferenceCoverageQuery) (*ReferenceCoverage, error) {
	out := &ReferenceCoverage{}
	var err error
	if out.Fundamentals, err = r.FinCoverage(ctx); err != nil {
		return nil, err
	}
	if out.Membership, err = r.MembershipCoverage(ctx, "", MaxLimit); err != nil {
		return nil, err
	}
	fx, err := r.FXCoverage(ctx, InstrumentCoverageQuery{Limit: 1})
	if err != nil {
		return nil, err
	}
	out.FXPairs = fx.Total
	switch {
	case q.Statement != "":
		out.Instruments, err = r.FinInstrumentCoverage(ctx, InstrumentCoverageQuery{Statement: q.Statement, Cursor: q.Cursor, Limit: q.Limit})
	case q.FXPairs:
		out.Pairs, err = r.FXCoverage(ctx, InstrumentCoverageQuery{Cursor: q.Cursor, Limit: q.Limit})
	}
	return out, err
}
