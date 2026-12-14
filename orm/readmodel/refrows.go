package readmodel

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/orm/series"
)

// Row-level reads of reference data: fundamentals rows, group constituents and yield curves. Each is keyed (by
// instrument, group or curve), bounded by a time window and paged in the database, on both backends. FX rates are
// read through the FX reader, not here.

// yieldCurveReadEndMS is the upper bound of "everything stored" for a series read without an end (2200-01-01).
const yieldCurveReadEndMS = int64(7258118400000)

// FinRowsQuery selects the stored versions of the fundamentals of one instrument.
//
// Knowledge time: a row is public from PublishedMS (the engine's visibility rule: every row with published_ms <= T is
// what was known at T, and a restatement is a later row of the same period). AsOfMS restricts the read to what was
// known at that time (published_ms <= AsOfMS), so a consumer replaying history cannot look ahead; PubFromMS/PubToMS
// bound the publication time as [from, to) and cannot be combined with AsOfMS. EndFromMS/EndToMS bound the fiscal
// period end as [from, to). 0 means unbounded.
type FinRowsQuery struct {
	Statement string // income, balance, cashflow, valuation
	Sid       int32
	Period    string   // stored period kind: annual, quarter, ttm, daily; "" = all
	Fields    []string // figures to return; nil = all
	AsOfMS    int64
	PubFromMS int64
	PubToMS   int64
	EndFromMS int64
	EndToMS   int64
	Cursor    string
	Limit     int
}

// FinRowItem is one published version of one fiscal period.
type FinRowItem struct {
	PeriodEndMS int64              `json:"period_end_ms"`
	Period      string             `json:"period"`
	Currency    string             `json:"currency"`
	PublishedMS int64              `json:"published_ms"` // knowledge time: the row is invisible before it
	Values      map[string]float64 `json:"values"`       // figures in the units and signs of the source dictionary; absent = not published
}

// FinRowsPage is one page of fundamentals rows ordered by (published_ms, period_end_ms, period).
type FinRowsPage struct {
	Statement string       `json:"statement"`
	Table     string       `json:"table"`
	Sid       int32        `json:"sid"`
	Symbol    string       `json:"symbol"`
	AsOfMS    int64        `json:"as_of_ms"` // the AsOfMS of the query, 0 when unset
	Items     []FinRowItem `json:"items"`
	Next      string       `json:"next"`
}

var storedFinPeriods = []string{fin.FinPeriodAnnual, fin.FinPeriodQuarter, fin.FinPeriodTTM, fin.FinPeriodDaily}

// FinRows reads fundamentals rows of one instrument. A statement table that does not exist reads as empty.
func (r *Reader) FinRows(ctx context.Context, q FinRowsQuery) (*FinRowsPage, error) {
	if !fin.IsFinStatement(q.Statement) {
		return nil, argError("unknown statement %q, want one of %s", q.Statement, strings.Join(fin.FinStatements(), ", "))
	}
	if q.Sid <= 0 {
		return nil, argError("sid is required")
	}
	if q.Period != "" && !slices.Contains(storedFinPeriods, q.Period) {
		return nil, argError("unknown period %q, want one of %s", q.Period, strings.Join(storedFinPeriods, ", "))
	}
	if q.AsOfMS < 0 || q.PubFromMS < 0 || q.PubToMS < 0 || q.EndFromMS < 0 || q.EndToMS < 0 {
		return nil, argError("times must not be negative")
	}
	if q.AsOfMS > 0 && (q.PubFromMS > 0 || q.PubToMS > 0) {
		return nil, argError("as_of cannot be combined with a publication window")
	}
	limit, err := r.pageLimit(q.Limit)
	if err != nil {
		return nil, err
	}
	opts := fin.FinListOptions{Sids: []int32{q.Sid}, PubFrom: q.PubFromMS, PubTo: q.PubToMS, EndFrom: q.EndFromMS, EndTo: q.EndToMS,
		Fields: q.Fields, Limit: limit + 1}
	if q.AsOfMS > 0 {
		opts.PubTo = q.AsOfMS + 1
	}
	if q.Period != "" {
		opts.Periods = []string{q.Period}
	}
	if q.Cursor != "" {
		if opts.After, err = parseFinCursor(q.Cursor); err != nil {
			return nil, err
		}
	}
	page := &FinRowsPage{Statement: q.Statement, Table: fin.FinTable(q.Statement), Sid: q.Sid, AsOfMS: q.AsOfMS, Items: []FinRowItem{}}
	rows, kerr := fin.On(r.q).ListFinRows(ctx, q.Statement, opts)
	if kerr != nil {
		if r.isMissingTable(kerr) {
			return page, nil
		}
		return nil, fmt.Errorf("readmodel: %s rows: %w", page.Table, kerr)
	}
	if len(rows) > limit {
		last := rows[limit-1]
		page.Next = cursorPrefix + strconv.FormatInt(last.PubMS, 10) + "." + strconv.FormatInt(last.PeriodEnd, 10) + "." + last.Period
		rows = rows[:limit]
	}
	for _, row := range rows {
		page.Items = append(page.Items, FinRowItem{PeriodEndMS: row.PeriodEnd, Period: row.Period, Currency: row.Currency,
			PublishedMS: row.PubMS, Values: row.Items})
	}
	names, err := r.symbolsOf(ctx, []int32{q.Sid})
	if err != nil {
		return nil, err
	}
	page.Symbol = names[q.Sid]
	return page, nil
}

func parseFinCursor(cursor string) (*fin.FinRowAfter, error) {
	body, ok := strings.CutPrefix(cursor, cursorPrefix)
	parts := strings.Split(body, ".")
	if !ok || len(parts) != 3 || parts[2] == "" {
		return nil, argError("invalid cursor")
	}
	pub, err1 := strconv.ParseInt(parts[0], 10, 64)
	end, err2 := strconv.ParseInt(parts[1], 10, 64)
	if err1 != nil || err2 != nil || pub < 0 {
		return nil, argError("invalid cursor")
	}
	return &fin.FinRowAfter{PubMS: pub, PeriodEnd: end, Period: parts[2]}, nil
}

// ConstituentsQuery selects the members of one membership group. Group is the canonical id "<kind>:<id>" of the
// membership table (index:000300.SH, sector:SW2021:801010.SI, flag:risk_warning). AtMS > 0 returns the members at
// that time (intervals are [start, end): added at T is a member from T, removed at T is not a member at T); 0
// returns every stored interval.
type ConstituentsQuery struct {
	Group  string
	AtMS   int64
	Cursor string // next of the previous page
	Limit  int
}

// Constituent is one membership interval of an instrument.
type Constituent struct {
	Sid     int32    `json:"sid"`
	Symbol  string   `json:"symbol"`
	StartMS int64    `json:"start_ms"` // 0: a member since before the history of its source
	EndMS   int64    `json:"end_ms"`   // exclusive; 0 while still a member
	Weight  *float64 `json:"weight"`   // decimal (0.05 = 5%); null when the source has none
}

// ConstituentsPage is one page of members ordered by (sid, start_ms).
type ConstituentsPage struct {
	Group string        `json:"group"`
	AtMS  int64         `json:"at_ms"` // the AtMS of the query, 0 = all intervals
	Total int           `json:"total"`
	Items []Constituent `json:"items"`
	Next  string        `json:"next"`
}

// Constituents reads the intervals of a group (one keyed read of that group) and pages them by sid. It returns nil
// when no interval of the group is stored: an unknown group is not an empty one.
func (r *Reader) Constituents(ctx context.Context, q ConstituentsQuery) (*ConstituentsPage, error) {
	if kind, id, ok := strings.Cut(q.Group, ":"); !ok || kind == "" || id == "" {
		return nil, argError("group %q is not a canonical group id such as %q", q.Group, refdata.IndexGroup("000300.SH"))
	}
	if q.AtMS < 0 {
		return nil, argError("at must not be negative")
	}
	limit, err := r.pageLimit(q.Limit)
	if err != nil {
		return nil, err
	}
	var after struct {
		sid   int32
		start int64
		set   bool
	}
	if q.Cursor != "" {
		body, ok := strings.CutPrefix(q.Cursor, cursorPrefix)
		sidText, startText, cut := strings.Cut(body, ".")
		sid, e1 := strconv.ParseInt(sidText, 10, 32)
		start, e2 := strconv.ParseInt(startText, 10, 64)
		if !ok || !cut || e1 != nil || e2 != nil {
			return nil, argError("invalid cursor")
		}
		after.sid, after.start, after.set = int32(sid), start, true
	}
	all, kerr := refdata.On(r.q).ListMemberships(ctx, q.Group, nil)
	if kerr != nil {
		if r.isMissingTable(kerr) {
			return nil, nil
		}
		return nil, fmt.Errorf("readmodel: membership %s: %w", q.Group, kerr)
	}
	if len(all) == 0 {
		return nil, nil
	}
	slices.SortFunc(all, func(a, b *refdata.Membership) int {
		if a.Sid != b.Sid {
			return int(a.Sid) - int(b.Sid)
		}
		return int(a.StartMS - b.StartMS)
	})
	page := &ConstituentsPage{Group: q.Group, AtMS: q.AtMS, Items: []Constituent{}}
	var picked []*refdata.Membership
	for _, m := range all {
		if q.AtMS > 0 && !m.Covers(q.AtMS) {
			continue
		}
		page.Total++
		if after.set && (m.Sid < after.sid || m.Sid == after.sid && m.StartMS <= after.start) {
			continue
		}
		if len(picked) <= limit {
			picked = append(picked, m)
		}
	}
	if len(picked) > limit {
		last := picked[limit-1]
		page.Next = cursorPrefix + strconv.Itoa(int(last.Sid)) + "." + strconv.FormatInt(last.StartMS, 10)
		picked = picked[:limit]
	}
	sids := make([]int32, 0, len(picked))
	for _, m := range picked {
		sids = append(sids, m.Sid)
	}
	names, err := r.symbolsOf(ctx, slices.Compact(slices.Clone(sids)))
	if err != nil {
		return nil, err
	}
	for _, m := range picked {
		c := Constituent{Sid: m.Sid, Symbol: names[m.Sid], StartMS: m.StartMS, EndMS: m.EndMS}
		if m.Weight != 0 {
			w := m.Weight
			c.Weight = &w
		}
		page.Items = append(page.Items, c)
	}
	return page, nil
}

// YieldCurveQuery selects the daily curves of one curve instrument (the custom instrument "YC:<source>:<curve>",
// found with `tool symbols --q YC:`) with StartMS <= time < EndMS (EndMS 0 = everything stored).
type YieldCurveQuery struct {
	Sid     int32
	StartMS int64
	EndMS   int64
	Cursor  string
	Limit   int
}

// YieldCurvePoint is one daily curve. Yields are decimal (0.045 = 4.5%) per tenor as published.
type YieldCurvePoint struct {
	TimeMS      int64              `json:"time_ms"`      // the UTC day (or the vendor's bar time) of the observation
	AvailableMS int64              `json:"available_ms"` // usable from this time (the end of the day): do not read it earlier
	Tenors      map[string]float64 `json:"tenors"`
}

// YieldCurvePage is one page of curves ascending by time.
type YieldCurvePage struct {
	Sid    int32             `json:"sid"`
	Symbol string            `json:"symbol"`
	Tenors []string          `json:"standard_tenors"` // the tenors that have a column of their own, shortest first
	Items  []YieldCurvePoint `json:"items"`
	Next   string            `json:"next"`
}

// YieldCurve reads the curves of one instrument; nil when the instrument is unknown.
func (r *Reader) YieldCurve(ctx context.Context, q YieldCurveQuery) (*YieldCurvePage, error) {
	if q.StartMS < 0 || q.EndMS < 0 || q.EndMS > 0 && q.EndMS <= q.StartMS {
		return nil, argError("start and end must be a non-empty window of non-negative times")
	}
	limit, err := r.pageLimit(q.Limit)
	if err != nil {
		return nil, err
	}
	ins, err := r.instrument(ctx, q.Sid)
	if err != nil || ins == nil {
		return nil, err
	}
	if !strings.HasPrefix(ins.Symbol, "YC:") {
		return nil, argError("sid %d is not a yield curve instrument (symbol YC:<source>:<curve>)", q.Sid)
	}
	start, end := q.StartMS, q.EndMS
	if end == 0 {
		end = yieldCurveReadEndMS
	}
	if cursor, has, perr := parseTimeCursor(q.Cursor); perr != nil {
		return nil, perr
	} else if has {
		start = max(start, cursor)
	}
	rows, kerr := series.NewSeriesStore(series.NewSeriesRepo(r.q.Storage())).Read(ctx, refdata.NewYieldCurveSeriesInfo(), ins, start, end, limit+1)
	if kerr != nil {
		return nil, fmt.Errorf("readmodel: yield curve: %w", kerr)
	}
	page := &YieldCurvePage{Sid: ins.ID, Symbol: ins.Symbol, Tenors: refdata.YieldCurveTenors(), Items: []YieldCurvePoint{}}
	if len(rows) > limit {
		page.Next = cursorPrefix + strconv.FormatInt(rows[limit].TimeMS, 10)
		rows = rows[:limit]
	}
	for _, row := range rows {
		tenors, cerr := refdata.YieldCurveOf(row)
		if cerr != nil {
			return nil, fmt.Errorf("readmodel: yield curve row %d: %w", row.TimeMS, cerr)
		}
		page.Items = append(page.Items, YieldCurvePoint{TimeMS: row.TimeMS, AvailableMS: row.EndMS, Tenors: tenors})
	}
	return page, nil
}
