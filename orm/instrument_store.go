package orm

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
)

// Instrument master storage.
//
// QuestDB: instrument_q holds every version (sid, ts) and is read with LATEST BY sid; a row with is_deleted is a
// tombstone. It is WAL: a write is followed by a targeted visibility wait, and a timeout is an error that leaves
// the written row (and any recovery marker) in place. The table is never compacted: old versions are the history
// back-tests read. symbol_alias_q is versioned per (source, raw_id, start_ms) the same way.
//
// TimescaleDB: instrument is the keyed current table (sid primary key from instrument_sid_seq, unique
// (scope, symbol)), instrument_ver the version history (sid, ts), symbol_alias a keyed table. ts is UTC
// microseconds. Writes are single statements, so a version and the current row change together.
const (
	instrumentTableQ = "instrument_q"
	aliasTableQ      = "symbol_alias_q"
)

func (q *Queries) instrumentSelect() string {
	if q.isQuestDB() {
		return strings.Replace(instrumentColumns, "sid, ts,", "sid, cast(ts as long) ts,", 1)
	}
	return instrumentColumns
}

func scanInstruments(rows pgx.Rows) ([]*Instrument, error) {
	defer rows.Close()
	var out []*Instrument
	for rows.Next() {
		item, err := scanInstrument(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// ListScopes returns the scopes that have at least one live instrument.
func (q *Queries) ListScopes(ctx context.Context) ([]string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	sqlText := `SELECT DISTINCT scope FROM instrument ORDER BY scope`
	if q.isQuestDB() {
		sqlText = `SELECT DISTINCT scope
FROM (SELECT * FROM instrument_q
  LATEST BY sid)
WHERE coalesce(is_deleted, false) = false
ORDER BY scope`
	}
	rows, err := q.db.Query(ctx, sqlText)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// ListInstruments returns the current version of every live instrument of scope ("" = every scope), by sid.
func (q *Queries) ListInstruments(ctx context.Context, scope string) ([]*Instrument, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var sqlText string
	var args []any
	if q.isQuestDB() {
		sqlText = `SELECT ` + q.instrumentSelect() + `
FROM (SELECT * FROM instrument_q
  LATEST BY sid)
WHERE coalesce(is_deleted, false) = false`
		if scope != "" {
			sqlText += ` AND scope = $1`
			args = []any{scope}
		}
		sqlText += `
ORDER BY sid`
	} else {
		sqlText = `SELECT ` + instrumentColumns + ` FROM instrument`
		if scope != "" {
			sqlText += ` WHERE scope = $1`
			args = []any{scope}
		}
		sqlText += ` ORDER BY sid`
	}
	rows, err := q.db.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, err
	}
	return scanInstruments(rows)
}

// ListInstrumentsByIDs returns the current versions of the given sids.
func (q *Queries) ListInstrumentsByIDs(ctx context.Context, sids []int32) ([]*Instrument, error) {
	if len(sids) == 0 {
		return nil, nil
	}
	want := make(map[int32]bool, len(sids))
	for _, sid := range sids {
		want[sid] = true
	}
	all, err := q.ListInstruments(ctx, "")
	if err != nil {
		return nil, err
	}
	out := all[:0]
	for _, item := range all {
		if want[item.ID] {
			out = append(out, item)
		}
	}
	return out, nil
}

type instrumentVersion struct {
	*Instrument
	deleted bool
}

// listInstrumentVersions returns every stored version, tombstones included, ordered by (sid, ts).
// sid 0 = every instrument of scope ("" = all).
func (q *Queries) listInstrumentVersions(ctx context.Context, scope string, sid int32) ([]instrumentVersion, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	table := "instrument_ver"
	if q.isQuestDB() {
		table = instrumentTableQ
	}
	sqlText := `SELECT ` + q.instrumentSelect() + `, coalesce(is_deleted, false) FROM ` + table
	var args []any
	switch {
	case sid > 0:
		sqlText += ` WHERE sid = $1`
		args = []any{sid}
	case scope != "":
		sqlText += ` WHERE scope = $1`
		args = []any{scope}
	}
	sqlText += ` ORDER BY sid, ts`
	rows, err := q.db.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []instrumentVersion
	for rows.Next() {
		var deleted bool
		item, err := scanInstrument(appendScan{rows, &deleted})
		if err != nil {
			return nil, err
		}
		out = append(out, instrumentVersion{item, deleted})
	}
	return out, rows.Err()
}

// appendScan scans one extra trailing column after the instrument columns.
type appendScan struct {
	row   rowScanner
	extra any
}

func (a appendScan) Scan(dest ...any) error {
	return a.row.Scan(append(dest, a.extra)...)
}

// ListInstrumentVersions returns the stored versions of one instrument, oldest first (tombstones excluded).
func (q *Queries) ListInstrumentVersions(ctx context.Context, sid int32) ([]*Instrument, error) {
	rows, err := q.listInstrumentVersions(ctx, "", sid)
	if err != nil {
		return nil, err
	}
	out := make([]*Instrument, 0, len(rows))
	for _, row := range rows {
		if !row.deleted {
			out = append(out, row.Instrument)
		}
	}
	return out, nil
}

// ListInstrumentsAt returns, for every instrument of scope ("" = all), the version in effect at atMS: the last
// version written at or before it. An instrument whose first version is later is returned in that first version
// (the master only learns facts when it first sees the instrument; they are the best knowledge of earlier times).
// An instrument deleted at or before atMS is left out.
func (q *Queries) ListInstrumentsAt(ctx context.Context, scope string, atMS int64) ([]*Instrument, error) {
	rows, err := q.listInstrumentVersions(ctx, scope, 0)
	if err != nil {
		return nil, err
	}
	return pickInstrumentVersions(rows, atMS), nil
}

// GetInstrumentAt is ListInstrumentsAt for one sid; nil when the instrument is unknown or deleted at atMS.
func (q *Queries) GetInstrumentAt(ctx context.Context, sid int32, atMS int64) (*Instrument, error) {
	rows, err := q.listInstrumentVersions(ctx, "", sid)
	if err != nil {
		return nil, err
	}
	if picked := pickInstrumentVersions(rows, atMS); len(picked) > 0 {
		return picked[0], nil
	}
	return nil, nil
}

// pickInstrumentVersions selects per sid the version in effect at atMS from rows ordered by (sid, ts).
func pickInstrumentVersions(rows []instrumentVersion, atMS int64) []*Instrument {
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].ID != rows[j].ID {
			return rows[i].ID < rows[j].ID
		}
		return rows[i].Ver < rows[j].Ver
	})
	// versions are stamped in microseconds: everything written within the millisecond atMS is in effect at it
	atUS := atMS*1000 + 999
	var out []*Instrument
	for i := 0; i < len(rows); {
		j, pick := i, -1
		for ; j < len(rows) && rows[j].ID == rows[i].ID; j++ {
			if rows[j].Ver <= atUS {
				pick = j
			}
		}
		if pick < 0 {
			for pick = i; pick < j && rows[pick].deleted; pick++ {
			}
		}
		if pick < j && !rows[pick].deleted {
			out = append(out, rows[pick].Instrument)
		}
		i = j
	}
	return out
}

func insertInstrumentQuest(ctx context.Context, db DBTX, item *Instrument, ts time.Time, deleted bool) error {
	args, err := instrumentArgs(item, ts)
	if err != nil {
		return err
	}
	_, err = db.Exec(ctx, `INSERT INTO instrument_q (`+instrumentColumns+`, is_deleted)
VALUES (`+instrumentParams+`, $37)`, append(args, deleted)...)
	return err
}

func questInstrumentBySID(ctx context.Context, q *Queries, sid int32) (*Instrument, error) {
	row := q.db.QueryRow(ctx, `SELECT `+q.instrumentSelect()+`
FROM (SELECT * FROM instrument_q
  LATEST BY sid WHERE sid = $1)
WHERE sid = $1 AND coalesce(is_deleted, false) = false`, sid)
	return scanInstrument(row)
}

func questInstrumentsVisible(ctx context.Context, q *Queries, expected []exSymbolRecoveryRow) (bool, error) {
	if len(expected) == 0 {
		return true, nil
	}
	return questWaitForCondition(ctx, questReadAfterWriteTimeout, questReadAfterWritePollInterval, func() (bool, error) {
		for _, row := range expected {
			item, err := questInstrumentBySID(ctx, q, row.ID)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return false, nil
				}
				return false, err
			}
			if !row.matches(item) {
				return false, nil
			}
		}
		return true, nil
	})
}

func waitForQuestInstrumentVisible(ctx context.Context, q *Queries, sid int32) (*Instrument, error) {
	var item *Instrument
	ok, err := questWaitForCondition(ctx, questReadAfterWriteTimeout, questReadAfterWritePollInterval, func() (bool, error) {
		got, err := questInstrumentBySID(ctx, q, sid)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return false, err
		}
		item = got
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errs.NewMsg(core.ErrDbReadFail, "questdb row not visible before timeout: table=instrument_q sid=%d", sid)
	}
	return item, nil
}

func waitForQuestInstrumentTimestampVisible(ctx context.Context, q *Queries, sid int32, want time.Time) error {
	return waitForQuestTimestampVisible(ctx, q, `SELECT max(ts) FROM instrument_q WHERE sid = $1`, []any{sid}, want,
		func() error {
			return errs.NewMsg(core.ErrDbReadFail, "questdb row version not visible before timeout: table=instrument_q sid=%d", sid)
		})
}

func (q *Queries) pgInstrumentBySID(ctx context.Context, sid int32) (*Instrument, error) {
	item, err := scanInstrument(q.db.QueryRow(ctx, `SELECT `+instrumentColumns+` FROM instrument WHERE sid = $1`, sid))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return item, err
}

// pgUpdateInstrumentSQL writes a new version and replaces the current row in one statement.
var pgUpdateInstrumentSQL = func() string {
	cols := strings.Split(strings.ReplaceAll(instrumentColumns, " ", ""), ",")
	params := strings.Split(strings.ReplaceAll(instrumentParams, " ", ""), ",")
	return `WITH v AS (INSERT INTO instrument_ver (` + instrumentColumns + `) VALUES (` + instrumentParams + `) RETURNING sid)
UPDATE instrument SET (` + strings.Join(cols[1:], ", ") + `) = (` + strings.Join(params[1:], ", ") + `)
WHERE sid = (SELECT sid FROM v)`
}()

// updateInstrument writes a new version of an existing instrument when mutate changes a persisted fact, and
// publishes it to the catalog. base is the caller's view of the instrument, used when the catalog has no entry.
// It reports whether a version was written.
//
// QuestDB: the current stored version is read with a visibility wait (the instrument may have just been added),
// the new version gets a reserved, strictly increasing timestamp, and the call returns only after that version
// is visible; a timeout is an error and the written version stays.
func (q *Queries) updateInstrument(ctx context.Context, state *Catalog, sid int32, base *Instrument, mutate func(*Instrument)) (bool, error) {
	if state == nil {
		return false, fmt.Errorf("instrument catalog is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var cur *Instrument
	var err error
	if q.isQuestDB() {
		cur, err = waitForQuestInstrumentVisible(ctx, q, sid)
	} else {
		cur, err = q.pgInstrumentBySID(ctx, sid)
	}
	if err != nil || cur == nil {
		return false, fmt.Errorf("update instrument: sid %d not found: %w", sid, err)
	}
	next := cur.Clone()
	mutate(next)
	next.ID = cur.ID
	next.normalize()
	if next.Scope != cur.Scope || next.Symbol != cur.Symbol {
		if other := state.Get(next.Scope, next.Symbol); other != nil && other.ID != cur.ID {
			return false, fmt.Errorf("update instrument sid %d: %s already belongs to sid %d", sid, next.Key(), other.ID)
		}
	}
	if next.SameFacts(cur) {
		if state.BySID(sid) == nil {
			_ = state.publish(cur, base)
		}
		return false, nil
	}
	if !q.isQuestDB() {
		next.Ver = max(time.Now().UnixMicro(), cur.Ver+1)
		args, err := instrumentArgs(next, next.Ver)
		if err != nil {
			return false, err
		}
		if _, err := q.db.Exec(ctx, pgUpdateInstrumentSQL, args...); err != nil {
			return false, err
		}
		return true, state.publish(next, base)
	}
	ts, err := q.reserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(state.sidAllocator()), instrumentTableQ, 1, cur.VerTime())
	if err != nil {
		return false, err
	}
	next.Ver = ts.UnixMicro()
	if err := insertInstrumentQuest(ctx, q.db, next, ts, false); err != nil {
		return false, err
	}
	if err := state.publish(next, base); err != nil {
		return true, err
	}
	return true, waitForQuestInstrumentTimestampVisible(ctx, q, sid, ts)
}

// SaveInstrument persists the facts of item as a new version of the instrument with the same ID. Nothing is
// written when no persisted fact differs from the stored current version.
func (q *CatalogQueries) SaveInstrument(ctx context.Context, item *Instrument) (bool, error) {
	if q == nil || item == nil || item.ID <= 0 {
		return false, fmt.Errorf("save instrument: an instrument with an id is required")
	}
	state := q.symbolState()
	if state == nil {
		return false, fmt.Errorf("explicit storage requires an explicit instrument catalog")
	}
	return q.Queries.updateInstrument(ctx, state, item.ID, item, func(next *Instrument) {
		ver := next.Ver
		*next = *item.Clone()
		next.Ver = ver
	})
}

// SaveInstruments persists a batch of new versions of instruments the catalog already holds (same ID) and
// publishes them to it. An item whose facts equal the catalog's current version is skipped. It returns the number
// of versions written.
//
// QuestDB: the batch gets one run of reserved, strictly increasing timestamps above every current version and
// the call returns only after each written version is visible. A timeout is an error: the written versions stay
// in the table and in the catalog, and nothing is undone because of the missed read.
func (q *CatalogQueries) SaveInstruments(ctx context.Context, items []*Instrument) (int, error) {
	if q == nil {
		return 0, fmt.Errorf("save instruments: a catalog query is required")
	}
	state := q.symbolState()
	if state == nil {
		return 0, fmt.Errorf("explicit storage requires an explicit instrument catalog")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	todo := make([]*Instrument, 0, len(items))
	var floor int64
	for _, item := range items {
		if item == nil || item.ID <= 0 {
			return 0, fmt.Errorf("save instruments: an instrument with an id is required")
		}
		cur := state.BySID(item.ID)
		if cur == nil {
			return 0, fmt.Errorf("save instruments: sid %d is not in the catalog", item.ID)
		}
		next := item.Clone()
		next.normalize()
		if next.SameFacts(cur) {
			continue
		}
		if next.Key() != cur.Key() {
			if other := state.Get(next.Scope, next.Symbol); other != nil && other.ID != cur.ID {
				return 0, fmt.Errorf("save instrument sid %d: %s already belongs to sid %d", cur.ID, next.Key(), other.ID)
			}
		}
		next.Ver = cur.Ver
		floor = max(floor, cur.Ver)
		todo = append(todo, next)
	}
	if len(todo) == 0 {
		return 0, nil
	}
	if !q.isQuestDB() {
		for i, next := range todo {
			next.Ver = max(time.Now().UnixMicro(), next.Ver+1)
			args, err := instrumentArgs(next, next.Ver)
			if err != nil {
				return i, err
			}
			if _, err := q.db.Exec(ctx, pgUpdateInstrumentSQL, args...); err != nil {
				return i, err
			}
			if err := state.publish(next, nil); err != nil {
				return i + 1, err
			}
		}
		return len(todo), nil
	}
	start, err := q.reserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(state.sidAllocator()),
		instrumentTableQ, len(todo), time.UnixMicro(floor).UTC())
	if err != nil {
		return 0, err
	}
	stamps := make([]time.Time, len(todo))
	for i, next := range todo {
		stamps[i] = start.Add(time.Duration(i) * time.Microsecond)
		next.Ver = stamps[i].UnixMicro()
		if err := insertInstrumentQuest(ctx, q.db, next, stamps[i], false); err != nil {
			return i, err
		}
		if err := state.publish(next, nil); err != nil {
			return i + 1, err
		}
	}
	for i, next := range todo {
		if err := waitForQuestInstrumentTimestampVisible(ctx, q.Queries, next.ID, stamps[i]); err != nil {
			return len(todo), err
		}
	}
	return len(todo), nil
}

// DelInstrument removes an instrument from the live master: a tombstone version on QuestDB, the current row on
// TimescaleDB (its history stays in instrument_ver, closed by a tombstone). The sid is never reused.
func (q *CatalogQueries) DelInstrument(ctx context.Context, sid int32) error {
	state := q.symbolState()
	if state == nil {
		return fmt.Errorf("explicit storage requires an explicit instrument catalog")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !q.isQuestDB() {
		cur, err := q.pgInstrumentBySID(ctx, sid)
		if err != nil || cur == nil {
			return err
		}
		cur.Ver = max(time.Now().UnixMicro(), cur.Ver+1)
		args, err := instrumentArgs(cur, cur.Ver)
		if err != nil {
			return err
		}
		if _, err := q.db.Exec(ctx, `WITH v AS (INSERT INTO instrument_ver (`+instrumentColumns+`, is_deleted)
VALUES (`+instrumentParams+`, true) RETURNING sid)
DELETE FROM instrument WHERE sid = (SELECT sid FROM v)`, args...); err != nil {
			return err
		}
		state.forget(sid)
		return nil
	}
	cur, err := waitForQuestInstrumentVisible(ctx, q.Queries, sid)
	if err != nil {
		return err
	}
	ts, err := q.reserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(state.sidAllocator()), instrumentTableQ, 1, cur.VerTime())
	if err != nil {
		return err
	}
	if err := insertInstrumentQuest(ctx, q.db, cur, ts, true); err != nil {
		return err
	}
	state.forget(sid)
	return waitForQuestInstrumentTimestampVisible(ctx, q.Queries, sid, ts)
}

/* ***************************  symbol_alias  *************************** */

// ListAliases returns the live aliases of source ("" = every source).
func (q *Queries) ListAliases(ctx context.Context, source string) ([]*SymbolAlias, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var sqlText string
	var args []any
	if q.isQuestDB() {
		sqlText = `SELECT sid, source, raw_id, start_ms, end_ms
FROM (SELECT * FROM symbol_alias_q
  LATEST BY source, raw_id, start_ms)
WHERE coalesce(is_deleted, false) = false`
		if source != "" {
			sqlText += ` AND source = $1`
			args = []any{source}
		}
	} else {
		sqlText = `SELECT sid, source, raw_id, start_ms, end_ms FROM symbol_alias`
		if source != "" {
			sqlText += ` WHERE source = $1`
			args = []any{source}
		}
	}
	sqlText += ` ORDER BY source, raw_id, start_ms`
	rows, err := q.db.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*SymbolAlias
	for rows.Next() {
		var a SymbolAlias
		var endMs *int64
		if err := rows.Scan(&a.Sid, &a.Source, &a.RawID, &a.StartMs, &endMs); err != nil {
			return nil, err
		}
		if endMs != nil {
			a.EndMs = *endMs
		}
		out = append(out, &a)
	}
	return out, rows.Err()
}

// SaveAliases upserts aliases by (source, raw_id, start_ms) and publishes them to the catalog. Aliases the
// catalog already holds unchanged are not written. On QuestDB the call returns after the last written version
// is visible; a timeout is an error and the rows stay.
func (q *CatalogQueries) SaveAliases(ctx context.Context, aliases []*SymbolAlias) error {
	return q.writeAliases(ctx, aliases, false)
}

// DelAliases removes aliases (a tombstone on QuestDB).
func (q *CatalogQueries) DelAliases(ctx context.Context, aliases []*SymbolAlias) error {
	return q.writeAliases(ctx, aliases, true)
}

func (q *CatalogQueries) writeAliases(ctx context.Context, aliases []*SymbolAlias, del bool) error {
	state := q.symbolState()
	if state == nil {
		return fmt.Errorf("explicit storage requires an explicit instrument catalog")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	todo := make([]*SymbolAlias, 0, len(aliases))
	for _, a := range aliases {
		if a == nil || a.Sid <= 0 || a.Source == "" || a.RawID == "" {
			return fmt.Errorf("symbol alias needs sid, source and raw_id")
		}
		if a.EndMs != 0 && a.EndMs <= a.StartMs {
			return fmt.Errorf("symbol alias %s/%s: end_ms %d is not after start_ms %d", a.Source, a.RawID, a.EndMs, a.StartMs)
		}
		if state.hasAlias(a) != del {
			continue
		}
		todo = append(todo, a)
	}
	if len(todo) == 0 {
		return nil
	}
	if !q.isQuestDB() {
		for _, a := range todo {
			var err error
			if del {
				_, err = q.db.Exec(ctx, `DELETE FROM symbol_alias WHERE source = $1 AND raw_id = $2 AND start_ms = $3`, a.Source, a.RawID, a.StartMs)
			} else {
				_, err = q.db.Exec(ctx, `INSERT INTO symbol_alias (source, raw_id, start_ms, sid, end_ms)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (source, raw_id, start_ms) DO UPDATE SET sid = EXCLUDED.sid, end_ms = EXCLUDED.end_ms`,
					a.Source, a.RawID, a.StartMs, a.Sid, a.EndMs)
			}
			if err != nil {
				return err
			}
			state.applyAlias(a, del)
		}
		return nil
	}
	ts, err := q.reserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(state.sidAllocator()), aliasTableQ, len(todo), time.Time{})
	if err != nil {
		return err
	}
	last := ts
	for i, a := range todo {
		last = ts.Add(time.Duration(i) * time.Microsecond)
		if _, err := q.db.Exec(ctx, `INSERT INTO symbol_alias_q (ts, source, raw_id, start_ms, sid, end_ms, is_deleted)
VALUES ($1, $2, $3, $4, $5, $6, $7)`, last, a.Source, a.RawID, a.StartMs, a.Sid, a.EndMs, del); err != nil {
			return err
		}
		state.applyAlias(a, del)
	}
	return waitForQuestTimestampVisible(ctx, q.Queries, `SELECT max(ts) FROM symbol_alias_q`, nil, last, func() error {
		return errs.NewMsg(core.ErrDbReadFail, "questdb row version not visible before timeout: table=symbol_alias_q rows=%d", len(todo))
	})
}
