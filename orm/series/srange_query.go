package series

import (
	"context"
	"fmt"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

type FindSRangesArgs struct {
	Sid       int32
	Table     string
	TimeFrame string
	Start     int64
	Stop      int64
	HasData   *bool
	Limit     int
	Offset    int
}

type ListSeriesRangeSummariesArgs struct {
	Source    string
	Table     string
	TimeFrame string
	Sid       int32
	HasData   *bool
	Limit     int
	Offset    int
}

func (q Store) ListSeriesRangeSummaries(ctx context.Context, args ListSeriesRangeSummariesArgs) ([]*orm.SeriesRangeSummary, int64, *errs.Error) {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "sranges_q")
	if lockErr != nil {
		return nil, 0, storage.NewDbErr(core.ErrDbReadFail, lockErr)
	}
	defer unlock()
	where, params := buildSeriesRangeSummaryWhere(args)
	fromSQL := q.SeriesBackend().SRangeSummaryFrom(args, where)
	countSQL := fmt.Sprintf(`SELECT count(*) FROM (
  SELECT sid, tbl, timeframe, has_data, min(start_ms) AS start_ms, max(stop_ms) AS stop_ms, count(*) AS segments
  %s
  GROUP BY sid, tbl, timeframe, has_data
)`, fromSQL)
	var total int64
	if err := q.DB.QueryRow(ctx, countSQL, params...).Scan(&total); err != nil {
		return nil, 0, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	limit := args.Limit
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	// QuestDB pages with LIMIT lo, hi and has no OFFSET keyword.
	page := fmt.Sprintf("OFFSET $%d LIMIT $%d", len(params)+1, len(params)+2)
	if q.Store.IsQuestDB() {
		page = fmt.Sprintf("LIMIT %d, %d", max(args.Offset, 0), max(args.Offset, 0)+limit)
	} else {
		params = append(params, args.Offset, limit)
	}
	dataSQL := fmt.Sprintf(`SELECT sid, tbl, CASE WHEN `+barTablesPredicate("tbl")+` THEN 'kline' ELSE tbl END AS source, timeframe, start_ms, stop_ms, has_data, segments
FROM (
  SELECT sid, tbl, timeframe, has_data, min(start_ms) AS start_ms, max(stop_ms) AS stop_ms, count(*) AS segments
  %s
  GROUP BY sid, tbl, timeframe, has_data
)
ORDER BY stop_ms DESC, sid, tbl, timeframe, has_data
%s`, fromSQL, page)
	rows, err := q.DB.Query(ctx, dataSQL, params...)
	if err != nil {
		return nil, 0, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	defer rows.Close()
	var out []*orm.SeriesRangeSummary
	for rows.Next() {
		var r orm.SeriesRangeSummary
		if err := rows.Scan(&r.Sid, &r.Table, &r.Source, &r.Timeframe, &r.StartMs, &r.StopMs, &r.HasData, &r.Segments); err != nil {
			return nil, 0, storage.NewDbErr(core.ErrDbReadFail, err)
		}
		r.Symbol = q.SymbolByID(r.Sid)
		out = append(out, &r)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return out, total, nil
}

func buildSeriesRangeSummaryWhere(args ListSeriesRangeSummariesArgs) (string, []any) {
	var parts []string
	var params []any
	add := func(sql string, val any) {
		params = append(params, val)
		parts = append(parts, fmt.Sprintf(sql, len(params)))
	}
	if args.Sid > 0 {
		add("sid = $%d", args.Sid)
	}
	if args.Table != "" {
		add("tbl = $%d", args.Table)
	}
	if args.TimeFrame != "" {
		add("timeframe = $%d", args.TimeFrame)
	}
	if args.Source != "" {
		if args.Source == "kline" {
			parts = append(parts, barTablesPredicate("tbl"))
		} else {
			add("tbl = $%d", args.Source)
		}
	}
	if args.HasData != nil {
		add("has_data = $%d", *args.HasData)
	}
	if len(parts) == 0 {
		return "1 = 1", nil
	}
	return strings.Join(parts, " AND "), params
}

func (q Store) FindSRanges(ctx context.Context, args FindSRangesArgs) ([]*orm.SRange, int64, *errs.Error) {
	if args.Sid == 0 {
		return nil, 0, errs.NewMsg(core.ErrDbReadFail, "sid is required")
	}
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "sranges_q")
	if lockErr != nil {
		return nil, 0, storage.NewDbErr(core.ErrDbReadFail, lockErr)
	}
	defer unlock()

	var whereParts []string
	whereParts = append(whereParts, fmt.Sprintf("sid = %d", args.Sid))
	if args.Table != "" {
		whereParts = append(whereParts, fmt.Sprintf("tbl = '%s'", args.Table))
	}
	if args.TimeFrame != "" {
		whereParts = append(whereParts, fmt.Sprintf("timeframe = '%s'", args.TimeFrame))
	}
	if args.Start > 0 {
		whereParts = append(whereParts, fmt.Sprintf("start_ms >= %d", args.Start))
	}
	keyWhereClause := strings.Join(whereParts, " AND ")
	if args.Stop > 0 {
		whereParts = append(whereParts, fmt.Sprintf("stop_ms <= %d", args.Stop))
	}
	if args.HasData != nil {
		whereParts = append(whereParts, fmt.Sprintf("has_data = %v", *args.HasData))
	}
	whereClause := strings.Join(whereParts, " AND ")

	countSQL := fmt.Sprintf(`SELECT count(*) FROM (
  SELECT * FROM sranges_q LATEST BY sid, tbl, timeframe, start_ms WHERE %s
) WHERE coalesce(is_deleted, false) = false AND %s
`, keyWhereClause, whereClause)
	var total int64
	if err := q.DB.QueryRow(ctx, countSQL).Scan(&total); err != nil {
		return nil, 0, storage.NewDbErr(core.ErrDbReadFail, err)
	}

	limit := 100
	if args.Limit > 0 {
		limit = args.Limit
	}
	dataSQL := fmt.Sprintf(`SELECT sid, tbl, timeframe, start_ms, stop_ms, has_data
FROM (
  SELECT sid, tbl, timeframe, start_ms, stop_ms, has_data, is_deleted
  FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms
  WHERE %s
)
WHERE coalesce(is_deleted, false) = false AND %s
ORDER BY start_ms DESC`, keyWhereClause, whereClause)
	if args.Offset > 0 {
		dataSQL += fmt.Sprintf(" OFFSET %d", args.Offset)
	}
	dataSQL += fmt.Sprintf(" LIMIT %d", limit)

	rows, err := q.DB.Query(ctx, dataSQL)
	if err != nil {
		return nil, 0, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	defer rows.Close()

	var out []*orm.SRange
	for rows.Next() {
		var r orm.SRange
		if err := rows.Scan(&r.Sid, &r.Table, &r.Timeframe, &r.StartMs, &r.StopMs, &r.HasData); err != nil {
			return nil, 0, storage.NewDbErr(core.ErrDbReadFail, err)
		}
		out = append(out, &r)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return out, total, nil
}

func (q Store) ListSRangesBySid(ctx context.Context, sid int32) ([]*orm.SRange, error) {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "sranges_q")
	if lockErr != nil {
		return nil, lockErr
	}
	defer unlock()
	rows, err := q.DB.Query(ctx, q.SeriesBackend().SRangesBySidSQL(), sid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*orm.SRange
	for rows.Next() {
		var r orm.SRange
		if err := rows.Scan(&r.Sid, &r.Table, &r.Timeframe, &r.StartMs, &r.StopMs, &r.HasData); err != nil {
			return nil, err
		}
		out = append(out, &r)
	}
	return out, rows.Err()
}

// barTablesPredicate matches the sranges rows of the bar tables of every family: the kline source. It is an
// explicit list, so no other table sharing the prefix is classified as bars on either backend.
func barTablesPredicate(column string) string {
	tables := orm.StoredBarTables()
	quoted := make([]string, len(tables))
	for i, table := range tables {
		quoted[i] = "'" + strings.ReplaceAll(table, "'", "''") + "'"
	}
	return column + " IN (" + strings.Join(quoted, ",") + ")"
}
