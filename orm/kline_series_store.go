package orm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/jackc/pgx/v5"
)

type KLineSeriesStore struct {
	Info     *SeriesInfo
	Storage  *Storage
	explicit bool
}

func NewKLineSeriesStore(info *SeriesInfo) *KLineSeriesStore {
	return &KLineSeriesStore{Info: info}
}

// NewKLineSeriesStoreWithStorage binds series persistence to one database
// identity. The legacy constructor remains available for callers that still
// use the package-level ORM setup.
func NewKLineSeriesStoreWithStorage(info *SeriesInfo, storage *Storage) *KLineSeriesStore {
	return &KLineSeriesStore{Info: info, Storage: storage, explicit: true}
}

// NewKLineSeriesInfo describes extension columns of the bar tables. Its binding is marked PerFamily: Table is the
// bar table of the default family, and every operation resolves the table of the target instrument's bar family
// (bar_<family>_<tf>), so a column written for a stock exists on bar_stock_<tf> only.
func NewKLineSeriesInfo(name, timeFrame string, fields []SeriesField) *SeriesInfo {
	return &SeriesInfo{
		Name:      name,
		TimeFrame: timeFrame,
		Binding: SeriesBinding{
			Table:     BarFamilyFor("", "").Table(timeFrame),
			PerFamily: true,
			SIDColumn: "sid",
			Fields:    fields,
		},
	}
}

// Ensure adds the extension columns to the bar table of every family that does not already define a column of
// that name (a family column needs no extension). Write ensures the target's family table by itself, so Ensure
// is only needed to make the columns readable for instruments that were never written.
func (s *KLineSeriesStore) Ensure(ctx context.Context) *errs.Error {
	if ctx == nil {
		ctx = context.Background()
	}
	info := s.info()
	if err := validateKLineSeriesInfo(info); err != nil {
		return err
	}
	q, release, err := s.session(ctx)
	if err != nil {
		return err
	}
	defer release()
	return s.ensureAll(ctx, q)
}

func (s *KLineSeriesStore) ensureAll(ctx context.Context, q *Queries) *errs.Error {
	info := s.info()
	if !isKLineSeriesBinding(info, normalizedSeriesBinding(info.Binding)) {
		return s.ensureTable(ctx, q, resolveKLineSeriesBindingForBackend(info, q.isQuestDB()))
	}
	for _, fam := range barFamilies {
		binding := resolveBarSeriesBinding(info, fam, q.isQuestDB())
		fields := make([]SeriesField, 0, len(binding.Fields))
		for _, field := range binding.Fields {
			if !fam.Has(field.Name) {
				fields = append(fields, field)
			}
		}
		binding.Fields = fields
		if err := s.ensureTable(ctx, q, binding); err != nil {
			return err
		}
	}
	return nil
}

// EnsureFor adds the extension columns to the bar table of the target's family only.
func (s *KLineSeriesStore) EnsureFor(ctx context.Context, target *Instrument) *errs.Error {
	if ctx == nil {
		ctx = context.Background()
	}
	info := s.info()
	if err := validateKLineSeriesTarget(info, target); err != nil {
		return err
	}
	q, release, err := s.session(ctx)
	if err != nil {
		return err
	}
	defer release()
	return s.ensureTable(ctx, q, resolveBarSeriesBinding(info, target.BarFamily(), q.isQuestDB()))
}

func (s *KLineSeriesStore) ensureTable(ctx context.Context, q *Queries, binding SeriesBinding) *errs.Error {
	if len(binding.Fields) == 0 {
		return nil
	}
	unlock, lockErr := q.tableReadLock(ctx, binding.Table)
	if lockErr != nil {
		return NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	return s.ensureLocked(ctx, q, binding)
}

// ensureLocked adds the missing extension columns. On QuestDB the existing columns are read first: ADD COLUMN IF
// NOT EXISTS of a column a WAL table already has is rejected as a no-op statement instead of being ignored.
func (s *KLineSeriesStore) ensureLocked(ctx context.Context, q *Queries, binding SeriesBinding) *errs.Error {
	existing := map[string]bool{}
	if q.isQuestDB() && len(binding.Fields) > 0 {
		columns, err_ := queryQuestTableColumns(ctx, q, binding.Table)
		if err_ != nil {
			return NewDbErr(core.ErrDbReadFail, err_)
		}
		for _, column := range columns {
			existing[column.Name] = true
		}
	}
	for _, field := range binding.Fields {
		if existing[field.Name] {
			continue
		}
		if _, err_ := q.db.Exec(ctx, buildKLineSeriesAddColumnSQLForBackend(binding.Table, field, q.isQuestDB())); err_ != nil {
			if shouldIgnoreKLineSeriesAddColumnErrorForBackend(err_, q.isQuestDB()) {
				continue
			}
			return NewDbErr(core.ErrDbExecFail, err_)
		}
	}
	return nil
}

func (s *KLineSeriesStore) Write(ctx context.Context, target *Instrument, rows []*DataRecord) *errs.Error {
	if len(rows) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if target == nil || target.ID <= 0 {
		return errs.NewMsg(core.ErrBadConfig, "kline series target exsymbol is required")
	}
	info := s.info()
	if err := validateKLineSeriesTarget(info, target); err != nil {
		return err
	}
	items, err := normalizeKLineSeriesRows(target.ID, rows)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	q, release, err := s.session(ctx)
	if err != nil {
		return err
	}
	defer release()
	binding := resolveBarSeriesBinding(info, target.BarFamily(), q.isQuestDB())
	unlock, lockErr := q.tableReadLock(ctx, binding.Table)
	if lockErr != nil {
		return NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	if err := s.ensureLocked(ctx, q, binding); err != nil {
		return err
	}

	sqlText := buildKLineSeriesUpdateSQL(binding)
	for _, row := range items {
		args := make([]any, 0, len(binding.Fields)+2)
		for _, field := range binding.Fields {
			val := row.Values[field.Name]
			normVal, err_ := normalizeSeriesFieldValue(field.Type, val)
			if err_ != nil {
				return errs.NewMsg(core.ErrBadConfig, "kline series row field %q invalid: %v", field.Name, err_)
			}
			args = append(args, normVal)
		}
		args = append(args, row.Sid, kLineSeriesTimeArgForBackend(binding.TimeColumn, row.TimeMS, q.isQuestDB()))
		tag, err_ := q.db.Exec(ctx, sqlText, args...)
		if err_ != nil {
			return NewDbErr(core.ErrDbExecFail, err_)
		}
		if tag.RowsAffected() == 0 {
			return errs.NewMsg(core.ErrDbExecFail, "kline series target row not found table=%s sid=%d timeframe=%s time_ms=%d",
				binding.Table, row.Sid, info.TimeFrame, row.TimeMS)
		}
	}
	if q.isQuestDB() {
		last := items[len(items)-1]
		if err := waitForQuestBarSeriesVisible(ctx, q, info, binding, last); err != nil {
			return err
		}
	}
	return nil
}

func (s *KLineSeriesStore) Read(ctx context.Context, target *Instrument, startMS, endMS int64, limit int) ([]*DataSeries, *errs.Error) {
	if startMS >= endMS {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if target == nil || target.ID <= 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "kline series target exsymbol is required")
	}
	if err := validateKLineSeriesTarget(s.info(), target); err != nil {
		return nil, err
	}
	return s.readRaw(ctx, target, startMS, endMS, limit)
}

func (s *KLineSeriesStore) readRaw(ctx context.Context, target *Instrument, startMS, endMS int64, limit int) ([]*DataSeries, *errs.Error) {
	info := s.info()
	if err := validateKLineSeriesTarget(info, target); err != nil {
		return nil, err
	}
	q, release, err := s.session(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	binding := resolveBarSeriesBinding(info, target.BarFamily(), q.isQuestDB())
	unlock, lockErr := q.tableReadLock(ctx, binding.Table)
	if lockErr != nil {
		return nil, NewDbErr(core.ErrDbReadFail, lockErr)
	}
	defer unlock()
	timeExpr := quoteIdent(binding.TimeColumn)
	startArg, endArg := any(startMS), any(endMS)
	var covered []MSRange
	if q.isQuestDB() {
		timeExpr = fmt.Sprintf("cast(%s as long)/1000", quoteIdent(binding.TimeColumn))
		startArg = startMS * 1000
		endArg = endMS * 1000
		var err_ error
		covered, err_ = q.getCoveredRanges(ctx, target.ID, binding.Table, info.TimeFrame, startMS, endMS)
		if err_ != nil {
			return nil, NewDbErr(core.ErrDbReadFail, err_)
		}
		if len(covered) == 0 {
			return nil, nil
		}
	}
	selectCols := []string{quoteIdent(binding.SIDColumn), timeExpr}
	for _, field := range binding.Fields {
		colExpr := quoteIdent(field.Name)
		if !q.isQuestDB() && field.Type == "json" {
			colExpr = fmt.Sprintf("%s::text", colExpr)
		}
		selectCols = append(selectCols, colExpr)
	}
	timeFilter := fmt.Sprintf("%s >= $2 AND %s < $3", quoteIdent(binding.TimeColumn), quoteIdent(binding.TimeColumn))
	if q.isQuestDB() {
		timeFilter = fmt.Sprintf("cast(%s as long) >= $2 AND cast(%s as long) < $3",
			quoteIdent(binding.TimeColumn), quoteIdent(binding.TimeColumn))
	}
	sqlText := fmt.Sprintf("SELECT %s FROM %s WHERE %s = $1 AND %s ORDER BY %s",
		strings.Join(selectCols, ", "),
		quoteIdent(binding.Table),
		quoteIdent(binding.SIDColumn),
		timeFilter,
		quoteIdent(binding.TimeColumn),
	)
	args := []any{target.ID, startArg, endArg}
	if limit > 0 && !q.isQuestDB() {
		sqlText += " LIMIT $4"
		args = append(args, limit)
	}
	dbRows, err_ := q.db.Query(ctx, sqlText, args...)
	if err_ != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err_)
	}
	defer dbRows.Close()

	tfMS := int64(utils2.TFToSecs(info.TimeFrame)) * 1000
	cal := q.calendarOf(target)
	source := NormalizeSeriesSource(info.Name)
	out := make([]*DataSeries, 0)
	byteCounter := SeriesByteCounter{Limit: SeriesReadByteLimit(ctx)}
	for dbRows.Next() {
		rec, err_ := scanKLineSeriesRecord(dbRows, binding.Fields)
		if err_ != nil {
			return nil, NewDbErr(core.ErrDbReadFail, err_)
		}
		if len(rec.Values) == 0 {
			continue
		}
		if q.isQuestDB() && !seriesRangeCovered(rec.TimeMS, covered) {
			continue
		}
		row := &DataSeries{
			Source:    source,
			Sid:       rec.Sid,
			TimeMS:    rec.TimeMS,
			EndMS:     cal.BarEnd(tfMS, rec.TimeMS),
			TimeFrame: info.TimeFrame,
			Closed:    true,
			Values:    rec.Values,
			Ins:       target,
		}
		if err := byteCounter.AddSeries(row); err != nil {
			return nil, NewDbErr(core.ErrDbReadFail, err)
		}
		out = append(out, row)
		if q.isQuestDB() && limit > 0 && len(out) >= limit {
			break
		}
	}
	if err_ := dbRows.Err(); err_ != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err_)
	}
	return out, nil
}

func (s *KLineSeriesStore) info() *SeriesInfo {
	if s == nil {
		return nil
	}
	return s.Info
}

func (s *KLineSeriesStore) session(ctx context.Context) (*Queries, func(), *errs.Error) {
	if s != nil && s.explicit && s.Storage == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "kline series store storage is required")
	}
	if s != nil && s.Storage != nil {
		q, conn, err := s.Storage.Conn(ctx)
		if err != nil {
			return nil, nil, err
		}
		return q, conn.Release, nil
	}
	q, conn, err := Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	return q, conn.Release, nil
}

func validateKLineSeriesInfo(info *SeriesInfo) *errs.Error {
	if info == nil {
		return errs.NewMsg(core.ErrBadConfig, "kline series info is required")
	}
	if info.Name == "" {
		return errs.NewMsg(core.ErrBadConfig, "kline series name is required")
	}
	if info.TimeFrame == "" {
		return errs.NewMsg(core.ErrBadConfig, "kline series timeframe is required")
	}
	if utils2.TFToSecs(info.TimeFrame) <= 0 {
		return errs.NewMsg(core.ErrBadConfig, "kline series timeframe %q is invalid", info.TimeFrame)
	}
	binding := resolveKLineSeriesBinding(info)
	if binding.Table == "" || binding.SIDColumn == "" {
		return errs.NewMsg(core.ErrBadConfig, "kline series binding must define table/time/sid columns")
	}
	if binding.TimeColumn == "" && !isKLineSeriesBinding(info, binding) {
		return errs.NewMsg(core.ErrBadConfig, "kline series binding must define table/time/sid columns")
	}
	if binding.EndColumn != "" {
		return errs.NewMsg(core.ErrBadConfig, "kline series binding must not define an end column")
	}
	if len(binding.Fields) == 0 {
		return errs.NewMsg(core.ErrBadConfig, "kline series fields are required")
	}
	seen := map[string]bool{
		binding.SIDColumn:  true,
		binding.TimeColumn: true,
		"ts":               true,
		"time":             true,
	}
	if isKLineSeriesBinding(info, binding) {
		// The OHLCV core is a column of every family; the other family columns are checked per target
		// (validateKLineSeriesTarget), because they differ between the families.
		for i := range ohlcvBarFields {
			seen[ohlcvBarFields[i].Name] = true
		}
	}
	for _, field := range binding.Fields {
		if field.Name == "" {
			return errs.NewMsg(core.ErrBadConfig, "kline series field name is required")
		}
		if seen[field.Name] {
			return errs.NewMsg(core.ErrBadConfig, "kline series field %q conflicts with an existing table column", field.Name)
		}
		seen[field.Name] = true
		switch field.Type {
		case "float", "int", "string", "bool", "json":
		default:
			return errs.NewMsg(core.ErrBadConfig, "unsupported kline series field type %q", field.Type)
		}
	}
	return nil
}

// validateKLineSeriesTarget is validateKLineSeriesInfo for an operation on one instrument: an extension field must
// not be a column of the target's bar family.
func validateKLineSeriesTarget(info *SeriesInfo, target *Instrument) *errs.Error {
	if err := validateKLineSeriesInfo(info); err != nil {
		return err
	}
	binding := normalizedSeriesBinding(info.Binding)
	if !isKLineSeriesBinding(info, binding) {
		return nil
	}
	fam := target.BarFamily()
	for _, field := range binding.Fields {
		if fam.Has(field.Name) {
			return errs.NewMsg(core.ErrBadConfig, "kline series field %q conflicts with an existing table column of %s",
				field.Name, fam.Table(info.TimeFrame))
		}
	}
	return nil
}

func normalizeKLineSeriesRows(sid int32, rows []*DataRecord) ([]*DataRecord, *errs.Error) {
	if sid <= 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "kline series target sid is required")
	}
	items := make([]*DataRecord, 0, len(rows))
	for _, row := range rows {
		if row == nil {
			continue
		}
		cp := *row
		if cp.Sid == 0 {
			cp.Sid = sid
		}
		if cp.Sid != sid {
			return nil, errs.NewMsg(core.ErrBadConfig, "kline series row sid %d does not match target sid %d", cp.Sid, sid)
		}
		items = append(items, &cp)
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].TimeMS < items[j].TimeMS
	})
	return items, nil
}

func KLineSeriesTimeColumn() string {
	return KLineSeriesTimeColumnForBackend(IsQuestDB)
}

func KLineSeriesTimeColumnForBackend(questDB bool) string {
	if questDB {
		return "ts"
	}
	return "time"
}

func resolveKLineSeriesBinding(info *SeriesInfo) SeriesBinding {
	return resolveKLineSeriesBindingForBackend(info, IsQuestDB)
}

func resolveKLineSeriesBindingForBackend(info *SeriesInfo, questDB bool) SeriesBinding {
	if info == nil {
		return SeriesBinding{}
	}
	binding := normalizedSeriesBinding(info.Binding)
	if isKLineSeriesBinding(info, binding) {
		binding.TimeColumn = KLineSeriesTimeColumnForBackend(questDB)
	}
	return binding
}

// resolveBarSeriesBinding is the binding of a kline extension series on the bar table of one family; a series
// bound to another table keeps its own binding.
func resolveBarSeriesBinding(info *SeriesInfo, fam *BarFamily, questDB bool) SeriesBinding {
	binding := resolveKLineSeriesBindingForBackend(info, questDB)
	if info != nil && fam != nil && isKLineSeriesBinding(info, normalizedSeriesBinding(info.Binding)) {
		binding.Table = fam.Table(info.TimeFrame)
	}
	return binding
}

// isKLineSeriesBinding reports a series bound to the kline source (the bar table of the target's family).
func isKLineSeriesBinding(info *SeriesInfo, binding SeriesBinding) bool {
	return info != nil && binding.PerFamily
}

func kLineSeriesTimeArg(timeColumn string, timeMS int64) any {
	return kLineSeriesTimeArgForBackend(timeColumn, timeMS, IsQuestDB)
}

func kLineSeriesTimeArgForBackend(timeColumn string, timeMS int64, questDB bool) any {
	if questDB {
		return time.UnixMilli(timeMS).UTC()
	}
	return timeMS
}

func buildKLineSeriesAddColumnSQL(table string, field SeriesField) string {
	return buildKLineSeriesAddColumnSQLForBackend(table, field, IsQuestDB)
}

func buildKLineSeriesAddColumnSQLForBackend(table string, field SeriesField, questDB bool) string {
	return fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s",
		quoteIdent(table),
		quoteIdent(field.Name),
		seriesSQLTypeForBackend(field.Type, questDB),
	)
}

func shouldIgnoreKLineSeriesAddColumnError(err error) bool {
	return shouldIgnoreKLineSeriesAddColumnErrorForBackend(err, IsQuestDB)
}

func shouldIgnoreKLineSeriesAddColumnErrorForBackend(err error, questDB bool) bool {
	return questDB && (isQuestDuplicateColumnErr(err) || isQuestAddColumnNoopErr(err))
}

// isQuestAddColumnNoopErr reports QuestDB's answer to ADD COLUMN IF NOT EXISTS of an existing column on a WAL
// table (a concurrent writer added it between the column check and the statement).
func isQuestAddColumnNoopErr(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "statement is either no-op")
}

func buildKLineSeriesUpdateSQL(binding SeriesBinding) string {
	assigns := make([]string, 0, len(binding.Fields))
	for idx, field := range binding.Fields {
		assigns = append(assigns, fmt.Sprintf("%s = $%d", quoteIdent(field.Name), idx+1))
	}
	sidArg := len(binding.Fields) + 1
	timeArg := len(binding.Fields) + 2
	return fmt.Sprintf("UPDATE %s SET %s WHERE %s = $%d AND %s = $%d",
		quoteIdent(binding.Table),
		strings.Join(assigns, ", "),
		quoteIdent(binding.SIDColumn),
		sidArg,
		quoteIdent(binding.TimeColumn),
		timeArg,
	)
}

func scanKLineSeriesRecord(rows rowScanner, fields []SeriesField) (*DataRecord, error) {
	rec := &DataRecord{Values: make(map[string]any, len(fields))}
	targets := make([]any, 0, 2+len(fields))
	targets = append(targets, &rec.Sid, &rec.TimeMS)
	fieldTargets := make([]any, len(fields))
	for i, field := range fields {
		rec.Values[field.Name] = nil
		switch field.Type {
		case "float":
			var val sql.NullFloat64
			fieldTargets[i] = &val
		case "int":
			var val sql.NullInt64
			fieldTargets[i] = &val
		case "string", "json":
			var val sql.NullString
			fieldTargets[i] = &val
		case "bool":
			var val sql.NullBool
			fieldTargets[i] = &val
		default:
			return nil, fmt.Errorf("unsupported series field type %q", field.Type)
		}
		targets = append(targets, fieldTargets[i])
	}
	if err := rows.Scan(targets...); err != nil {
		return nil, err
	}
	for i, field := range fields {
		switch field.Type {
		case "float":
			if val := fieldTargets[i].(*sql.NullFloat64); val.Valid {
				rec.Values[field.Name] = val.Float64
			}
		case "int":
			if val := fieldTargets[i].(*sql.NullInt64); val.Valid {
				rec.Values[field.Name] = val.Int64
			}
		case "string", "json":
			if val := fieldTargets[i].(*sql.NullString); val.Valid {
				rec.Values[field.Name] = val.String
			}
		case "bool":
			if val := fieldTargets[i].(*sql.NullBool); val.Valid {
				rec.Values[field.Name] = val.Bool
			}
		}
	}
	return rec, nil
}

// waitForQuestKLineSeriesVisible waits for an extension write on the bar table of the row's instrument (resolved
// through the query's catalog; an unknown instrument is stored in the default family).
func waitForQuestKLineSeriesVisible(ctx context.Context, q *Queries, info *SeriesInfo, row *DataRecord) *errs.Error {
	if info == nil || row == nil {
		return nil
	}
	return waitForQuestBarSeriesVisible(ctx, q, info, resolveBarSeriesBinding(info, q.barFamilyOf(row.Sid), q.isQuestDB()), row)
}

func waitForQuestBarSeriesVisible(ctx context.Context, q *Queries, info *SeriesInfo, binding SeriesBinding, row *DataRecord) *errs.Error {
	if info == nil || row == nil {
		return nil
	}
	if len(binding.Fields) == 0 {
		return nil
	}
	want := make(map[string]any, len(binding.Fields))
	for _, field := range binding.Fields {
		normVal, err := normalizeSeriesFieldValue(field.Type, row.Values[field.Name])
		if err != nil {
			return errs.NewMsg(core.ErrBadConfig, "kline series row field %q invalid: %v", field.Name, err)
		}
		want[field.Name] = normVal
	}
	selectCols := []string{quoteIdent(binding.SIDColumn), fmt.Sprintf("cast(%s as long)/1000", quoteIdent(binding.TimeColumn))}
	for _, field := range binding.Fields {
		selectCols = append(selectCols, quoteIdent(field.Name))
	}
	sqlText := fmt.Sprintf("SELECT %s FROM %s WHERE %s = $1 AND %s = $2",
		strings.Join(selectCols, ", "),
		quoteIdent(binding.Table),
		quoteIdent(binding.SIDColumn),
		quoteIdent(binding.TimeColumn),
	)
	visible, err := waitForQuestCondition(ctx, 5*time.Second, questReadAfterWritePollInterval, func() (bool, error) {
		got, err_ := scanKLineSeriesRecord(q.db.QueryRow(ctx, sqlText, row.Sid, time.UnixMilli(row.TimeMS).UTC()), binding.Fields)
		if err_ != nil {
			// A column added just before the write is unknown to readers until the WAL applies the ALTER.
			if errors.Is(err_, pgx.ErrNoRows) || isQuestColumnNotVisibleErr(err_) {
				return false, nil
			}
			return false, err_
		}
		return got.Sid == row.Sid && got.TimeMS == row.TimeMS && reflect.DeepEqual(got.Values, want), nil
	})
	if err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	if visible {
		return nil
	}
	return errs.NewMsg(core.ErrDbReadFail, "questdb kline series row not visible in time: table=%s sid=%d time_ms=%d",
		binding.Table, row.Sid, row.TimeMS)
}

// isQuestColumnNotVisibleErr reports a read that names a column the WAL apply job has not yet added to the
// table readers see: the ALTER was accepted, its effect is not visible yet.
func isQuestColumnNotVisibleErr(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "invalid column")
}
