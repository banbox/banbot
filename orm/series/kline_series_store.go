package series

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"

	utils2 "github.com/banbox/banexg/utils"
)

type KLineSeriesStore struct {
	Info    *orm.SeriesInfo
	Storage *ormStorage.Storage
}

// NewKLineSeriesStoreWithStorage binds series persistence to one database identity.
func NewKLineSeriesStoreWithStorage(info *orm.SeriesInfo, storage *ormStorage.Storage) *KLineSeriesStore {
	return &KLineSeriesStore{Info: info, Storage: storage}
}

// NewKLineSeriesInfo describes extension columns of the bar tables. Its binding is marked PerFamily: Table is the
// bar table of the default family, and every operation resolves the table of the target instrument's bar family
// (bar_<family>_<tf>), so a column written for a stock exists on bar_stock_<tf> only.
func NewKLineSeriesInfo(name, timeFrame string, fields []orm.SeriesField) *orm.SeriesInfo {
	return &orm.SeriesInfo{
		Name:      name,
		TimeFrame: timeFrame,
		Binding: orm.SeriesBinding{
			Table:     orm.BarFamilyFor("", "").Table(timeFrame),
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

func (s *KLineSeriesStore) ensureAll(ctx context.Context, q *ormStorage.Queries) *errs.Error {
	info := s.info()
	if !isKLineSeriesBinding(info, orm.NormalizedSeriesBinding(info.Binding)) {
		return s.ensureTable(ctx, q, resolveKLineSeriesBinding(info, On(q).SeriesBackend()))
	}
	for _, fam := range orm.BarFamilyList {
		binding := resolveBarSeriesBinding(info, fam, On(q).SeriesBackend())
		fields := make([]orm.SeriesField, 0, len(binding.Fields))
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
func (s *KLineSeriesStore) EnsureFor(ctx context.Context, target *orm.Instrument) *errs.Error {
	info := s.info()
	if err := validateKLineSeriesTarget(info, target); err != nil {
		return err
	}
	q, release, err := s.session(ctx)
	if err != nil {
		return err
	}
	defer release()
	return s.ensureTable(ctx, q, resolveBarSeriesBinding(info, target.BarFamily(), On(q).SeriesBackend()))
}

func (s *KLineSeriesStore) ensureTable(ctx context.Context, q *ormStorage.Queries, binding orm.SeriesBinding) *errs.Error {
	if len(binding.Fields) == 0 {
		return nil
	}
	unlock, lockErr := q.TableReadLock(ctx, binding.Table)
	if lockErr != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	return s.ensureLocked(ctx, q, binding)
}

// ensureLocked adds the missing extension columns. On QuestDB the existing columns are read first: ADD COLUMN IF
// NOT EXISTS of a column a WAL table already has is rejected as a no-op statement instead of being ignored.
func (s *KLineSeriesStore) ensureLocked(ctx context.Context, q *ormStorage.Queries, binding orm.SeriesBinding) *errs.Error {
	be := On(q).SeriesBackend()
	existing := map[string]bool{}
	if len(binding.Fields) > 0 {
		var err_ error
		existing, err_ = be.ExistingColumns(ctx, q, binding.Table)
		if err_ != nil {
			return ormStorage.NewDbErr(core.ErrDbReadFail, err_)
		}
	}
	for _, field := range binding.Fields {
		if existing[field.Name] {
			continue
		}
		if _, err_ := q.DB.Exec(ctx, be.AddColumnSQL(binding.Table, field)); err_ != nil {
			if be.IgnoreAddColumnError(err_) {
				continue
			}
			return ormStorage.NewDbErr(core.ErrDbExecFail, err_)
		}
	}
	return nil
}

func (s *KLineSeriesStore) Write(ctx context.Context, target *orm.Instrument, rows []*orm.DataRecord) *errs.Error {
	if len(rows) == 0 {
		return nil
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
	binding := resolveBarSeriesBinding(info, target.BarFamily(), On(q).SeriesBackend())
	unlock, lockErr := q.TableReadLock(ctx, binding.Table)
	if lockErr != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	if err := s.ensureLocked(ctx, q, binding); err != nil {
		return err
	}

	be := On(q).SeriesBackend()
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
		args = append(args, row.Sid, be.SeriesTimeArg(row.TimeMS))
		tag, err_ := q.DB.Exec(ctx, sqlText, args...)
		if err_ != nil {
			return ormStorage.NewDbErr(core.ErrDbExecFail, err_)
		}
		if tag.RowsAffected() == 0 {
			return orm.DBErrorf(orm.ErrNotFound, core.ErrDbExecFail, "kline series target row not found table=%s sid=%d timeframe=%s time_ms=%d",
				binding.Table, row.Sid, info.TimeFrame, row.TimeMS)
		}
	}
	return be.AwaitBarSeries(ctx, q, info, binding, items[len(items)-1])
}

func (s *KLineSeriesStore) Read(ctx context.Context, target *orm.Instrument, startMS, endMS int64, limit int) ([]*orm.DataSeries, *errs.Error) {
	if startMS >= endMS {
		return nil, nil
	}
	if target == nil || target.ID <= 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "kline series target exsymbol is required")
	}
	if err := validateKLineSeriesTarget(s.info(), target); err != nil {
		return nil, err
	}
	return s.readRaw(ctx, target, startMS, endMS, limit)
}

func (s *KLineSeriesStore) readRaw(ctx context.Context, target *orm.Instrument, startMS, endMS int64, limit int) ([]*orm.DataSeries, *errs.Error) {
	info := s.info()
	if err := validateKLineSeriesTarget(info, target); err != nil {
		return nil, err
	}
	q, release, err := s.session(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	binding := resolveBarSeriesBinding(info, target.BarFamily(), On(q).SeriesBackend())
	unlock, lockErr := q.TableReadLock(ctx, binding.Table)
	if lockErr != nil {
		return nil, ormStorage.NewDbErr(core.ErrDbReadFail, lockErr)
	}
	defer unlock()
	be := On(q).SeriesBackend()
	covered, hasCover, err_ := be.SeriesCoverage(ctx, q, target.ID, binding.Table, info.TimeFrame, startMS, endMS)
	if err_ != nil {
		return nil, ormStorage.NewDbErr(core.ErrDbReadFail, err_)
	}
	if !hasCover {
		return nil, nil
	}
	sqlText := seriesRangeSQL(be, binding, false, limit)
	dbRows, err_ := q.DB.Query(ctx, sqlText, seriesRangeArgs(be, target.ID, startMS, endMS, limit)...)
	if err_ != nil {
		return nil, ormStorage.NewDbErr(core.ErrDbReadFail, err_)
	}
	defer dbRows.Close()

	tfMS := int64(utils2.TFToSecs(info.TimeFrame)) * 1000
	cal := catalog.On(q).CalendarOf(target)
	source := orm.NormalizeSeriesSource(info.Name)
	out := make([]*orm.DataSeries, 0)
	clientLimit := limit > 0 && !be.PushLimit()
	byteCounter := orm.SeriesByteCounter{Limit: orm.SeriesReadByteLimit(ctx)}
	for dbRows.Next() {
		rec, err_ := scanKLineSeriesRecord(dbRows, binding.Fields)
		if err_ != nil {
			return nil, ormStorage.NewDbErr(core.ErrDbReadFail, err_)
		}
		if len(rec.Values) == 0 {
			continue
		}
		if covered != nil && !seriesRangeCovered(rec.TimeMS, covered) {
			continue
		}
		row := &orm.DataSeries{
			Source:    source,
			Sid:       rec.Sid,
			TimeMS:    rec.TimeMS,
			EndMS:     cal.Bind(tfMS).BarEnd(rec.TimeMS),
			TimeFrame: info.TimeFrame,
			Closed:    true,
			Values:    rec.Values,
			Ins:       target,
		}
		if err := byteCounter.AddSeries(row); err != nil {
			return nil, ormStorage.NewDbErr(core.ErrDbReadFail, err)
		}
		out = append(out, row)
		if clientLimit && len(out) >= limit {
			break
		}
	}
	if err_ := dbRows.Err(); err_ != nil {
		return nil, ormStorage.NewDbErr(core.ErrDbReadFail, err_)
	}
	return out, nil
}

func (s *KLineSeriesStore) info() *orm.SeriesInfo {
	if s == nil {
		return nil
	}
	return s.Info
}

func (s *KLineSeriesStore) session(ctx context.Context) (*ormStorage.Queries, func(), *errs.Error) {
	if s == nil || s.Storage == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "kline series store storage is required")
	}
	q, conn, err := s.Storage.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	return q, conn.Release, nil
}

func validateKLineSeriesInfo(info *orm.SeriesInfo) *errs.Error {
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
	binding := orm.NormalizedSeriesBinding(info.Binding)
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
		for i := range orm.OhlcvBarFields {
			seen[orm.OhlcvBarFields[i].Name] = true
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
func validateKLineSeriesTarget(info *orm.SeriesInfo, target *orm.Instrument) *errs.Error {
	if err := validateKLineSeriesInfo(info); err != nil {
		return err
	}
	binding := orm.NormalizedSeriesBinding(info.Binding)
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

func normalizeKLineSeriesRows(sid int32, rows []*orm.DataRecord) ([]*orm.DataRecord, *errs.Error) {
	if sid <= 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "kline series target sid is required")
	}
	items := make([]*orm.DataRecord, 0, len(rows))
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

// KLineSeriesTimeColumn is the time column of the bar tables of a storage: ts on QuestDB, time on TimescaleDB.
func KLineSeriesTimeColumn(questDB bool) string {
	if questDB {
		return "ts"
	}
	return "time"
}

func resolveKLineSeriesBinding(info *orm.SeriesInfo, d SeriesDialect) orm.SeriesBinding {
	if info == nil {
		return orm.SeriesBinding{}
	}
	binding := orm.NormalizedSeriesBinding(info.Binding)
	if isKLineSeriesBinding(info, binding) {
		binding.TimeColumn = d.BarTimeColumn()
	}
	return binding
}

// resolveBarSeriesBinding is the binding of a kline extension series on the bar table of one family; a series
// bound to another table keeps its own binding.
func resolveBarSeriesBinding(info *orm.SeriesInfo, fam *orm.BarFamily, d SeriesDialect) orm.SeriesBinding {
	binding := resolveKLineSeriesBinding(info, d)
	if info != nil && fam != nil && isKLineSeriesBinding(info, orm.NormalizedSeriesBinding(info.Binding)) {
		binding.Table = fam.Table(info.TimeFrame)
	}
	return binding
}

// isKLineSeriesBinding reports a series bound to the kline source (the bar table of the target's family).
func isKLineSeriesBinding(info *orm.SeriesInfo, binding orm.SeriesBinding) bool {
	return info != nil && binding.PerFamily
}

// isQuestAddColumnNoopErr reports QuestDB's answer to ADD COLUMN IF NOT EXISTS of an existing column on a WAL
// table (a concurrent writer added it between the column check and the statement).
func isQuestAddColumnNoopErr(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "statement is either no-op")
}

func buildKLineSeriesUpdateSQL(binding orm.SeriesBinding) string {
	assigns := make([]string, 0, len(binding.Fields))
	for idx, field := range binding.Fields {
		assigns = append(assigns, fmt.Sprintf("%s = $%d", ormStorage.QuoteIdent(field.Name), idx+1))
	}
	sidArg := len(binding.Fields) + 1
	timeArg := len(binding.Fields) + 2
	return fmt.Sprintf("UPDATE %s SET %s WHERE %s = $%d AND %s = $%d",
		ormStorage.QuoteIdent(binding.Table),
		strings.Join(assigns, ", "),
		ormStorage.QuoteIdent(binding.SIDColumn),
		sidArg,
		ormStorage.QuoteIdent(binding.TimeColumn),
		timeArg,
	)
}

func scanKLineSeriesRecord(rows orm.RowScanner, fields []orm.SeriesField) (*orm.DataRecord, error) {
	rec := &orm.DataRecord{Values: make(map[string]any, len(fields))}
	if err := scanRecordFields(rows, rec, []any{&rec.Sid, &rec.TimeMS}, fields); err != nil {
		return nil, err
	}
	return rec, nil
}

// scanRecordFields scans one row of lead columns (the record's key columns) followed by the series fields into
// rec.Values: each field is read through a nullable type of its declared kind and a NULL stays a nil value.
func scanRecordFields(rows orm.RowScanner, rec *orm.DataRecord, lead []any, fields []orm.SeriesField) error {
	targets := make([]any, 0, len(lead)+len(fields))
	targets = append(targets, lead...)
	fieldTargets := make([]any, len(fields))
	for i, field := range fields {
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
			return fmt.Errorf("unsupported series field type %q", field.Type)
		}
		targets = append(targets, fieldTargets[i])
	}
	if err := rows.Scan(targets...); err != nil {
		return err
	}
	for i, field := range fields {
		rec.Values[field.Name] = nil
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
	return nil
}

// waitForQuestKLineSeriesVisible waits for an extension write on the bar table of the row's instrument (resolved
// through the query's catalog; an unknown instrument is stored in the default family).
func waitForQuestKLineSeriesVisible(ctx context.Context, q *ormStorage.Queries, info *orm.SeriesInfo, row *orm.DataRecord) *errs.Error {
	if info == nil || row == nil {
		return nil
	}
	return waitForQuestBarSeriesVisible(ctx, q, info, resolveBarSeriesBinding(info, On(q).BarFamilyOf(row.Sid), On(q).SeriesBackend()), row)
}

func waitForQuestBarSeriesVisible(ctx context.Context, q *ormStorage.Queries, info *orm.SeriesInfo, binding orm.SeriesBinding, row *orm.DataRecord) *errs.Error {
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
	selectCols := []string{ormStorage.QuoteIdent(binding.SIDColumn), fmt.Sprintf("cast(%s as long)/1000", ormStorage.QuoteIdent(binding.TimeColumn))}
	for _, field := range binding.Fields {
		selectCols = append(selectCols, ormStorage.QuoteIdent(field.Name))
	}
	sqlText := fmt.Sprintf("SELECT %s FROM %s WHERE %s = $1 AND %s = $2",
		strings.Join(selectCols, ", "),
		ormStorage.QuoteIdent(binding.Table),
		ormStorage.QuoteIdent(binding.SIDColumn),
		ormStorage.QuoteIdent(binding.TimeColumn),
	)
	visible, err := q.WaitSeries(ctx, func() (bool, error) {
		got, err_ := scanKLineSeriesRecord(q.DB.QueryRow(ctx, sqlText, row.Sid, time.UnixMilli(row.TimeMS).UTC()), binding.Fields)
		if err_ != nil {
			// A column added just before the write is unknown to readers until the WAL applies the ALTER.
			if ormStorage.IsNotFound(err_) || isQuestColumnNotVisibleErr(err_) {
				return false, nil
			}
			return false, err_
		}
		return got.Sid == row.Sid && got.TimeMS == row.TimeMS && reflect.DeepEqual(got.Values, want), nil
	})
	if err != nil {
		return ormStorage.NewDbErr(core.ErrDbReadFail, err)
	}
	if visible {
		return nil
	}
	return orm.NotVisibleErr("questdb kline series row not visible in time: table=%s sid=%d time_ms=%d",
		binding.Table, row.Sid, row.TimeMS)
}

// isQuestColumnNotVisibleErr reports a read that names a column the WAL apply job has not yet added to the
// table readers see: the ALTER was accepted, its effect is not visible yet.
func isQuestColumnNotVisibleErr(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "invalid column")
}
