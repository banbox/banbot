package base

import (
	"context"
	"fmt"
	"strings"

	"github.com/banbox/banbot/data"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/jackc/pgx/v5"
)

type DiagnosticSeriesField struct {
	Name        string `json:"name"`
	Type        string `json:"type"`
	Nullability string `json:"nullability"`
	Role        string `json:"role,omitempty"`
}

type DiagnosticSeriesSchema struct {
	Source          string                  `json:"source"`
	Timeframe       string                  `json:"timeframe"`
	StoredTimeframe string                  `json:"stored_timeframe"`
	Table           string                  `json:"table"`
	Fields          []DiagnosticSeriesField `json:"fields"`
}

// ResolveDiagnosticSeries resolves a registered source or the K-line storage
// binding of target: the bar table of its family (nil: the default family).
// Only the catalog can supply table names for custom sources.
func ResolveDiagnosticSeries(catalog *datasource.DataSourceCatalog, source, frame string, target *orm.Instrument) (*orm.SeriesInfo, string, error) {
	if source == orm.SeriesSourceKline {
		stored, err := series.PhysicalKlineStorageTimeframe(frame)
		if err != nil {
			return nil, "", err
		}
		return &orm.SeriesInfo{
			Name: source, TimeFrame: frame,
			Binding: orm.SeriesBinding{Table: target.BarTable(stored)},
		}, stored, nil
	}
	src := catalog.GetDataSource(source)
	if src == nil || src.Info() == nil {
		return nil, "", fmt.Errorf("series source is not registered")
	}
	info := src.Info()
	if frame != "" && frame != info.TimeFrame {
		multi, ok := src.(datasource.TimeFrameSeriesSource)
		if !ok {
			return nil, "", fmt.Errorf("timeframe is not available for this source")
		}
		info, ok = multi.SeriesInfoForTimeFrame(frame)
		if !ok || info == nil || info.Name != source || info.TimeFrame != frame {
			return nil, "", fmt.Errorf("timeframe is not available for this source")
		}
	}
	if err := series.ValidateSeriesInfo(info); err != nil {
		return nil, "", err
	}
	return info, info.TimeFrame, nil
}

// ReadDiagnosticSeriesSchema describes the stored projection of a source. For K-lines it is the physical bar
// table of target's family (nil: the default family), extension columns included.
func ReadDiagnosticSeriesSchema(ctx context.Context, storage *ormStorage.Storage, info *orm.SeriesInfo, stored string, target *orm.Instrument) (*DiagnosticSeriesSchema, error) {
	schema := &DiagnosticSeriesSchema{
		Source: info.Name, Timeframe: info.TimeFrame, StoredTimeframe: stored, Table: info.Binding.Table,
		Fields: []DiagnosticSeriesField{},
	}
	if info.Name != orm.SeriesSourceKline {
		for _, field := range info.Binding.Fields {
			schema.Fields = append(schema.Fields, DiagnosticSeriesField{
				Name: field.Name, Type: field.Type, Nullability: "nullable", Role: field.Role,
			})
		}
		return schema, nil
	}

	q, conn, openErr := storage.Conn(ctx)
	if openErr != nil {
		return nil, openErr
	}
	defer conn.Release()
	// Discover the projection from the canonical table even if it has no rows.
	// The metadata reader supplies backend-specific types and nullability.
	rows, err := conn.Query(ctx, "SELECT * FROM "+pgx.Identifier{info.Binding.Table}.Sanitize()+" LIMIT 0")
	if err != nil {
		return nil, err
	}
	timeColumn := "time"
	if storage.IsQuestDB() {
		timeColumn = "ts"
	}
	fields := make([]string, 0, len(rows.FieldDescriptions()))
	for _, field := range rows.FieldDescriptions() {
		if field.Name != "sid" && field.Name != timeColumn {
			fields = append(fields, field.Name)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	physical, err := series.On(q).ReadBarProjectionSchema(ctx, target, stored, fields)
	if err != nil {
		return nil, err
	}
	for _, field := range physical.Fields {
		role := ""
		if field.Name == "sid" || field.Name == timeColumn {
			role = "key"
		}
		schema.Fields = append(schema.Fields, DiagnosticSeriesField{
			Name: field.Name, Type: field.Type, Nullability: field.Nullability, Role: role,
		})
	}
	return schema, nil
}

func ReadDiagnosticSeriesValues(ctx context.Context, deps *data.RuntimeDeps, info *orm.SeriesInfo, target *orm.Instrument, fields []string, start, end int64, limit int) ([]*orm.DataSeries, error) {
	ctx = orm.WithSeriesReadByteLimit(ctx, 4<<20)
	if info.Name == orm.SeriesSourceKline {
		q, conn, err := deps.Storage.Conn(ctx)
		if err != nil {
			return nil, err
		}
		defer conn.Release()
		// The bars are read with the data venue of the instrument's market.
		scoped := deps.For(target)
		if scoped.Exchange == nil && deps.Symbols != nil {
			scoped = deps.ForMarket(deps.Symbols.MarketOf(target))
		}
		q = ormCatalog.On(q).WithSeriesCatalog(deps.Symbols).WithExchange(scoped.Exchange).
			WithKlineRuntimeOptions(deps.KlineOptions()).WithReadContext(ctx)
		rows, readErr := series.On(q).Read(ctx, series.ReadRequest{Ins: target, TimeFrame: info.TimeFrame, Fields: fields, StartMS: start, EndMS: end, Limit: limit, WithUnfinished: false})
		if readErr != nil {
			return nil, readErr
		}
		return rows, nil
	}

	projection := *info
	available := make(map[string]orm.SeriesField, len(info.Binding.Fields))
	for _, field := range info.Binding.Fields {
		available[field.Name] = field
	}
	projection.Binding.Fields = make([]orm.SeriesField, 0, len(fields))
	for _, name := range fields {
		field, ok := available[name]
		if !ok {
			return nil, fmt.Errorf("field is not in the registered projection")
		}
		projection.Binding.Fields = append(projection.Binding.Fields, field)
	}
	if len(fields) == 0 {
		projection.Binding.Fields = info.Binding.Fields
	}
	rows, err := series.NewSeriesStore(series.NewSeriesRepo(deps.Storage)).Read(ctx, &projection, target, start, end, limit)
	if err != nil {
		return nil, err
	}
	return rows, nil
}

type DiagnosticCoverageSpan struct {
	Start int64  `json:"start_ms"`
	End   int64  `json:"end_ms"`
	State string `json:"state"`
}

type DiagnosticCoverage struct {
	Spans     []DiagnosticCoverageSpan `json:"spans"`
	Truncated bool                     `json:"truncated"`
	Sparse    bool                     `json:"sparse"`
}

const maxDiagnosticSegments = 200

// ReadDiagnosticCoverage reads the persisted snapshot. It only runs SELECTs
// and leaves pending WAL changes outside the current snapshot.
func ReadDiagnosticCoverage(ctx context.Context, storage *ormStorage.Storage, info *orm.SeriesInfo, stored string, sid int32, start, end int64) (*DiagnosticCoverage, error) {
	result := &DiagnosticCoverage{Spans: []DiagnosticCoverageSpan{}, Sparse: info.TimeFrame == "event"}
	if result.Sparse {
		return result, nil
	}
	q, conn, openErr := storage.Conn(ctx)
	if openErr != nil {
		return nil, openErr
	}
	defer conn.Release()
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "sranges_q")
	if lockErr != nil {
		return nil, lockErr
	}
	defer unlock()
	sql := `SELECT start_ms, stop_ms, has_data FROM sranges
WHERE sid = $1 AND tbl = $2 AND timeframe = $3 AND stop_ms > $4 AND start_ms < $5
ORDER BY start_ms, stop_ms LIMIT 201`
	if storage.IsQuestDB() {
		sql = `SELECT start_ms, stop_ms, has_data FROM (
  SELECT * FROM sranges_q LATEST BY sid, tbl, timeframe, start_ms
  WHERE sid = $1 AND tbl = $2 AND timeframe = $3 AND start_ms < $5
) WHERE coalesce(is_deleted, false) = false AND stop_ms > $4
ORDER BY start_ms, stop_ms LIMIT 201`
	}
	rows, err := conn.Query(ctx, sql, sid, info.Binding.Table, stored, start, end)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ranges []orm.SRange
	for rows.Next() {
		var span orm.SRange
		if err := rows.Scan(&span.StartMs, &span.StopMs, &span.HasData); err != nil {
			return nil, err
		}
		ranges = append(ranges, span)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	result.Truncated = len(ranges) > maxDiagnosticSegments
	if result.Truncated {
		ranges = ranges[:maxDiagnosticSegments]
	}
	result.Spans, err = diagnosticCoverageSpans(ranges, start, end, result.Truncated)
	return result, err
}

func diagnosticCoverageSpans(ranges []orm.SRange, start, end int64, truncated bool) ([]DiagnosticCoverageSpan, error) {
	out := []DiagnosticCoverageSpan{}
	windowStart := start
	for _, span := range ranges {
		left, right := max(span.StartMs, windowStart), min(span.StopMs, end)
		if right <= left {
			continue
		}
		if left < start {
			return nil, fmt.Errorf("coverage snapshot has overlapping segments")
		}
		if left > start {
			out = append(out, DiagnosticCoverageSpan{start, left, "unverified"})
		}
		state := "known_empty"
		if span.HasData {
			state = "covered"
		}
		out = append(out, DiagnosticCoverageSpan{left, right, state})
		start = right
	}
	if !truncated && start < end {
		out = append(out, DiagnosticCoverageSpan{start, end, "unverified"})
	}
	return out, nil
}

func DiagnosticValueFields(schema *DiagnosticSeriesSchema, requested string) ([]string, error) {
	available := make(map[string]bool, len(schema.Fields))
	var fields []string
	for _, field := range schema.Fields {
		if field.Role == "key" && schema.Source == orm.SeriesSourceKline {
			continue
		}
		available[field.Name] = true
		fields = append(fields, field.Name)
	}
	if strings.TrimSpace(requested) == "" {
		return fields, nil
	}
	fields = orm.NormalizeSeriesFields(schema.Source, strings.Split(requested, ","))
	for _, field := range fields {
		if !available[field] {
			return nil, fmt.Errorf("field is not in the series schema")
		}
	}
	return fields, nil
}
