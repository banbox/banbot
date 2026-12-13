package series

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash"
	"math"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"

	utils2 "github.com/banbox/banexg/utils"
)

// PhysicalKlineGap describes a missing half-open interval in a physical K-line
// table. The bounds use Unix milliseconds.
type PhysicalKlineGap struct {
	StartMS int64 `json:"start_ms"`
	StopMS  int64 `json:"stop_ms"`
}

// PhysicalKlineManifest proves which physical rows back a requested consumer
// timeframe. DataSHA256 hashes timestamps and every stored OHLCV field in order.
// Complete describes physical continuity, not exchange accuracy or tradability.
type PhysicalKlineManifest struct {
	SID                   int32              `json:"sid"`
	Exchange              string             `json:"exchange"`
	ExgReal               string             `json:"exg_real"`
	Asset                 string             `json:"asset"`
	Kind                  string             `json:"kind"`
	Inverse               bool               `json:"inverse,omitempty"`
	Family                string             `json:"family"`
	Symbol                string             `json:"symbol"`
	Combined              bool               `json:"combined"`
	RequestedTF           string             `json:"requested_timeframe"`
	StorageTF             string             `json:"storage_timeframe"`
	Table                 string             `json:"table"`
	RequestedStart        int64              `json:"requested_start_ms"`
	RequestedEnd          int64              `json:"requested_end_ms"`
	ConsumerStartMS       int64              `json:"consumer_start_ms"`
	ConsumerStopMS        int64              `json:"consumer_stop_ms"`
	ConsumerAlignMS       int64              `json:"consumer_align_ms"`
	StartMS               int64              `json:"start_ms"`
	StopMS                int64              `json:"stop_ms"`
	StorageAlignMS        int64              `json:"storage_align_ms"`
	AuditedStorageStartMS int64              `json:"audited_storage_start_ms,omitempty"`
	StartBoundaryReason   string             `json:"start_boundary_reason,omitempty"`
	ListMS                int64              `json:"list_ms"`
	DelistMS              int64              `json:"delist_ms"`
	FirstMS               int64              `json:"first_ms"`
	LastMS                int64              `json:"last_ms"`
	RowCount              int64              `json:"row_count"`
	ExpectedRows          int64              `json:"expected_rows"`
	Missing               []PhysicalKlineGap `json:"missing"`
	TimestampSHA256       string             `json:"timestamp_sha256"`
	DataSHA256            string             `json:"data_sha256"`
	Complete              bool               `json:"complete"`
	NonApplicable         bool               `json:"non_applicable,omitempty"`
	BoundaryReason        string             `json:"boundary_reason,omitempty"`
}

type physicalKlineCollector struct {
	startMS    int64
	stopMS     int64
	stepMS     int64
	nextMS     int64
	firstMS    int64
	lastMS     int64
	rowCount   int64
	missing    []PhysicalKlineGap
	hasher     hash.Hash
	dataHasher hash.Hash
}

func newPhysicalKlineCollector(startMS, stopMS, stepMS int64) *physicalKlineCollector {
	return &physicalKlineCollector{
		startMS: startMS,
		stopMS:  stopMS,
		stepMS:  stepMS,
		nextMS:  startMS,
		hasher:  sha256.New(),
		dataHasher: func() hash.Hash {
			hasher := sha256.New()
			_, _ = hasher.Write([]byte("banbot-physical-kline-data-v1\x00"))
			return hasher
		}(),
	}
}

func (c *physicalKlineCollector) add(timestamp int64) error {
	if timestamp < c.startMS || timestamp >= c.stopMS {
		return fmt.Errorf("physical K-line timestamp %d is outside [%d,%d)", timestamp, c.startMS, c.stopMS)
	}
	if (timestamp-c.startMS)%c.stepMS != 0 {
		return fmt.Errorf("physical K-line timestamp %d is not aligned to %d", timestamp, c.stepMS)
	}
	if timestamp < c.nextMS {
		return fmt.Errorf("physical K-line timestamps are duplicated or out of order at %d", timestamp)
	}
	if timestamp > c.nextMS {
		c.missing = append(c.missing, PhysicalKlineGap{StartMS: c.nextMS, StopMS: timestamp})
	}
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], uint64(timestamp))
	_, _ = c.hasher.Write(encoded[:])
	if c.rowCount == 0 {
		c.firstMS = timestamp
	}
	c.lastMS = timestamp
	c.rowCount++
	c.nextMS = timestamp + c.stepMS
	return nil
}

// addRow hashes one stored row: the timestamp, then every family column in declaration order (a float as its
// IEEE bits with -0 folded into 0, an int as its two's complement). values holds *float64 / *int64 per column;
// a NULL column is hashed as a marker distinct from any value, and the OHLCV core must not be NULL.
func (c *physicalKlineCollector) addRow(timestamp int64, fam *orm.BarFamily, values []any) error {
	if err := c.add(timestamp); err != nil {
		return err
	}
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], uint64(timestamp))
	_, _ = c.dataHasher.Write(encoded[:])
	for i := range fam.Fields {
		field := &fam.Fields[i]
		var bits uint64
		null := false
		switch cell := values[i].(type) {
		case *float64:
			if cell == nil {
				null = true
				break
			}
			value := *cell
			if math.IsNaN(value) || math.IsInf(value, 0) {
				return fmt.Errorf("physical K-line contains non-finite value")
			}
			if value == 0 {
				value = 0
			}
			bits = math.Float64bits(value)
		case *int64:
			if cell == nil {
				null = true
				break
			}
			bits = uint64(*cell)
		default:
			return fmt.Errorf("physical K-line column %s has unsupported value %T", field.Name, values[i])
		}
		if null {
			if i < len(orm.OhlcvBarFields) {
				return fmt.Errorf("physical K-line column %s is NULL", field.Name)
			}
			_, _ = c.dataHasher.Write([]byte("\x00null\x00"))
			continue
		}
		binary.BigEndian.PutUint64(encoded[:], bits)
		_, _ = c.dataHasher.Write(encoded[:])
	}
	return nil
}

func (c *physicalKlineCollector) finish() (firstMS, lastMS, rowCount int64, missing []PhysicalKlineGap,
	timestampDigest, dataDigest string,
) {
	if c.nextMS < c.stopMS {
		c.missing = append(c.missing, PhysicalKlineGap{StartMS: c.nextMS, StopMS: c.stopMS})
	}
	return c.firstMS, c.lastMS, c.rowCount, c.missing,
		hex.EncodeToString(c.hasher.Sum(nil)), hex.EncodeToString(c.dataHasher.Sum(nil))
}

// physicalKlineStorage resolves the stored timeframe that serves requestedTF; the table is the one of the
// instrument's family for that timeframe.
func physicalKlineStorage(requestedTF string) (string, *errs.Error) {
	if secs, err := utils2.TFToSecSafe(requestedTF); err != nil || secs <= 0 {
		return "", errs.NewMsg(core.ErrInvalidTF, "invalid timeframe: %s", requestedTF)
	}
	storageTF := requestedTF
	if !orm.IsStoredKlineTimeframe(requestedTF) {
		storageTF, _ = orm.GetSubTf(requestedTF)
	}
	if !orm.IsStoredKlineTimeframe(storageTF) {
		return "", errs.NewMsg(core.ErrInvalidTF, "timeframe %s has no physical K-line table", requestedTF)
	}
	return storageTF, nil
}

// PhysicalKlineStorageTimeframe returns the canonical physical timeframe used
// to serve requestedTF in TimescaleDB.
func PhysicalKlineStorageTimeframe(requestedTF string) (string, *errs.Error) {
	return physicalKlineStorage(requestedTF)
}

func alignPhysicalKlineFloor(value, step, offset int64) int64 {
	return (value-offset)/step*step + offset
}

func alignPhysicalKlineCeil(value, step, offset int64) int64 {
	floor := alignPhysicalKlineFloor(value, step, offset)
	if floor < value {
		return floor + step
	}
	return floor
}

type physicalKlineBounds struct {
	consumerStart       int64
	consumerStop        int64
	storageStart        int64
	storageStop         int64
	auditedStorageStart int64
	startReason         string
	reason              string
}

func physicalKlineCoverageBounds(startMS, stopMS, listMS, delistMS, consumerStepMS,
	consumerOffsetMS, storageStepMS, storageOffsetMS int64,
) physicalKlineBounds {
	consumerStart := alignPhysicalKlineCeil(startMS, consumerStepMS, consumerOffsetMS)
	if listMS > consumerStart {
		consumerStart = alignPhysicalKlineCeil(listMS, consumerStepMS, consumerOffsetMS)
	}
	consumerStop := alignPhysicalKlineFloor(stopMS, consumerStepMS, consumerOffsetMS)
	storageStart := alignPhysicalKlineFloor(consumerStart, storageStepMS, storageOffsetMS)
	storageStop := alignPhysicalKlineFloor(consumerStop, storageStepMS, storageOffsetMS)
	reason := ""
	if delistMS > 0 && delistMS < stopMS {
		consumerStop = alignPhysicalKlineCeil(delistMS, consumerStepMS, consumerOffsetMS)
		storageStop = alignPhysicalKlineCeil(delistMS, storageStepMS, storageOffsetMS)
		reason = "delisted_market"
	}
	return physicalKlineBounds{
		consumerStart: consumerStart, consumerStop: consumerStop,
		storageStart: storageStart, storageStop: storageStop, reason: reason,
	}
}

func applyAuditedPhysicalKlineStorageStart(bounds physicalKlineBounds, storageStartMS,
	consumerStepMS, storageStepMS, storageOffsetMS int64,
) (physicalKlineBounds, error) {
	if storageStepMS >= consumerStepMS {
		return bounds, fmt.Errorf("audited physical K-line storage start requires a derived consumer timeframe")
	}
	if storageStartMS <= bounds.consumerStart {
		return bounds, fmt.Errorf("audited physical K-line storage start must be later than the first consumer bucket start")
	}
	if storageStartMS <= bounds.storageStart {
		return bounds, fmt.Errorf("audited physical K-line storage start must be later than the default storage start")
	}
	if storageStartMS >= bounds.consumerStart+consumerStepMS {
		return bounds, fmt.Errorf("audited physical K-line storage start must remain within the first consumer bucket")
	}
	if storageStartMS >= bounds.storageStop {
		return bounds, fmt.Errorf("audited physical K-line storage start must be before the storage stop")
	}
	if alignPhysicalKlineFloor(storageStartMS, storageStepMS, storageOffsetMS) != storageStartMS {
		return bounds, fmt.Errorf("audited physical K-line storage start is not aligned to storage timeframe")
	}
	bounds.storageStart = storageStartMS
	bounds.auditedStorageStart = storageStartMS
	bounds.startReason = "archived_storage_prefix"
	return bounds, nil
}

// InspectPhysicalKlineCoverage streams physical Timescale timestamps without
// loading OHLCV rows into memory. It never downloads, repairs, or trusts
// sranges metadata.
func (q Store) InspectPhysicalKlineCoverage(ctx context.Context, exs *orm.Instrument, requestedTF string,
	startMS, stopMS int64,
) (*PhysicalKlineManifest, *errs.Error) {
	return q.inspectPhysicalKlineCoverage(ctx, exs, requestedTF, startMS, stopMS, 0)
}

// InspectPhysicalKlineCoverageWithStorageStart permits an audited physical
// storage prefix inside the first consumer bucket. It never changes ListMS or
// the consumer coverage boundary.
func (q Store) InspectPhysicalKlineCoverageWithStorageStart(ctx context.Context, exs *orm.Instrument,
	requestedTF string, startMS, stopMS, storageStartMS int64,
) (*PhysicalKlineManifest, *errs.Error) {
	if storageStartMS <= 0 {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "audited physical K-line storage start is required")
	}
	return q.inspectPhysicalKlineCoverage(ctx, exs, requestedTF, startMS, stopMS, storageStartMS)
}

// physicalCoveragePlan is the audit window of one inspection: the manifest with everything known before the rows
// are read, and the table to scan.
type physicalCoveragePlan struct {
	base          PhysicalKlineManifest
	fam           *orm.BarFamily
	table         string
	storageStepMS int64
}

// planPhysicalKlineCoverage resolves the storage timeframe, the epoch-grid bounds and the manifest of an
// inspection of exs, without touching the database. A window that holds no tradable range is returned as a
// finished NonApplicable manifest. fullCalendar says whether exs trades round the clock (the manifest reasons on
// the fixed-length epoch grid and covers no other instrument).
func planPhysicalKlineCoverage(exs *orm.Instrument, requestedTF string, startMS, stopMS, auditedStorageStartMS int64,
	fullCalendar bool,
) (*physicalCoveragePlan, *errs.Error) {
	storageTF, err := physicalKlineStorage(requestedTF)
	if err != nil {
		return nil, err
	}
	fam := exs.BarFamily()
	table := fam.Table(storageTF)
	consumerStepMS := int64(utils2.TFToSecs(requestedTF) * 1000)
	storageStepMS := int64(utils2.TFToSecs(storageTF) * 1000)
	_, consumerOffsetSecs := utils2.GetTfAlignOrigin(int(consumerStepMS / 1000))
	consumerOffsetMS := int64(consumerOffsetSecs * 1000)
	if !fullCalendar {
		return nil, errs.NewMsg(errs.CodeNotSupport, "physical K-line manifest requires a round-the-clock instrument: %s", exs.Symbol)
	}
	storageOffsetMS := int64(0)
	requestedStart, requestedStop := startMS, stopMS
	bounds := physicalKlineCoverageBounds(startMS, stopMS, exs.ListMs, exs.DelistMs,
		consumerStepMS, consumerOffsetMS, storageStepMS, storageOffsetMS)
	if auditedStorageStartMS > 0 {
		var boundsErr error
		bounds, boundsErr = applyAuditedPhysicalKlineStorageStart(bounds, auditedStorageStartMS,
			consumerStepMS, storageStepMS, storageOffsetMS)
		if boundsErr != nil {
			return nil, errs.New(errs.CodeParamInvalid, boundsErr)
		}
	}
	startMS, stopMS = bounds.storageStart, bounds.storageStop
	plan := &physicalCoveragePlan{fam: fam, table: table, storageStepMS: storageStepMS}
	plan.base = PhysicalKlineManifest{
		SID: exs.ID, Exchange: exs.Scope, Asset: exs.Asset, Kind: exs.Kind, Inverse: exs.Inverse, Family: fam.Name,
		Symbol: exs.Symbol, Combined: exs.Combined, RequestedTF: requestedTF, StorageTF: storageTF, Table: table,
		RequestedStart: requestedStart, RequestedEnd: requestedStop,
		ConsumerStartMS: bounds.consumerStart, ConsumerStopMS: bounds.consumerStop, ConsumerAlignMS: consumerOffsetMS,
		StartMS: startMS, StopMS: stopMS, StorageAlignMS: storageOffsetMS,
		AuditedStorageStartMS: bounds.auditedStorageStart, StartBoundaryReason: bounds.startReason,
		ListMS: exs.ListMs, DelistMS: exs.DelistMs, BoundaryReason: bounds.reason,
	}
	if stopMS <= startMS {
		plan.base.NonApplicable = true
		plan.base.BoundaryReason = "no_tradable_range"
		plan.base.TimestampSHA256 = hex.EncodeToString(sha256.New().Sum(nil))
		emptyData := sha256.New()
		_, _ = emptyData.Write([]byte("banbot-physical-kline-data-v1\x00"))
		plan.base.DataSHA256 = hex.EncodeToString(emptyData.Sum(nil))
	}
	return plan, nil
}

// scanPhysicalKlineRows streams the stored timestamps and values of the planned window through the collector and
// completes the manifest with the digests and the missing steps.
func (q Store) scanPhysicalKlineRows(ctx context.Context, sid int32, plan *physicalCoveragePlan) (*PhysicalKlineManifest, *errs.Error) {
	base, fam := plan.base, plan.fam
	startMS, stopMS := base.StartMS, base.StopMS
	rows, queryErr := q.DB.Query(ctx, fmt.Sprintf(
		"SELECT time,%s FROM %s WHERE sid=$1 AND time >= $2 AND time < $3 ORDER BY time",
		strings.Join(QuoteSeriesFields(fam.FieldNames()), ","), storage.QuoteIdent(plan.table)),
		sid, startMS, stopMS)
	if queryErr != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, queryErr)
	}
	defer rows.Close()
	collector := newPhysicalKlineCollector(startMS, stopMS, plan.storageStepMS)
	floats := make([]*float64, len(fam.Fields))
	ints := make([]*int64, len(fam.Fields))
	var timestamp int64
	targets := make([]any, 1, 1+len(fam.Fields))
	targets[0] = &timestamp
	for i := range fam.Fields {
		if fam.Fields[i].Type == "int" {
			targets = append(targets, &ints[i])
		} else {
			targets = append(targets, &floats[i])
		}
	}
	values := make([]any, len(fam.Fields))
	for rows.Next() {
		if scanErr := rows.Scan(targets...); scanErr != nil {
			return nil, storage.NewDbErr(core.ErrDbReadFail, scanErr)
		}
		for i := range fam.Fields {
			if fam.Fields[i].Type == "int" {
				values[i] = ints[i]
			} else {
				values[i] = floats[i]
			}
		}
		if collectErr := collector.addRow(timestamp, fam, values); collectErr != nil {
			return nil, errs.New(core.ErrInvalidBars, collectErr)
		}
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, rowsErr)
	}
	firstMS, lastMS, rowCount, missing, timestampDigest, dataDigest := collector.finish()
	expected := (stopMS - startMS) / plan.storageStepMS
	base.FirstMS, base.LastMS, base.RowCount, base.ExpectedRows = firstMS, lastMS, rowCount, expected
	base.Missing, base.TimestampSHA256, base.DataSHA256 = missing, timestampDigest, dataDigest
	base.Complete = rowCount == expected && len(missing) == 0
	return &base, nil
}

func (q Store) inspectPhysicalKlineCoverage(ctx context.Context, exs *orm.Instrument, requestedTF string,
	startMS, stopMS, auditedStorageStartMS int64,
) (*PhysicalKlineManifest, *errs.Error) {
	if q.Queries == nil || exs == nil || exs.ID <= 0 || startMS <= 0 || stopMS <= startMS {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "physical K-line coverage input is incomplete")
	}
	if err := q.SeriesBackend().PhysicalManifestSupport(); err != nil {
		return nil, err
	}
	plan, err := planPhysicalKlineCoverage(exs, requestedTF, startMS, stopMS, auditedStorageStartMS,
		catalog.On(q.Queries).CalendarOf(exs).Full())
	if err != nil {
		return nil, err
	}
	if plan.base.NonApplicable {
		return &plan.base, nil
	}
	return q.scanPhysicalKlineRows(ctx, exs.ID, plan)
}
