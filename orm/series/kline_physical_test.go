package series

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg/errs"

	utils2 "github.com/banbox/banexg/utils"
)

func TestPhysicalKlineStorageUsesActualTable(t *testing.T) {
	for _, test := range []struct {
		requested string
		storage   string
		table     string
	}{
		{requested: "1m", storage: "1m", table: "bar_crypto_1m"},
		{requested: "5m", storage: "5m", table: "bar_crypto_5m"},
		{requested: "15m", storage: "15m", table: "bar_crypto_15m"},
		{requested: "4h", storage: "1h", table: "bar_crypto_1h"},
		{requested: "3d", storage: "1d", table: "bar_crypto_1d"},
	} {
		storage, err := physicalKlineStorage(test.requested)
		if err != nil {
			t.Fatalf("%s: %v", test.requested, err)
		}
		// The table is the one of the instrument's family; an instrument without an asset is the default family.
		table := (*orm.Instrument)(nil).BarTable(storage)
		if storage != test.storage || table != test.table {
			t.Fatalf("%s resolved to %s/%s, want %s/%s", test.requested, storage, table, test.storage, test.table)
		}
	}
}

func TestPhysicalKlineStorageTimeframeUsesCanonicalResolver(t *testing.T) {
	storage, err := PhysicalKlineStorageTimeframe("4h")
	if err != nil || storage != "1h" {
		t.Fatalf("4h storage timeframe=%q err=%v", storage, err)
	}
	if _, err = PhysicalKlineStorageTimeframe("invalid"); err == nil {
		t.Fatal("invalid timeframe resolved to physical storage")
	}
}

func TestPhysicalKlineManifestOmitsUnusedAuditedStorageStart(t *testing.T) {
	encoded, err := json.Marshal(PhysicalKlineManifest{})
	if err != nil {
		t.Fatal(err)
	}
	value := string(encoded)
	for _, field := range []string{"audited_storage_start_ms", "start_boundary_reason"} {
		if strings.Contains(value, field) {
			t.Fatalf("zero-value manifest unexpectedly contains %q: %s", field, value)
		}
	}
}

func TestPhysicalKlineCollectorFindsGapsAndHashesTimestamps(t *testing.T) {
	collector := newPhysicalKlineCollector(100, 600, 100)
	for _, timestamp := range []int64{100, 200, 400, 500} {
		if err := collector.add(timestamp); err != nil {
			t.Fatal(err)
		}
	}
	first, last, count, missing, digest, _ := collector.finish()
	if first != 100 || last != 500 || count != 4 {
		t.Fatalf("summary=%d/%d/%d", first, last, count)
	}
	wantMissing := []PhysicalKlineGap{{StartMS: 300, StopMS: 400}}
	if !reflect.DeepEqual(missing, wantMissing) {
		t.Fatalf("missing=%#v, want %#v", missing, wantMissing)
	}
	if digest != "5ad09d6d4a37dc3548ccb451ce3fdd5c23c343202881649dadb7be4ea1d25be5" {
		t.Fatalf("timestamp digest=%s", digest)
	}
}

func TestPhysicalKlineCollectorRejectsMisalignedAndDuplicateRows(t *testing.T) {
	collector := newPhysicalKlineCollector(100, 600, 100)
	if err := collector.add(150); err == nil {
		t.Fatal("misaligned timestamp accepted")
	}
	collector = newPhysicalKlineCollector(100, 600, 100)
	if err := collector.add(100); err != nil {
		t.Fatal(err)
	}
	if err := collector.add(100); err == nil {
		t.Fatal("duplicate timestamp accepted")
	}
}

func TestPhysicalKlineCollectorReportsCompleteRange(t *testing.T) {
	collector := newPhysicalKlineCollector(100, 400, 100)
	for _, timestamp := range []int64{100, 200, 300} {
		if err := collector.add(timestamp); err != nil {
			t.Fatal(err)
		}
	}
	_, _, count, missing, _, _ := collector.finish()
	if count != 3 || len(missing) != 0 {
		t.Fatalf("count=%d missing=%#v", count, missing)
	}
}

func TestPhysicalKlineCollectorDetectsWholeMissingArchiveDay(t *testing.T) {
	const minute = int64(time.Minute / time.Millisecond)
	const day = 24 * 60 * minute
	start := time.Date(2026, time.June, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	stop := start + 30*day
	missingStart := start + 28*day
	collector := newPhysicalKlineCollector(start, stop, minute)
	for timestamp := start; timestamp < stop; timestamp += minute {
		if timestamp >= missingStart && timestamp < missingStart+day {
			continue
		}
		if err := collector.addRow(timestamp, ormtest.CryptoFam, ormtest.PhysicalRowForTest(1, 2, 0.5, 1.5, 10, 15, 4, 3)); err != nil {
			t.Fatal(err)
		}
	}
	first, last, count, missing, _, _ := collector.finish()
	wantMissing := []PhysicalKlineGap{{StartMS: missingStart, StopMS: missingStart + day}}
	if first != start || last != stop-minute || count != 29*24*60 || !reflect.DeepEqual(missing, wantMissing) {
		t.Fatalf("summary=%d/%d/%d missing=%v, want missing=%v", first, last, count, missing, wantMissing)
	}
}

func TestPhysicalKlineCollectorFlatZeroVolumeIsOnlyPhysicalCoverage(t *testing.T) {
	collector := newPhysicalKlineCollector(0, 3*60_000, 60_000)
	for timestamp := int64(0); timestamp < 3*60_000; timestamp += 60_000 {
		if err := collector.addRow(timestamp, ormtest.CryptoFam, ormtest.PhysicalRowForTest(10, 10, 10, 10, 0, 0, 0, 0)); err != nil {
			t.Fatal(err)
		}
	}
	_, _, count, missing, _, _ := collector.finish()
	// Flat bars can be legitimate; physical completeness must not imply tradability.
	if count != 3 || len(missing) != 0 {
		t.Fatalf("count=%d missing=%v", count, missing)
	}
}

func TestPhysicalKlineCollectorDataHashDetectsOHLCVChanges(t *testing.T) {
	first := newPhysicalKlineCollector(100, 200, 100)
	second := newPhysicalKlineCollector(100, 200, 100)
	if err := first.addRow(100, ormtest.CryptoFam, ormtest.PhysicalRowForTest(1, 2, 0.5, 1.5, 10, 15, 4, 3)); err != nil {
		t.Fatal(err)
	}
	if err := second.addRow(100, ormtest.CryptoFam, ormtest.PhysicalRowForTest(1, 2, 0.5, 1.6, 10, 15, 4, 3)); err != nil {
		t.Fatal(err)
	}
	_, _, _, _, firstTimestamp, firstData := first.finish()
	_, _, _, _, secondTimestamp, secondData := second.finish()
	if firstTimestamp != secondTimestamp || firstData == secondData {
		t.Fatalf("timestamps=%s/%s data=%s/%s", firstTimestamp, secondTimestamp, firstData, secondData)
	}
}

func TestPhysicalKlineAlignmentStartsAtFirstConsumableBucket(t *testing.T) {
	const hour = int64(3_600_000)
	bounds := physicalKlineCoverageBounds(hour, 12*hour, 0, 0, 4*hour, 0, hour, 0)
	if bounds.consumerStart != 4*hour || bounds.storageStart != 4*hour {
		t.Fatalf("4h bounds=%#v, want consumer/storage start 4h", bounds)
	}
	if got := alignPhysicalKlineCeil(10*hour+1, 4*hour, 0); got != 12*hour {
		t.Fatalf("4h ceil=%d, want %d", got, 12*hour)
	}
}

func TestPhysicalKlineBoundsUseCanonicalLongTimeframeOrigin(t *testing.T) {
	const (
		day           = int64(24 * 60 * 60 * 1000)
		consumerStart = int64(1662620400000)
		storageStart  = int64(1662681600000)
		stop          = int64(1753142400000)
	)
	month := int64(utils2.TFToSecs("1M") * 1000)
	_, monthOffsetSecs := utils2.GetTfAlignOrigin(int(month / 1000))
	bounds := physicalKlineCoverageBounds(consumerStart, stop, consumerStart, 0,
		month, int64(monthOffsetSecs*1000), day, 0)
	if bounds.consumerStart != 1664150400000 || bounds.consumerStart <= storageStart {
		t.Fatalf("monthly bounds=%#v", bounds)
	}

	week := int64(utils2.TFToSecs("1w") * 1000)
	_, weekOffsetSecs := utils2.GetTfAlignOrigin(int(week / 1000))
	bounds = physicalKlineCoverageBounds(5*day, 20*day, 0, 0,
		week, int64(weekOffsetSecs*1000), day, 0)
	if bounds.consumerStart != 11*day {
		t.Fatalf("weekly bounds=%#v, want Monday-aligned day 11", bounds)
	}
}

func TestAuditedPhysicalKlineStorageStartAllowsOnlyFirstConsumerBucketPrefix(t *testing.T) {
	const hour = int64(3_600_000)
	base := physicalKlineCoverageBounds(16*hour, 32*hour, 0, 0, 4*hour, 0, hour, 0)
	accepted, err := applyAuditedPhysicalKlineStorageStart(base, 17*hour, 4*hour, hour, 0)
	if err != nil {
		t.Fatal(err)
	}
	if accepted.consumerStart != 16*hour || accepted.storageStart != 17*hour ||
		accepted.auditedStorageStart != 17*hour || accepted.startReason != "archived_storage_prefix" {
		t.Fatalf("accepted bounds=%#v", accepted)
	}

	for _, test := range []struct {
		name  string
		start int64
		stop  int64
	}{
		{name: "not later than default", start: 16 * hour, stop: 32 * hour},
		{name: "unaligned", start: 17*hour + 1, stop: 32 * hour},
		{name: "beyond first consumer bucket", start: 20 * hour, stop: 32 * hour},
		{name: "not before stop", start: 17 * hour, stop: 17 * hour},
	} {
		t.Run(test.name, func(t *testing.T) {
			bounds := base
			bounds.storageStop = test.stop
			if _, err := applyAuditedPhysicalKlineStorageStart(bounds, test.start, 4*hour, hour, 0); err == nil {
				t.Fatalf("audited storage start %d accepted for bounds %#v", test.start, bounds)
			}
		})
	}

	offsetDefault := base
	offsetDefault.storageStart = 17 * hour
	if _, err := applyAuditedPhysicalKlineStorageStart(offsetDefault, 17*hour, 4*hour, hour, 0); err == nil {
		t.Fatal("storage start equal to the default offset storage boundary was accepted")
	}
	if _, err := applyAuditedPhysicalKlineStorageStart(base, 17*hour, hour, hour, 0); err == nil {
		t.Fatal("audited storage start was accepted for a direct physical timeframe")
	}
}

func TestPhysicalKlineBoundsIncludePartialDelistedBucket(t *testing.T) {
	const minute = int64(60_000)
	bounds := physicalKlineCoverageBounds(0, 20*minute, 0, 12*minute,
		5*minute, 0, 5*minute, 0)
	if bounds.consumerStop != 15*minute || bounds.storageStop != 15*minute || bounds.reason != "delisted_market" {
		t.Fatalf("delisted 5m bounds=%#v", bounds)
	}
	bounds = physicalKlineCoverageBounds(0, 20*minute, 0, 12*minute,
		4*60*minute, 0, 60*minute, 0)
	if bounds.consumerStop != 4*60*minute || bounds.storageStop != 60*minute || bounds.reason != "delisted_market" {
		t.Fatalf("delisted derived bounds=%#v", bounds)
	}
}

func TestPhysicalKlineBoundsSkipPartialListingBucket(t *testing.T) {
	const minute = int64(60_000)
	bounds := physicalKlineCoverageBounds(0, 20*minute, 2*minute, 0,
		5*minute, 0, 5*minute, 0)
	if bounds.consumerStart != 5*minute || bounds.storageStart != 5*minute {
		t.Fatalf("listed 5m bounds=%#v", bounds)
	}
}

// planPhysicalKlineCoverage is the pure part of InspectPhysicalKlineCoverage: it maps the request to the stored
// timeframe and the epoch-grid window, rejects what the manifest cannot audit, and finishes a window without
// tradable range itself.
func TestPlanPhysicalKlineCoverage(t *testing.T) {
	const hour = int64(3_600_000)
	exs := &orm.Instrument{ID: 9, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	plan, err := planPhysicalKlineCoverage(exs, "4h", hour, 12*hour, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if plan.base.StorageTF != "1h" || plan.storageStepMS != hour || plan.base.StartMS != 4*hour || plan.base.StopMS != 12*hour ||
		plan.base.Table != plan.fam.Table("1h") || plan.base.NonApplicable {
		t.Fatalf("4h plan = %+v", plan.base)
	}
	if _, err = planPhysicalKlineCoverage(exs, "4h", hour, 12*hour, 0, false); err == nil || err.Code != errs.CodeNotSupport {
		t.Fatalf("a session-calendar instrument must be refused: %v", err)
	}
	if _, err = planPhysicalKlineCoverage(exs, "7x", hour, 12*hour, 0, true); err == nil {
		t.Fatal("an invalid timeframe must be refused")
	}
	// Delisted before the window opens: nothing is tradable, the manifest is complete without reading rows.
	delisted := *exs
	delisted.DelistMs = 2 * hour
	plan, err = planPhysicalKlineCoverage(&delisted, "1h", 5*hour, 9*hour, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.base.NonApplicable || plan.base.BoundaryReason != "no_tradable_range" || plan.base.TimestampSHA256 == "" || plan.base.DataSHA256 == "" {
		t.Fatalf("empty window plan = %+v", plan.base)
	}
}
