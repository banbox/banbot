package download

import (
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

func TestPlanKlineFetchWindowAndArchive(t *testing.T) {
	const hour = int64(3_600_000)
	now := int64(1_800_000_000_000)
	start := now - 100*hour
	plan, ok := planKlineFetch(nil, "", "1h", start, now, true, now, nil)
	if !ok || plan.tfMSecs != hour || plan.curSince != start || plan.sessionDaily || plan.crossMarket {
		t.Fatalf("plan = %+v ok=%v", plan, ok)
	}
	if plan.endMS%hour != 0 || plan.endMS > now {
		t.Fatalf("end must be aligned to a closed bar: %d", plan.endMS)
	}
	if plan.batchSize != int64(min(core.KBatchSize, int((plan.endMS-start)/hour)+5)) {
		t.Fatalf("batch size = %d", plan.batchSize)
	}
	// the archive only serves what is older than 48h, and not at all when disabled
	wantArchive := (now - int64(48*time.Hour/time.Millisecond)) / hour * hour
	if plan.archiveEnd != wantArchive {
		t.Fatalf("archiveEnd = %d, want %d", plan.archiveEnd, wantArchive)
	}
	if off, _ := planKlineFetch(nil, "", "1h", start, now, false, now, nil); off.archiveEnd != 0 {
		t.Fatalf("archive disabled but archiveEnd = %d", off.archiveEnd)
	}
	// a reversed window is swapped; a window without a closed bar plans nothing
	if rev, ok := planKlineFetch(nil, "", "1h", now, start, false, now, nil); !ok || rev.startMS != start {
		t.Fatalf("reversed plan = %+v ok=%v", rev, ok)
	}
	if _, ok := planKlineFetch(nil, "", "1h", now-hour/2, now, false, now, nil); ok {
		t.Fatal("a window shorter than one bar must plan nothing")
	}
}

func TestPlanFastBulkReads(t *testing.T) {
	exsMap := map[int32]*orm.Instrument{
		1: {ID: 1},
		2: {ID: 2, Combined: true},
		3: {ID: 3},
	}
	short := planFastBulkReads(exsMap, 10)
	if len(short.raw) != 2 || short.raw[1] == nil || short.raw[3] == nil || len(short.perSeries) != 1 || short.perSeries[0] != 2 {
		t.Fatalf("short window: raw=%v perSeries=%v", short.raw, short.perSeries)
	}
	long := planFastBulkReads(exsMap, int64(core.KBatchSize))
	if len(long.raw) != 0 || len(long.perSeries) != 3 {
		t.Fatalf("long window reads every instrument by itself: raw=%v perSeries=%v", long.raw, long.perSeries)
	}
}

// The wrapped download error keeps the venue's Retry-After, which rate limit waits read.
func TestContextualKlineErrorKeepsRetryAfter(t *testing.T) {
	cause := errs.NewMsg(errs.CodeRateLimit, "HTTP 429")
	cause.Data = int64(9)
	got := contextualKlineOperationError("fetch", "BTC/USDT", "1h", 1, 2, 3, cause)
	if got.Code != errs.CodeRateLimit || got.Data != int64(9) {
		t.Fatalf("code=%d data=%v", got.Code, got.Data)
	}
}
