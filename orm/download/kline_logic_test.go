package download

import (
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
)

func TestValidKlineDownloadRange(t *testing.T) {
	exs := &orm.Instrument{ListMs: 200, DelistMs: 800}
	start, end := validKlineDownloadRange(exs, 100, 900)
	if start != 200 || end != 800 {
		t.Fatalf("download range = %d/%d, want 200/800", start, end)
	}
	start, end = validKlineDownloadRange(&orm.Instrument{}, 100, 900)
	if start != 100 || end != 900 {
		t.Fatalf("active download range = %d/%d, want 100/900", start, end)
	}
	start, end = validKlineDownloadRange(&orm.Instrument{ListMs: 200, DelistMs: 800}, 100, 0)
	if start != 200 || end != 800 {
		t.Fatalf("unbounded delisted range = %d/%d, want 200/800", start, end)
	}
	start, end = validKlineDownloadRange(&orm.Instrument{DelistMs: 800}, 900, 0)
	if start != 900 || end != 800 {
		t.Fatalf("post-delist range = %d/%d, want 900/800", start, end)
	}
}

func TestRepairKlineWindowAlignsAndDoesNotClampDelistedTail(t *testing.T) {
	exs := &orm.Instrument{ListMs: 200, DelistMs: 800}
	start, end := repairKlineWindow(exs, 100, 950, 100)
	if start != 200 || end != 900 {
		t.Fatalf("repair range = %d/%d, want 200/900", start, end)
	}
	start, end = repairKlineWindow(&orm.Instrument{ListMs: 201}, 100, 999, 100)
	if start != 300 || end != 900 {
		t.Fatalf("aligned repair range = %d/%d, want 300/900", start, end)
	}
}

func TestParseDownArgsAlignStartAndInferEndByLimit(t *testing.T) {
	tfMSecs := int64(60_000) // 1m
	base := int64((1_700_000_000_000 / tfMSecs) * tfMSecs)
	start, end := parseDownArgs(tfMSecs, base+1_000, 0, 3, false)
	if start != base+tfMSecs {
		t.Fatalf("start mismatch, want=%d got=%d", base+tfMSecs, start)
	}
	if end != base+4*tfMSecs {
		t.Fatalf("end mismatch, want=%d got=%d", base+4*tfMSecs, end)
	}
}

func TestParseDownArgsWithUnfinishAlignEndUp(t *testing.T) {
	tfMSecs := int64(300_000) // 5m
	base := int64((1_700_000_000_000 / tfMSecs) * tfMSecs)
	_, end := parseDownArgs(tfMSecs, 0, base+1_000, 0, true)
	if end != base+tfMSecs {
		t.Fatalf("end mismatch, want=%d got=%d", base+tfMSecs, end)
	}
}

func TestParseDownArgsWithLimitOnlyBuildsStart(t *testing.T) {
	tfMSecs := int64(60_000)
	base := int64((1_700_000_000_000 / tfMSecs) * tfMSecs)
	start, end := parseDownArgs(tfMSecs, 0, base+5*tfMSecs, 2, false)
	if start != base+3*tfMSecs || end != base+5*tfMSecs {
		t.Fatalf("unexpected start/end: %d/%d", start, end)
	}
}

func TestParseDownArgsMSMinStampBypassStartAdjust(t *testing.T) {
	tfMSecs := int64(60_000)
	base := int64((1_700_000_000_000 / tfMSecs) * tfMSecs)
	start, _ := parseDownArgs(tfMSecs, core.MSMinStamp, base+5*tfMSecs, 0, false)
	if start != core.MSMinStamp {
		t.Fatalf("start should preserve MSMinStamp, got=%d", start)
	}
}

func TestRepairKlineStorageTimeframeUsesPhysicalStorage(t *testing.T) {
	got, err := repairKlineStorageTimeframe("4h")
	if err != nil {
		t.Fatal(err)
	}
	if got != "1h" {
		t.Fatalf("repairKlineStorageTimeframe(4h) = %s, want 1h", got)
	}
}
