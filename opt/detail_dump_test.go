package opt

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banexg/errs"
)

func TestDumpDetailReportsWriteFailure(t *testing.T) {
	r := &BTResult{OutDir: filepath.Join(t.TempDir(), "missing", "dir")}
	err := r.dumpDetail("")
	if err == nil || err.Code != errs.CodeIOWriteFail {
		t.Fatalf("want IOWriteFail, got %v", err)
	}
}

func TestDumpDetailNaNInfAreSafeAndAtomic(t *testing.T) {
	dir := t.TempDir()
	r := &BTResult{OutDir: dir}
	r.TotProfitPct = math.NaN()
	r.SharpeRatio = math.Inf(1)
	r.MaxDrawDownPct = 12.5
	if err := r.dumpDetail(""); err != nil {
		t.Fatalf("dumpDetail: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "detail.json.tmp")); !os.IsNotExist(err) {
		t.Fatalf("temp file left behind: %v", err)
	}
	got, perr := ParseBtResult(filepath.Join(dir, "detail.json"))
	if perr != nil {
		t.Fatalf("parse: %v", perr)
	}
	if got.MaxDrawDownPct != 12.5 || got.TotProfitPct != 0 {
		t.Fatalf("unexpected values: dd=%v pct=%v", got.MaxDrawDownPct, got.TotProfitPct)
	}
}
