package opt

import (
	"math"
	"os"
	"path/filepath"
	"strings"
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

// TestDumpBtFilesFailsWhenAResultFileCannotBeWritten: orders.csv, orders.gob and config.yml are inputs of opt/repro
// and `tool bt-result`, so a failed write fails the run (it used to be logged and the run exited 0); detail.json is
// still written, and the failure names every file that is missing.
func TestDumpBtFilesFailsWhenAResultFileCannotBeWritten(t *testing.T) {
	for _, blocked := range []string{"orders.csv", "orders.gob", "config.yml"} {
		t.Run(blocked, func(t *testing.T) {
			r := goldenResult(t)
			if err := os.Mkdir(filepath.Join(r.OutDir, blocked), 0o755); err != nil { // a directory cannot be overwritten
				t.Fatal(err)
			}
			err := r.dumpBtFiles(false)
			if err == nil || err.Code != errs.CodeIOWriteFail || !strings.Contains(err.Message(), blocked) {
				t.Fatalf("want an IOWriteFail naming %s, got %v", blocked, err)
			}
			if _, statErr := os.Stat(filepath.Join(r.OutDir, "detail.json")); statErr != nil {
				t.Fatalf("detail.json must still be written: %v", statErr)
			}
		})
	}
	r := goldenResult(t)
	if err := r.dumpBtFiles(false); err != nil {
		t.Fatalf("a writable directory: %v", err)
	}
}
