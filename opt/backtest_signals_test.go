package opt

import (
	"github.com/banbox/banbot/rtenv"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
)

func TestBacktestSignalLogPublication(t *testing.T) {
	for _, scenario := range []struct {
		name                       string
		record, optimize, dataOnly bool
		complete, failOutput       bool
	}{
		{name: "disabled"},
		{name: "report", record: true, complete: true},
		{name: "aborted", record: true},
		{name: "optimization", record: true, optimize: true},
		{name: "data preparation", record: true, dataOnly: true},
		{name: "unwritable destination", record: true, complete: true, failOutput: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := config.NewSnapshot(&config.Config{
				BTRecordSignals: scenario.record,
				Accounts:        map[string]*config.AccountConfig{"default": {}},
			})
			deps := completeBacktestDepsForTest(&biz.RuntimeDeps{
				Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest), core.WithMode(core.ModeBacktest)), Config: cfg},
			})
			trader := newBacktestTraderForTest(t, deps)
			biz.InitSimOrderMgr(deps, nil, false)
			run := &BackTest{
				BackTestLite: &BackTestLite{Trader: trader, isOpt: scenario.optimize, BTResult: &BTResult{OutDir: dir}},
				dataPrep:     scenario.dataOnly,
			}
			if scenario.failOutput {
				run.OutDir = filepath.Join(dir, "missing")
			}
			closeLog := run.startSignalLog()
			wantOpen := scenario.record && !scenario.optimize && !scenario.dataOnly && !scenario.failOutput
			if (closeLog != nil) != wantOpen {
				t.Fatalf("started signal log = %t, want %t", closeLog != nil, wantOpen)
			}
			if closeLog != nil {
				closeLog(scenario.complete)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if wantOpen && scenario.complete {
				if len(entries) != 1 || entries[0].Name() != biz.BacktestSignalsFile {
					t.Fatalf("published files: %v", entries)
				}
			} else if len(entries) != 0 {
				t.Fatalf("unexpected signal artifacts: %v", entries)
			}
		})
	}
}
